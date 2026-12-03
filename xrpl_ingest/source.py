"""Websocket JSON-RPC client for xrpld with multiplexed requests, failover and reconnect."""
from __future__ import annotations

import asyncio
import itertools
import json
import logging
import time
from typing import Any, Awaitable, Callable, Dict, Optional, Sequence

from .config import Config, redact_url
from .errors import (ConnectFailed, ConnectionLost, NetworkMismatch, RequestTimeout,
                     RpcError, StopRequested, TransientError)
from .fetcher import RetryPolicy

log = logging.getLogger(__name__)

API_VERSION = 2
_warned_no_network_id = False  # "network_id not reported" is logged once per process

ConnectFn = Callable[..., Awaitable[Any]]


async def _default_connect(url: str, *, timeout: float, max_size: int):
    from websockets.asyncio.client import connect  # lazy: tests inject a fake
    return await connect(url, open_timeout=timeout, max_size=max_size)


class _Conn:
    """One live websocket plus its in-flight requests."""

    def __init__(self, ws: Any, url: str, server_index: int):
        self.ws = ws
        self.url = redact_url(url)  # only used in messages; never carries credentials
        self.server_index = server_index
        self.pending: Dict[int, asyncio.Future] = {}
        self.received = 0  # messages of any kind; unchanged over a timeout => hung
        self.last_rx = time.monotonic()  # for the log line only
        self.closed = False
        self.reader: Optional[asyncio.Task] = None

    def fail_pending(self, exc: Exception) -> None:
        for fut in self.pending.values():
            if not fut.done():
                fut.set_exception(exc)
        self.pending.clear()


def _forget(conn: _Conn, rid: int, fut: asyncio.Future) -> None:
    """Request finished (any outcome): unregister it and mark the future's exception as
    retrieved. The reader may have failed it while send() was still raising; asyncio would
    then log 'Future exception was never retrieved'. The caller already raised its own error."""
    conn.pending.pop(rid, None)
    if not fut.done():
        fut.cancel()
    elif not fut.cancelled():
        fut.exception()


def _server_info(result: Dict[str, Any]) -> Dict[str, Any]:
    info = result.get("info", {})
    if not isinstance(info, dict):
        raise TransientError("node returned malformed server_info.info (expected object)")
    validated = info.get("validated_ledger", {})
    if not isinstance(validated, dict):
        raise TransientError("node returned malformed server_info.validated_ledger (expected object)")
    seq = validated.get("seq")
    if seq is not None and (type(seq) is not int or seq < 0):
        raise TransientError("node returned malformed validated ledger sequence")
    network = info.get("network_id")
    if network is not None and (type(network) is not int or network < 0):
        raise TransientError("node returned malformed server_info.network_id (expected non-negative integer)")
    return info


class WsSource:
    def __init__(self, servers: Sequence[str], *, request_timeout: float = 30,
                 connect_retries: int = 5, backoff_base: float = 1.0, backoff_max: float = 30.0,
                 expected_network_id: Optional[int] = 0, max_message_bytes: int = 64 * 1024 * 1024,
                 connect_fn: Optional[ConnectFn] = None,
                 sleep: Callable[[float], Awaitable[None]] = asyncio.sleep, jitter: bool = True,
                 stop_check: Callable[[], bool] = lambda: False,
                 round_robin: bool = False,
                 cooldown_seconds: float = 15.0,
                 conns_per_server: int = 1,
                 now: Callable[[], float] = time.monotonic):
        if not servers:
            raise ValueError("at least one server is required")
        if conns_per_server < 1:
            raise ValueError("conns_per_server must be >= 1")
        if cooldown_seconds < 0:
            raise ValueError("cooldown_seconds must be >= 0")
        self.servers = tuple(servers)
        self.request_timeout = request_timeout
        self.connect_retries = connect_retries
        self.backoff_base = backoff_base
        self.backoff_max = backoff_max
        self._reconnect = RetryPolicy(connect_retries, backoff_base, backoff_max, jitter=jitter)
        self.expected_network_id = expected_network_id
        self.max_message_bytes = max_message_bytes
        self._connect_fn = connect_fn or _default_connect
        self._sleep = sleep
        self._stop_check = stop_check  # checked between connect attempts (stop file / SIGTERM)
        self._now = now
        self.cooldown_seconds = cooldown_seconds
        self.conns_per_server = conns_per_server
        self._conn: Optional[_Conn] = None
        self._pool: list[Optional[_Conn]] = [None] * (len(self.servers) * self.conns_per_server)
        self._cooldown_until: list[float] = [0.0] * len(self.servers)
        self._server_failures: list[int] = [0] * len(self.servers)
        self._rr_index = 0
        self.round_robin = round_robin
        self._ledger_events: asyncio.Queue[int] = asyncio.Queue(maxsize=256)
        self._subscribed = False
        self._lock: Optional[asyncio.Lock] = None
        self._ids = itertools.count(1)
        self._next_server = 0

    @classmethod
    def from_config(cls, cfg: Config, **kw) -> "WsSource":
        return cls(cfg.servers, request_timeout=cfg.request_timeout, connect_retries=cfg.max_retries,
                   backoff_base=cfg.reconnect_delay_base, backoff_max=cfg.backoff_max,
                   expected_network_id=cfg.expected_network_id,
                   max_message_bytes=cfg.max_message_bytes,
                   round_robin=cfg.source_round_robin,
                   cooldown_seconds=cfg.source_cooldown_seconds,
                   conns_per_server=cfg.source_conns_per_server, **kw)

    # -- connection management ------------------------------------------------

    def _backoff(self, attempt: int) -> float:
        return self._reconnect.delay(attempt)  # same capped, jittered formula as ledger retries

    def _is_cooled_down(self, server_index: int) -> bool:
        return self.cooldown_seconds > 0 and self._now() < self._cooldown_until[server_index]

    def _mark_server_unhealthy(self, server_index: int, reason: str) -> None:
        self._server_failures[server_index] += 1
        if self.cooldown_seconds > 0:
            self._cooldown_until[server_index] = self._now() + self.cooldown_seconds
            log.warning("cooling down %s for %.1fs (%s; failures=%d)",
                        redact_url(self.servers[server_index]), self.cooldown_seconds,
                        reason, self._server_failures[server_index])

    def _mark_server_healthy(self, server_index: int) -> None:
        self._server_failures[server_index] = 0
        self._cooldown_until[server_index] = 0.0

    def server_health(self) -> list[dict[str, Any]]:
        now = self._now()
        out = []
        for idx, url in enumerate(self.servers):
            remaining = max(0.0, self._cooldown_until[idx] - now) if self.cooldown_seconds > 0 else 0.0
            out.append({
                "url": redact_url(url),
                "healthy": remaining == 0.0,
                "failures": self._server_failures[idx],
                "cooldown_remaining": round(remaining, 3),
            })
        return out

    async def probe_health(self, max_lag: int = 10) -> list[dict[str, Any]]:
        """Proactively ping active pooled connections so dead, hung, or lagging sockets fail fast."""
        conns: list[_Conn] = []
        seen: set[int] = set()
        for c in (self._conn, *self._pool):
            if c is not None and not c.closed and id(c) not in seen:
                seen.add(id(c))
                conns.append(c)
        observed_seqs: list[tuple[_Conn, int]] = []
        for conn in conns:
            try:
                reply = await self._request_on(conn, "server_info")
                self._mark_server_healthy(conn.server_index)
                seq = (_server_info(reply).get("validated_ledger") or {}).get("seq")
                if isinstance(seq, int):
                    observed_seqs.append((conn, seq))
            except (RequestTimeout, ConnectionLost, RpcError) as e:
                self._mark_server_unhealthy(conn.server_index, type(e).__name__)
                await self._drop(conn, f"health probe failed on {conn.url}: {e}")
        if observed_seqs and max_lag >= 0:
            best_seq = max(seq for _, seq in observed_seqs)
            for conn, seq in observed_seqs:
                lag = best_seq - seq
                if lag > max_lag:
                    self._mark_server_unhealthy(conn.server_index, f"lagging {lag} ledgers")
        return self.server_health()

    def _pick_pool_slot(self) -> int:
        pool_len = len(self._pool)
        n_servers = len(self.servers)
        start = self._rr_index
        for offset in range(pool_len):
            slot = (start + offset) % pool_len
            if not self._is_cooled_down(slot % n_servers):
                self._rr_index = (slot + 1) % pool_len
                return slot
        self._rr_index = (start + 1) % pool_len
        return start

    async def _get_conn(self) -> _Conn:
        if self._lock is None:
            self._lock = asyncio.Lock()
        if self.round_robin and len(self._pool) > 1:
            slot = self._pick_pool_slot()
            server_index = slot % len(self.servers)
            conn = self._pool[slot]
            if conn is not None and not conn.closed:
                return conn
            async with self._lock:
                conn = self._pool[slot]
                if conn is not None and not conn.closed:
                    return conn
                conn = await self._open(start_index=server_index)
                self._pool[slot] = conn
                self._conn = conn
                return conn
        async with self._lock:  # one reconnect at a time, others wait and reuse it
            if self._conn is not None and not self._conn.closed:
                return self._conn
            self._conn = await self._open()
            return self._conn

    async def _open(self, start_index: Optional[int] = None) -> _Conn:
        last: Optional[BaseException] = None
        mismatched = 0
        base_index = self._next_server if start_index is None else start_index
        for offset in range(len(self.servers)):
            server_index = (base_index + offset) % len(self.servers)
            url = self.servers[server_index]
            for attempt in range(self.connect_retries):
                if self._stop_check():  # before every attempt, so also right after a backoff
                    raise StopRequested("stopped: stop requested while connecting")
                conn = None
                try:
                    ws = await self._connect_fn(url, timeout=self.request_timeout,
                                                max_size=self.max_message_bytes)
                    conn = self._start(ws, url, server_index)
                    await self._check_network(conn)
                    self._next_server = server_index
                    log.info("connected to %s", redact_url(url))
                    return conn
                except asyncio.CancelledError:
                    # _get_conn has not published this connection yet, so close() cannot
                    # find it if cancellation interrupts the initial network check.
                    await self._drop(conn)
                    raise
                except NetworkMismatch as e:
                    last = e
                    mismatched += 1
                    log.error("%s: %s", redact_url(url), e)
                    await self._drop(conn)
                    break  # wrong network will not fix itself; next server
                except Exception as e:  # noqa: BLE001 - any connect failure means try again
                    last = e
                    log.warning("connect to %s failed (attempt %d/%d): %s",
                                redact_url(url), attempt + 1, self.connect_retries, redact_url(str(e)))
                    await self._drop(conn)
                    if attempt < self.connect_retries - 1:
                        await self._sleep(self._backoff(attempt))
        if mismatched == len(self.servers):  # permanent: retrying cannot change the network
            raise NetworkMismatch(redact_url(f"every server is on the wrong network: {last}"))
        raise ConnectFailed(redact_url(f"all servers failed: {last}"))  # e may quote the URL

    def _start(self, ws: Any, url: str, server_index: int) -> _Conn:
        conn = _Conn(ws, url, server_index)
        conn.reader = asyncio.get_running_loop().create_task(self._read_loop(conn))
        return conn

    async def _read_loop(self, conn: _Conn) -> None:
        reason = "closed by peer"
        try:
            async for raw in conn.ws:
                conn.received += 1
                conn.last_rx = time.monotonic()
                try:
                    msg = json.loads(raw)
                except ValueError:
                    continue
                rid = msg.get("id") if isinstance(msg, dict) else None
                # only our own int ids: an unhashable id (list/dict) would kill the reader
                fut = conn.pending.pop(rid, None) if type(rid) is int else None
                if fut is not None and not fut.done():
                    fut.set_result(msg)
                elif isinstance(msg, dict) and msg.get("type") == "ledgerClosed":
                    idx = msg.get("ledger_index")
                    if isinstance(idx, int):
                        if self._ledger_events.full():
                            try:
                                self._ledger_events.get_nowait()
                            except asyncio.QueueEmpty:
                                pass
                        self._ledger_events.put_nowait(idx)
        except Exception as e:  # noqa: BLE001 - e.g. websockets ConnectionClosedError
            reason = redact_url(f"{type(e).__name__}: {e}")  # includes close code/reason
        finally:
            if not conn.closed:  # closed=True means our own _drop/close; nothing to report
                log.warning("connection to %s lost: %s", conn.url, reason)
            conn.closed = True
            conn.fail_pending(ConnectionLost(f"connection to {conn.url} closed: {reason}"))

    async def _drop(self, conn: Optional[_Conn], reason: str = "connection dropped") -> None:
        if conn is None:
            return
        conn.closed = True
        conn.fail_pending(ConnectionLost(reason))
        try:
            await asyncio.wait_for(conn.ws.close(), timeout=5.0)
        except Exception:  # noqa: BLE001
            pass
        if conn.reader is not None:
            conn.reader.cancel()

    async def close(self) -> None:
        conn, self._conn = self._conn, None
        pool, self._pool = self._pool, [None] * (len(self.servers) * self.conns_per_server)
        self._lock = None
        seen = set()
        for c in (conn, *pool):
            if c is not None and id(c) not in seen:
                seen.add(id(c))
                await self._drop(c)

    async def failover(self) -> bool:
        """Rotate to the next endpoint when an RPC error may be endpoint-specific."""
        if len(self.servers) < 2:
            return False
        conn = self._conn
        if conn is None:
            return False
        if self._lock is None:
            self._lock = asyncio.Lock()
        async with self._lock:
            if self._conn is not conn:
                return False
            self._next_server = (conn.server_index + 1) % len(self.servers)
            self._conn = None
            await self._drop(conn, "endpoint-specific RPC error; switching endpoint")
            return True

    async def _check_network(self, conn: _Conn) -> None:
        if self.expected_network_id is None:
            return
        info = _server_info(await self._request_on(conn, "server_info"))
        reported = info.get("network_id")
        global _warned_no_network_id
        if reported is None and not _warned_no_network_id:
            _warned_no_network_id = True  # once per process: backfill opens a source per chunk
            log.warning("%s: network_id not reported; network guard cannot verify mainnet",
                        conn.url)
        if reported is not None and reported != self.expected_network_id:
            raise NetworkMismatch(
                f"network_id {reported} != expected {self.expected_network_id}")

    # -- requests ---------------------------------------------------------------

    async def _request_on(self, conn: _Conn, command: str, **params: Any) -> Dict[str, Any]:
        rid = next(self._ids)
        fut = asyncio.get_running_loop().create_future()
        conn.pending[rid] = fut
        payload = {"id": rid, "command": command, "api_version": API_VERSION, **params}
        seen = conn.received
        sent = False

        async def exchange():
            nonlocal sent
            await conn.ws.send(json.dumps(payload))
            sent = True
            return await fut

        try:
            msg = await asyncio.wait_for(exchange(), timeout=self.request_timeout)
        except asyncio.TimeoutError:
            conn.pending.pop(rid, None)
            # Nothing at all arrived during this request's whole timeout: the socket is hung.
            # Decided by message count, not by measuring durations: asyncio fires timers up
            # to one clock tick early (15.6 ms on Windows), so 'silent >= timeout' could miss.
            if not sent:
                log.warning("send to %s timed out; dropping connection", conn.url)
                await self._drop(conn, f"connection to {conn.url} dropped: send timed out")
            elif conn.received == seen:
                silent = time.monotonic() - conn.last_rx
                log.warning("no message from %s for %.1fs; dropping connection", conn.url, silent)
                await self._drop(conn, f"connection to {conn.url} dropped: silent for {silent:.1f}s")
            # else: the connection is alive, only this request is slow; the others keep going
            raise RequestTimeout(f"{command} timed out after {self.request_timeout}s") from None
        except asyncio.CancelledError:
            if not sent:
                await self._drop(conn, f"connection to {conn.url} dropped: send cancelled")
            raise
        except TransientError:
            raise
        except Exception as e:  # noqa: BLE001 - send on a closed socket etc.
            conn.pending.pop(rid, None)
            reason = redact_url(f"{type(e).__name__}: {e}")  # e.g. websockets 1009 message too big
            await self._drop(conn, f"connection to {conn.url} dropped: {reason}")
            raise ConnectionLost(f"{command} failed: {reason}") from e
        finally:
            _forget(conn, rid, fut)

        result = msg.get("result") if isinstance(msg.get("result"), dict) else {}
        if msg.get("status") == "error" or "error" in msg or result.get("status") == "error":
            err = msg.get("error") or result.get("error") or "unknown"
            raise RpcError(redact_url(str(err)),
                           redact_url(str(msg.get("error_message") or result.get("error_message") or "")))
        if "warnings" in msg:  # message-level node warnings: keep them with the result
            if "warnings" not in result:
                result["warnings"] = msg["warnings"]
            elif result["warnings"] != msg["warnings"]:
                result["node_warnings"] = msg["warnings"]
        return result

    async def request(self, command: str, **params: Any) -> Dict[str, Any]:
        conn = await self._get_conn()
        try:
            result = await self._request_on(conn, command, **params)
            self._mark_server_healthy(conn.server_index)
            return result
        except (RequestTimeout, ConnectionLost) as e:
            self._mark_server_unhealthy(conn.server_index, type(e).__name__)
            raise
        except RpcError as e:
            if e.retryable:
                self._mark_server_unhealthy(conn.server_index, e.error)
                if not (self.round_robin and len(self._pool) > 1):
                    await self.failover()
            raise

    # -- typed helpers -----------------------------------------------------------

    async def get_ledger(self, index: int) -> Dict[str, Any]:
        return await self.request("ledger", ledger_index=index, transactions=True, expand=True)

    async def server_info(self, **params: Any) -> Dict[str, Any]:
        return _server_info(await self.request("server_info", **params))

    async def latest_validated(self) -> int:
        seq = (await self.server_info()).get("validated_ledger", {}).get("seq")
        if not isinstance(seq, int) or seq <= 0:
            raise TransientError("node has no validated ledger yet")
        return seq

    # -- data-command helpers (verify --deep, tx) ------------------------------------------

    async def get_ledger_hashes(self, index: int) -> Dict[str, Any]:
        """`ledger` with the transaction hash list only (expand=false)."""
        return await self.request("ledger", ledger_index=index, transactions=True, expand=False)

    async def get_tx(self, tx_hash: str) -> Dict[str, Any]:
        """`tx` lookup by hash, JSON (not binary)."""
        return await self.request("tx", transaction=tx_hash, binary=False)

    async def subscribe_ledgers(self) -> bool:
        """Subscribe to `ledger` close events for low-latency live tailing."""
        try:
            await self.request("subscribe", streams=["ledger"])
            self._subscribed = True
            return True
        except (TransientError, RpcError) as e:
            log.debug("ledger stream subscribe unavailable (%s); using polling", redact_url(str(e)))
            self._subscribed = False
            return False

    async def wait_for_ledger(self, timeout: float) -> Optional[int]:
        """Wait up to `timeout` seconds for a pushed `ledgerClosed` event."""
        try:
            idx = await asyncio.wait_for(self._ledger_events.get(), timeout=timeout)
            while not self._ledger_events.empty():
                try:
                    idx = max(idx, self._ledger_events.get_nowait())
                except asyncio.QueueEmpty:
                    break
            return idx
        except asyncio.TimeoutError:
            return None
