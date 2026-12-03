"""Fetch one ledger, convert, store — with retry/backoff and failure recording."""
from __future__ import annotations

import asyncio
import gc
import logging
import random
import sys
import time
from concurrent.futures import Executor
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any, AsyncIterator, Awaitable, Callable, Optional

from .config import MAX_BACKOFF_EXPONENT, redact_url
from .errors import RpcError, StopRequested, is_retryable
from .transform import parse_ledger_result

log = logging.getLogger(__name__)
MAX_FAILURE_REASON_BYTES = 8192

Sleep = Callable[[float], Awaitable[None]]


@dataclass(frozen=True)
class RetryPolicy:
    attempts: int = 5
    base: float = 1.0
    max_delay: float = 30.0
    jitter: bool = True  # tests that assert exact delays turn it off
    rng: Callable[[], float] = field(default=random.random, repr=False, compare=False)

    def delay(self, attempt: int) -> float:
        """Exponential backoff capped at max_delay, with "equal jitter" (d/2 + random d/2)
        so that many ledgers failing together do not all retry at the same instant."""
        d = min(self.max_delay, self.base * (2 ** min(attempt, MAX_BACKOFF_EXPONENT)))
        return d / 2 + self.rng() * d / 2 if self.jitter else d


@dataclass
class IngestResult:
    block_number: int
    ok: bool
    num_transactions: int = 0
    error: Optional[str] = None
    recorded: bool = True  # False: failed AND missing from the failed collection


class AdaptiveConcurrency:
    """AIMD concurrency limiter: halves on throttle/timeout, increments on sustained success."""

    def __init__(self, max_limit: int, *, min_limit: int = 1, success_threshold: int = 16):
        self.max_limit = max(1, max_limit)
        self.min_limit = max(1, min(min_limit, self.max_limit))
        self.limit = self.max_limit
        self.success_threshold = max(1, success_threshold)
        self._in_flight = 0
        self._successes = 0
        self._cond: Optional[asyncio.Condition] = None

    def _condition(self) -> asyncio.Condition:
        if self._cond is None:
            self._cond = asyncio.Condition()
        return self._cond

    @asynccontextmanager
    async def slot(self) -> AsyncIterator[None]:
        cond = self._condition()
        async with cond:
            await cond.wait_for(lambda: self._in_flight < self.limit)
            self._in_flight += 1
        try:
            yield
        finally:
            async with cond:
                self._in_flight -= 1
                cond.notify_all()

    def record_success(self) -> None:
        self._successes += 1
        if self._successes >= self.success_threshold and self.limit < self.max_limit:
            self.limit += 1
            self._successes = 0

    def record_throttle(self) -> None:
        self._successes = 0
        new_limit = max(self.min_limit, self.limit // 2)
        if new_limit < self.limit:
            self.limit = new_limit
            log.info("adaptive concurrency reduced to %d/%d after throttling",
                     self.limit, self.max_limit)


async def prepare_ledger(source: Any, index: int, retry: RetryPolicy, *,
                         sleep: Sleep = asyncio.sleep, timings: Optional[dict] = None,
                         executor: Optional[Executor] = None) -> tuple:
    """Fetch and validate/transform, retrying node failures; no database writes yet."""
    for attempt in range(retry.attempts):
        try:
            started = time.perf_counter()
            try:
                result = await source.get_ledger(index)
            finally:
                if timings is not None:
                    timings["fetch_seconds"] = timings.get("fetch_seconds", 0) + time.perf_counter() - started
            started = time.perf_counter()
            try:
                ledger = result.get("ledger") if isinstance(result, dict) else None
                txs = ledger.get("transactions") if isinstance(ledger, dict) else None
                # ponytail: transaction-count cutoff avoids thread overhead on small ledgers;
                # unusually large per-tx metadata needs a byte/CPU-based cutoff instead.
                if isinstance(txs, list) and len(txs) < 64:
                    return parse_ledger_result(index, result)
                # Keep large transformations off the WebSocket reader's event loop.
                return await asyncio.get_running_loop().run_in_executor(executor, parse_ledger_result, index, result)
            finally:
                if timings is not None:
                    timings["transform_seconds"] = timings.get("transform_seconds", 0) + time.perf_counter() - started
        except Exception as e:
            if (isinstance(e, RpcError) and e.error == "lgrNotFound"
                    and attempt < retry.attempts - 1):
                failover = getattr(source, "failover", None)
                if failover is not None and await failover():
                    log.info("ledger %d: source lacks this range; trying the next endpoint",
                             index)
                    await sleep(retry.delay(attempt))
                    continue
            if not is_retryable(e) or attempt == retry.attempts - 1:
                raise
            log.warning("ledger %d: fetch/transform attempt %d/%d failed: %s", index, attempt + 1, retry.attempts, redact_url(str(e)))
            await sleep(retry.delay(attempt))
    raise ValueError("retry.attempts must be positive")


async def persist_bundles(store: Any, bundles: list, retry: RetryPolicy, *,
                          clear_failure: bool = False, sleep: Sleep = asyncio.sleep,
                          timings: Optional[dict] = None) -> None:
    """Retry writes using the same prepared documents, without fetching them again."""
    for attempt in range(retry.attempts):
        started = time.perf_counter()
        try:
            if len(bundles) == 1:
                await asyncio.to_thread(store.save_ledger_bundle, *bundles[0])
            else:
                await asyncio.to_thread(store.save_ledger_bundles, bundles)
            return
        except Exception as e:
            if not is_retryable(e) or attempt == retry.attempts - 1:
                raise
            log.warning("saving %d ledger(s): attempt %d/%d failed: %s", len(bundles), attempt + 1, retry.attempts, redact_url(str(e)))
        finally:
            if timings is not None:
                timings["write_seconds"] = timings.get("write_seconds", 0) + time.perf_counter() - started
        await sleep(retry.delay(attempt))
    raise ValueError("retry.attempts must be positive")


async def failed_ledger(store: Any, index: int, error: Exception) -> IngestResult:
    """Preserve failure recording and stop semantics for both ingestion paths."""
    if getattr(error, "fatal", False):
        raise error
    last_error = redact_url(f"{type(error).__name__}: {error}")
    raw = last_error.encode("utf-8")
    if len(raw) > MAX_FAILURE_REASON_BYTES:
        suffix = b"...<truncated>"
        last_error = (raw[:MAX_FAILURE_REASON_BYTES - len(suffix)] + suffix).decode(
            "utf-8", errors="ignore")
    if isinstance(error, StopRequested):
        log.info("ledger %d: not fetched, stop requested", index)
        return IngestResult(index, False, error=last_error, recorded=False)
    log.error("ledger %d: failed: %s", index, last_error)
    try:
        await asyncio.to_thread(store.record_failure, index, last_error)
    except Exception as e:  # noqa: BLE001 - store is down; ledger stays unrecorded
        log.error("ledger %d: could not record failure (%s); rerun backfill to cover it", index, redact_url(str(e)))
        return IngestResult(index, False, error=last_error, recorded=False)
    return IngestResult(index, False, error=last_error)


_LIBC: Any = None
_LIBC_CHECKED = False


def release_memory() -> None:
    """Collect unreachable objects and ask glibc (on Linux) to return freed pages to the OS."""
    global _LIBC, _LIBC_CHECKED
    gc.collect()
    if not _LIBC_CHECKED:
        _LIBC_CHECKED = True
        if sys.platform.startswith("linux"):
            try:
                import ctypes
                _LIBC = ctypes.CDLL("libc.so.6")
            except OSError:
                _LIBC = None
    if _LIBC is not None:
        try:
            _LIBC.malloc_trim(0)
        except Exception:
            pass


async def ingest_ledger(source: Any, store: Any, index: int, retry: RetryPolicy, *,
                        clear_failure: bool = False, sleep: Sleep = asyncio.sleep) -> IngestResult:
    """Never raises (except cancellation). Reuses prepared data on database retries."""
    try:
        record_attempt = getattr(store, "record_ledger_attempt", None)
        if record_attempt is not None:
            await asyncio.to_thread(record_attempt, index)
        bundle = await prepare_ledger(source, index, retry, sleep=sleep)
        tx_count = len(bundle[1])
        await persist_bundles(store, [bundle], retry, clear_failure=clear_failure, sleep=sleep)
        del bundle
        release_memory()
        return IngestResult(index, True, tx_count)
    except Exception as e:
        return await failed_ledger(store, index, e)
