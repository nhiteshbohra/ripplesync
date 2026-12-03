"""Live tail: follow validated ledgers as they close, resuming from a stored checkpoint."""
from __future__ import annotations

import asyncio
import logging
import time
from typing import Any, Callable, Optional, Tuple

from pymongo.errors import PyMongoError

from .config import redact_url
from .errors import RpcError, StopRequested, TransientError
from .fetcher import RetryPolicy, Sleep, ingest_ledger

log = logging.getLogger(__name__)

BIG_GAP = 1000  # ledgers behind before we suggest a backfill
DEFAULT_RETRY_FAILED_INTERVAL = 60.0
DEFAULT_FAILED_BATCH_LIMIT = 100


class _FencedTailStore:
    """Prevent stale tail workers from beginning new database writes."""

    _WRITE_METHODS = {
        "clear_failure", "record_failure", "record_ledger_attempt",
        "save_ledger_bundle", "save_ledger_bundles", "schedule_recovery_range",
        "set_checkpoint",
    }

    def __init__(self, store: Any, worker_id: str, token: int,
                 lease_lost: Callable[[], None]):
        self._store = store
        self._worker_id = worker_id
        self._token = token
        self._lease_lost = lease_lost

    def __getattr__(self, name: str) -> Any:
        method = getattr(self._store, name)
        if name not in self._WRITE_METHODS:
            return method

        def fenced_write(*args: Any, **kwargs: Any) -> Any:
            if not self._store.tail_lease_valid(self._worker_id, self._token):
                self._lease_lost()
                raise StopRequested("live-tail lease was lost before a database write")
            return self._store.run_fenced_write(
                "tail", self._worker_id, self._token,
                lambda: method(*args, **kwargs))

        return fenced_write


def start_after(highest_stored: int, latest: int) -> int:
    """Ledger to continue after when there is no checkpoint: the highest stored one if it is
    at most BIG_GAP behind, else just before the node's current ledger (go live now)."""
    if highest_stored and latest - highest_stored <= BIG_GAP:
        return highest_stored
    return latest - 1


async def _auto_retry_failed(
    source: Any,
    store: Any,
    retry: RetryPolicy,
    stop_check: Callable[[], bool],
    *,
    batch_limit: int,
    interval: float,
    now: float,
    cooldown_until: float,
) -> float:
    """Automatically re-ingest failed ledgers only when >= batch_limit are queued."""
    if now < cooldown_until:
        return cooldown_until
    list_failed = getattr(store, "list_failed", None)
    if list_failed is None:
        return cooldown_until
    failed = await asyncio.to_thread(list_failed)
    if len(failed) < batch_limit:
        return 0.0

    batch = failed[:batch_limit]
    log.info("tail auto-retry: processing %d/%d failed ledger(s)", len(batch), len(failed))
    recovered = 0
    for idx in batch:
        if stop_check():
            break
        res = await ingest_ledger(source, store, idx, retry, clear_failure=True)
        if res.ok:
            recovered += 1
    log.info("tail auto-retry: recovered %d/%d ledger(s)", recovered, len(batch))
    # If nothing could be recovered (e.g. pruned ledgers), back off so tail never tight-loops.
    return (now + interval) if recovered == 0 else 0.0


async def tail(source: Any, store: Any, retry: RetryPolicy, *, poll_interval: float,
               stop_check: Callable[[], bool], sleep: Sleep = asyncio.sleep,
               max_iterations: Optional[int] = None,
               owner: Optional[Tuple[str, int, Callable[[], None]]] = None,
               retry_failed_interval: float = DEFAULT_RETRY_FAILED_INTERVAL,
               failed_batch_limit: int = DEFAULT_FAILED_BATCH_LIMIT,
               clock: Callable[[], float] = time.monotonic) -> int:
    """Run until stop_check() is true (or max_iterations, for tests). Returns last checkpoint.

    A ledger that fails all retries is recorded in the failed collection and the checkpoint
    still advances, so one bad ledger cannot stall the tail; `retry-failed` picks it up later.
    If the failure cannot be recorded either (Mongo down), the checkpoint stays put and the
    same ledger is retried after a backoff, so nothing is skipped silently.

    Without a checkpoint, tail continues after the highest stored ledger (e.g. where a
    backfill ended) if that is at most BIG_GAP behind; further behind, or on an empty
    database, it starts at the node's current ledger and logs the backfill for the hole.
    """
    if owner is not None:
        store = _FencedTailStore(store, owner[0], owner[1], owner[2])
    last = await asyncio.to_thread(store.get_checkpoint)
    highest = await asyncio.to_thread(store.highest_ledger)
    if last > highest:
        await asyncio.to_thread(
            store.schedule_recovery_range, highest + 1, last,
            "tail checkpoint is ahead of stored ledger documents",
            retry_after_seconds=60)
    iterations = 0
    node_failures = 0
    stalls = 0
    retry_cooldown_until = 0.0
    next_probe_at = clock() + 30.0
    subscribe_ledgers = getattr(source, "subscribe_ledgers", None)
    wait_for_ledger = getattr(source, "wait_for_ledger", None)
    probe_health = getattr(source, "probe_health", None)
    use_push = sleep is asyncio.sleep and subscribe_ledgers is not None and wait_for_ledger is not None
    subscribed = await subscribe_ledgers() if use_push else False

    while not stop_check():
        if max_iterations is not None and iterations >= max_iterations:
            break
        iterations += 1
        now = clock()
        if probe_health is not None and now >= next_probe_at:
            next_probe_at = now + 30.0
            try:
                await probe_health()
            except Exception as e:  # noqa: BLE001
                log.debug("tail health probe error: %s", redact_url(str(e)))

        try:
            latest = await source.latest_validated()
            node_failures = 0
        except (TransientError, RpcError) as e:
            if isinstance(e, RpcError) and not e.retryable:
                raise
            if stop_check():  # e.g. StopRequested while reconnecting: exit, no backoff first
                break
            log.warning("cannot read latest validated ledger: %s", redact_url(str(e)))
            await sleep(retry.delay(node_failures))
            node_failures += 1
            continue

        if last == 0:
            last = start_after(highest, latest)
            if last == highest:
                log.info("no checkpoint; resuming after highest stored ledger %d", highest)
            elif highest:
                log.warning("no checkpoint; highest stored ledger %d is %d ledgers behind, so "
                            "starting at the current ledger %d. Fill the hole with: "
                            "python -m xrpl_ingest backfill --start %d --end %d",
                            highest, latest - highest, latest, highest + 1, latest - 1)
                if latest - highest > BIG_GAP:
                    await asyncio.to_thread(
                        store.schedule_recovery_range, highest + 1, latest - 1,
                        "tail startup found a historical gap behind the validated ledger",
                        retry_after_seconds=60)
            else:
                log.info("no checkpoint and no stored ledgers; starting at ledger %d", latest)

        if latest <= last:
            retry_cooldown_until = await _auto_retry_failed(
                source, store, retry, stop_check,
                batch_limit=failed_batch_limit,
                interval=retry_failed_interval,
                now=clock(),
                cooldown_until=retry_cooldown_until,
            )
            if use_push:
                if not subscribed:
                    subscribed = await subscribe_ledgers()
                await wait_for_ledger(poll_interval)
            else:
                await sleep(poll_interval)
            continue

        if latest - last > BIG_GAP:
            log.warning("%d ledgers behind; consider `backfill` for the catch-up range", latest - last)

        for idx in range(last + 1, latest + 1):
            if stop_check():
                return last
            res = await ingest_ledger(source, store, idx, retry)
            if not res.ok and not res.recorded:
                if stop_check():  # stopped mid-ledger: checkpoint stays, no backoff first
                    return last
                log.error("ledger %d failed and could not be recorded; holding checkpoint at %d",
                          idx, last)
                await sleep(retry.delay(stalls))
                stalls += 1
                break  # next while-iteration retries from last + 1
            stalls = 0
            if not res.ok:
                log.error("ledger %d recorded as failed; continuing", idx)
                await asyncio.to_thread(
                    store.schedule_recovery_range, idx, idx,
                    res.error or "tail ingestion failed", retry_after_seconds=60)
            last = idx
            try:
                await asyncio.to_thread(store.set_checkpoint, idx)
            except PyMongoError as e:
                log.warning("checkpoint write failed at %d (%s); will catch up", idx, redact_url(str(e)))
        retry_cooldown_until = await _auto_retry_failed(
            source, store, retry, stop_check,
            batch_limit=failed_batch_limit,
            interval=retry_failed_interval,
            now=clock(),
            cooldown_until=retry_cooldown_until,
        )
    return last
