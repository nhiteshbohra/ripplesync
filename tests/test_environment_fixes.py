"""Failure regressions for chaos findings 012-021; fixtures never load the real .env."""
import asyncio
import json
from pathlib import Path

import pytest

from conftest import FakeWs
from xrpl_ingest.errors import ConfigError, ConnectionLost, RequestTimeout, TransientError
from xrpl_ingest.source import WsSource
from xrpl_ingest.store import LAST_LEDGER_ID
from xrpl_ingest.support import monitor, runcontrol


@pytest.mark.parametrize("traffic", [False, True])
def test_blocked_send_expires_and_drops_even_with_other_traffic(traffic):
    async def run():
        entered = asyncio.Event()

        class BlockedWs(FakeWs):
            async def send(self, raw):
                entered.set()
                await asyncio.Event().wait()

        ws = BlockedWs(lambda req: None)

        async def connect(*args, **kwargs):
            return ws

        source = WsSource(["ws://fixture"], connect_fn=connect, expected_network_id=None,
                          request_timeout=0.05)
        task = asyncio.create_task(source.get_ledger(32570))
        await entered.wait()
        conn = source._conn
        sibling = asyncio.get_running_loop().create_future()
        conn.pending[999] = sibling
        if traffic:
            conn.received += 1
        try:
            with pytest.raises(RequestTimeout):
                await asyncio.wait_for(task, 1)
            assert conn.closed and ws.closed and not conn.pending
            with pytest.raises(ConnectionLost):
                await sibling
        finally:
            await source.close()
    asyncio.run(run())


def test_send_and_reply_share_one_deadline():
    async def run():
        class SlowWs(FakeWs):
            async def send(self, raw):
                await asyncio.sleep(0.2)
                await super().send(raw)

        def reply(req):
            response = {"id": req["id"], "result": {"fixture": True}}
            asyncio.get_running_loop().call_later(0.2, ws.queue.put_nowait, json.dumps(response))
            return None

        ws = SlowWs(reply)

        async def connect(*args, **kwargs):
            return ws

        source = WsSource(["ws://fixture"], connect_fn=connect, expected_network_id=None,
                          request_timeout=0.3)
        try:
            # Each stage takes less than the timeout; together they exceed it.
            with pytest.raises(RequestTimeout):
                await source.request("ledger")
        finally:
            await source.close()
    asyncio.run(run())


@pytest.mark.parametrize("info", [[], None, "bad", {"validated_ledger": []},
                                {"validated_ledger": {"seq": True}},
                                {"validated_ledger": {"seq": "12"}}])
@pytest.mark.parametrize("network_check", [False, True])
def test_malformed_node_metadata_raises_retryable_error(info, network_check):
    async def run():
        ws = FakeWs(lambda req: {"id": req["id"], "result": {"info": info}})

        async def connect(*args, **kwargs):
            return ws

        source = WsSource(["ws://fixture"], connect_fn=connect, connect_retries=1,
                          expected_network_id=0 if network_check else None)
        try:
            with pytest.raises(TransientError):
                await source.latest_validated()
        finally:
            await source.close()
    asyncio.run(run())


@pytest.mark.parametrize("value", ["legacy-invalid", None, True, -1, 12.5, float("inf"), float("nan")])
def test_damaged_checkpoint_fails_closed_on_every_reader_and_writer(store, value):
    store.meta.insert_one({"_id": LAST_LEDGER_ID, "index": value, "keep": "fixture"})
    for operation in (store.get_checkpoint, lambda: monitor.read_checkpoint(store),
                      lambda: store.set_checkpoint(100)):
        with pytest.raises(ConfigError, match="No progress was reset"):
            operation()
        saved = store.meta.find_one({"_id": LAST_LEDGER_ID})
        assert saved["keep"] == "fixture" and "updated_at" not in saved
        assert repr(saved["index"]) == repr(value)


def test_doctor_probe_never_acquires_or_writes_ingestion_lock(tmp_path, monkeypatch):
    path = str(tmp_path / "tail.lock")
    Path(path).write_text("pid=42\n", encoding="utf-8")
    with monkeypatch.context() as patch:
        patch.setattr(runcontrol.InstanceLock, "acquire", lambda *a, **kw: pytest.fail("doctor acquired lock"))
        assert runcontrol.probe(path)["held"].startswith("unknown")
    assert Path(path).read_text() == "pid=42\n"
    with runcontrol.InstanceLock(path):
        assert runcontrol.probe(path)["held"].startswith("unknown")
        with pytest.raises(runcontrol.LockHeld):
            runcontrol.InstanceLock(path).acquire()


@pytest.mark.parametrize("max_lag,max_age", [(-1, 120), (50, -1), (50, float("inf")),
                                           (50, float("nan"))])
def test_health_invalid_limits_fail_before_opening_database(cfg, max_lag, max_age):
    def never(*args):
        pytest.fail("health opened the database before validating limits")
    with pytest.raises(ConfigError, match="finite --max-age"):
        asyncio.run(monitor.run_health(cfg, max_lag=max_lag, max_age=max_age, store_factory=never))
