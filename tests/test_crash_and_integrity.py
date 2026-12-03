"""Crash-recovery, lease-fencing, index-integrity, and edge-case integration tests.

Uses a throwaway `xrpl_ingest_test_<uuid>` database on local MongoDB (replica set
required for fenced-write tests) and drops it afterwards. Skipped when
XRPL_INGEST_NO_INTEGRATION=1 or local MongoDB is unreachable.
"""
from __future__ import annotations

from datetime import datetime, timezone, timedelta
import os
import signal
import subprocess
import sys
import time
import uuid
from pathlib import Path

import pytest
from pymongo import MongoClient
from pymongo.errors import PyMongoError

from fake_xrpld import FakeXrpld, make_ledger, tx_count
from xrpl_ingest.config import Config
from xrpl_ingest.errors import MalformedLedger, StopRequested
from xrpl_ingest.store import MongoStore
from xrpl_ingest.transform import parse_ledger_result

pytestmark = pytest.mark.integration

MONGO = "mongodb://127.0.0.1:27017/?replicaSet=rs0"
DB_PREFIX = "xrpl_ingest_test_"
ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="module", autouse=True)
def mongo_rs_available():
    if os.environ.get("XRPL_INGEST_NO_INTEGRATION") == "1":
        pytest.skip("XRPL_INGEST_NO_INTEGRATION=1")
    client = MongoClient("mongodb://127.0.0.1:27017", serverSelectionTimeoutMS=1000)
    try:
        hello = client.admin.command("hello")
        if not hello.get("setName"):
            pytest.skip("local MongoDB is standalone; replica set required")
    except PyMongoError as e:
        pytest.skip(f"no MongoDB at 127.0.0.1:27017: {type(e).__name__}")
    finally:
        client.close()


@pytest.fixture
def rs_cfg(tmp_path):
    db_name = f"{DB_PREFIX}{uuid.uuid4().hex}"
    yield Config(
        mongo_uri=f"{MONGO}&serverSelectionTimeoutMS=5000",
        db_name=db_name,
        servers=("ws://127.0.0.1:1",),
        chunk_size=10,
        num_processes=2,
        concurrency=4,
        max_retries=3,
        request_timeout=5,
        reconnect_delay_base=0.01,
        backoff_max=0.05,
        process_status_file=str(tmp_path / "process_status.txt"),
    )
    assert db_name.startswith(DB_PREFIX)
    client = MongoClient("mongodb://127.0.0.1:27017", serverSelectionTimeoutMS=5000)
    try:
        client.drop_database(db_name)
    finally:
        client.close()


def test_sigkill_during_backfill_recovers_cleanly_without_duplicates(rs_cfg, tmp_path):
    """Kill backfill mid-run with SIGKILL, restart, and verify complete lossless state."""
    lo, hi = 32570, 32769
    env_file = tmp_path / "test.env"
    env_file.write_text("", encoding="utf-8")
    os.chmod(env_file, 0o600)

    with FakeXrpld(first=lo, latest=hi) as node:
        env = {
            **os.environ,
            "XRPL_INGEST_HOME": str(tmp_path),
            "ENV_FILE": str(env_file),
            "MONGO_URI": rs_cfg.mongo_uri,
            "DB_NAME": rs_cfg.db_name,
            "SERVERS": node.url,
            "CHUNK_SIZE": "10",
            "NUM_PROCESSES": "2",
            "CONCURRENCY": "4",
            "PROCESS_STATUS_FILE": rs_cfg.process_status_file,
        }
        proc = subprocess.Popen(
            [sys.executable, "-m", "xrpl_ingest", "backfill", "--start", str(lo), "--end", str(hi)],
            cwd=str(ROOT),
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        store = MongoStore.from_config(rs_cfg)
        try:
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline and proc.poll() is None:
                doc = store.meta.find_one({"_id": "backfill_owner"})
                if doc is not None and doc.get("worker_id"):
                    break
                time.sleep(0.02)
        finally:
            store.close()
        if proc.poll() is None:
            proc.send_signal(signal.SIGKILL)
            proc.wait(timeout=10)

        # Immediate restart while lease is still active must fail closed (EXIT_LOCKED = 5).
        locked_res = subprocess.run(
            [sys.executable, "-m", "xrpl_ingest", "backfill", "--start", str(lo), "--end", str(hi)],
            cwd=str(ROOT),
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert locked_res.returncode == 5

        # Expire the dead worker's lease (simulating TTL expiry), then restart backfill.
        store = MongoStore.from_config(rs_cfg)
        try:
            store.meta.update_one(
                {"_id": "backfill_owner"},
                {"$set": {"lease_until": datetime.now(timezone.utc) - timedelta(seconds=1)}},
            )
        finally:
            store.close()

        # Restart backfill for the exact same range.
        res = subprocess.run(
            [sys.executable, "-m", "xrpl_ingest", "backfill", "--start", str(lo), "--end", str(hi)],
            cwd=str(ROOT),
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert res.returncode == 0, res.stdout + res.stderr

        store = MongoStore.from_config(rs_cfg)
        try:
            assert store.ledgers.count_documents({}) == hi - lo + 1
            assert store.txs.count_documents({}) == sum(tx_count(i) for i in range(lo, hi + 1))
            assert store.failed.count_documents({}) == 0
            assert store.find_gaps(lo, hi) == []
        finally:
            store.close()


def test_lease_expiry_takeover_and_stale_fencing_rejection(rs_cfg):
    """A crashed owner's expired lease can be taken over, and the stale token is fenced out."""
    store = MongoStore.from_config(rs_cfg)
    try:
        store.ensure_indexes()
        tok1 = store.claim_tail_lease("worker-1", lease_seconds=1)
        assert tok1 is not None
        assert store.claim_tail_lease("worker-2", lease_seconds=5) is None  # still active

        time.sleep(1.2)
        tok2 = store.claim_tail_lease("worker-2", lease_seconds=10)
        assert tok2 is not None and tok2 > tok1

        # Stale worker-1 must fail closed inside a fenced transaction.
        with pytest.raises(StopRequested, match="lease was lost"):
            store.run_fenced_write(
                "tail", "worker-1", tok1,
                lambda: store.set_checkpoint(99999),
            )
        assert store.get_checkpoint() == 0
    finally:
        store.close()


def test_index_integrity_and_idempotent_ensure_indexes(rs_cfg):
    """Verify all expected indexes exist, are unique where required, and survive repeated calls."""
    store = MongoStore.from_config(rs_cfg)
    try:
        store.ensure_indexes()
        store.ensure_indexes()  # idempotent
        ledger_idx = store.ledgers.index_information()
        tx_idx = store.txs.index_information()
        meta_idx = store.metas.index_information()
        failed_idx = store.failed.index_information()

        assert any(v.get("unique") and v["key"] == [("block_number", 1)] for v in ledger_idx.values())
        assert any(v.get("unique") and v["key"] == [("hash", 1)] for v in tx_idx.values())
        assert any(v.get("unique") and v["key"] == [("transaction_hash", 1)] for v in meta_idx.values())
        assert any(v.get("unique") and v["key"] == [("block_number", 1)] for v in failed_idx.values())
    finally:
        store.close()


def test_empty_and_large_ledger_transform_and_malformed_rejection():
    """Empty ledgers, 150-tx ledgers, and malformed payloads behave deterministically."""
    ld, txs, metas = parse_ledger_result(50000, make_ledger(50000, 0))
    assert ld["block_number"] == 50000
    assert txs == [] and metas == []

    ld2, txs2, metas2 = parse_ledger_result(50001, make_ledger(50001, 150))
    assert ld2["block_number"] == 50001
    assert len(txs2) == 150 and len(metas2) == 150

    with pytest.raises(MalformedLedger):
        parse_ledger_result(50002, {"validated": True, "ledger": {"ledger_index": "not-an-int", "transactions": "bad"}})


def test_partial_write_before_ledger_marker_is_detected_and_repaired(rs_cfg, tmp_path):
    """If txs/metas exist without the ledger commit marker, find_gaps detects it and repair restores without duplicates."""
    lo, hi = 32570, 32579
    env_file = tmp_path / "test.env"
    env_file.write_text("", encoding="utf-8")
    os.chmod(env_file, 0o600)

    with FakeXrpld(first=lo, latest=hi) as node:
        env = {
            **os.environ,
            "XRPL_INGEST_HOME": str(tmp_path),
            "ENV_FILE": str(env_file),
            "MONGO_URI": rs_cfg.mongo_uri,
            "DB_NAME": rs_cfg.db_name,
            "SERVERS": node.url,
            "CHUNK_SIZE": "10",
            "NUM_PROCESSES": "1",
            "CONCURRENCY": "4",
            "PROCESS_STATUS_FILE": rs_cfg.process_status_file,
        }
        r1 = subprocess.run(
            [sys.executable, "-m", "xrpl_ingest", "backfill", "--start", str(lo), "--end", str(hi)],
            cwd=str(ROOT), env=env, capture_output=True, text=True, timeout=30,
        )
        assert r1.returncode == 0, r1.stdout + r1.stderr

        store = MongoStore.from_config(rs_cfg)
        try:
            # Simulate crash after tx/meta writes but before block_number commit marker
            store.ledgers.delete_one({"block_number": 32575})
            assert store.find_gaps(lo, hi) == [(32575, 32575)]
        finally:
            store.close()

        # Verify --repair detects and repairs 32575 idempotently
        r_rep = subprocess.run(
            [sys.executable, "-m", "xrpl_ingest", "verify", "--start", str(lo), "--end", str(hi), "--repair"],
            cwd=str(ROOT), env=env, capture_output=True, text=True, timeout=30,
        )
        assert r_rep.returncode == 0, r_rep.stdout + r_rep.stderr

        store = MongoStore.from_config(rs_cfg)
        try:
            assert store.find_gaps(lo, hi) == []
            assert store.ledgers.count_documents({}) == 10
            assert store.txs.count_documents({"block_number": 32575}) == tx_count(32575)
            assert store.metas.count_documents({"block_number": 32575}) == tx_count(32575)
        finally:
            store.close()


def test_concurrent_tail_instance_lock_blocks_second_process(rs_cfg, tmp_path):
    """A second tail process starting while the first holds the lock exits with EXIT_LOCKED (5)."""
    env_file = tmp_path / "test.env"
    env_file.write_text("", encoding="utf-8")
    os.chmod(env_file, 0o600)
    status_file = Path(rs_cfg.process_status_file)
    status_file.write_text("tail=1\n", encoding="utf-8")

    with FakeXrpld(first=32570, latest=32579) as node:
        env = {
            **os.environ,
            "XRPL_INGEST_HOME": str(tmp_path),
            "ENV_FILE": str(env_file),
            "MONGO_URI": rs_cfg.mongo_uri,
            "DB_NAME": rs_cfg.db_name,
            "SERVERS": node.url,
            "POLLING_INTERVAL_SECONDS": "0.2",
            "PROCESS_STATUS_FILE": str(status_file),
        }
        p1 = subprocess.Popen(
            [sys.executable, "-m", "xrpl_ingest", "tail"],
            cwd=str(ROOT), env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )
        try:
            time.sleep(1.5)
            p2 = subprocess.run(
                [sys.executable, "-m", "xrpl_ingest", "tail"],
                cwd=str(ROOT), env=env, capture_output=True, text=True, timeout=15,
            )
            assert p2.returncode == 5
        finally:
            status_file.write_text("tail=0\n", encoding="utf-8")
            p1.communicate(timeout=15)
        assert p1.returncode == 0
