"""Adversarial data-integrity, checkpoint, DiskGuard, and configuration boundary tests.

Uses a disposable MongoDB replica-set database (`xrpl_ingest_test_*`) and FakeXrpld.
"""
from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import uuid
from pathlib import Path

import pytest
from pymongo import MongoClient
from pymongo.errors import PyMongoError

from fake_xrpld import FakeXrpld
from xrpl_ingest.config import Config
from xrpl_ingest.fetcher import RetryPolicy
from xrpl_ingest.repair import repair_range
from xrpl_ingest.store import MongoStore
from xrpl_ingest.tail import tail

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[1]
MONGO_RS = "mongodb://127.0.0.1:27017/?replicaSet=rs0"
DB_PREFIX = "xrpl_ingest_test_"


@pytest.fixture(scope="module", autouse=True)
def mongo_rs_available():
    if os.environ.get("XRPL_INGEST_NO_INTEGRATION") == "1":
        pytest.skip("XRPL_INGEST_NO_INTEGRATION=1")
    client = MongoClient("mongodb://127.0.0.1:27017", serverSelectionTimeoutMS=1000)
    try:
        if not client.admin.command("hello").get("setName"):
            pytest.skip("local MongoDB is standalone; replica set required")
    except PyMongoError as e:
        pytest.skip(f"no MongoDB at 127.0.0.1:27017: {type(e).__name__}")
    finally:
        client.close()


@pytest.fixture
def adv_env(tmp_path):
    db_name = f"{DB_PREFIX}{uuid.uuid4().hex}"
    env_file = tmp_path / ".env"
    env_file.write_text("", encoding="utf-8")
    os.chmod(env_file, 0o600)
    cfg = Config(
        mongo_uri=f"{MONGO_RS}&serverSelectionTimeoutMS=3000",
        db_name=db_name,
        servers=("ws://127.0.0.1:1",),
        chunk_size=10,
        num_processes=1,
        concurrency=4,
        max_retries=2,
        request_timeout=5,
        reconnect_delay_base=0.01,
        backoff_max=0.05,
        process_status_file=str(tmp_path / "process_status.txt"),
    )
    env = {
        **os.environ,
        "XRPL_INGEST_HOME": str(tmp_path),
        "ENV_FILE": str(env_file),
        "MONGO_URI": cfg.mongo_uri,
        "DB_NAME": db_name,
        "CHUNK_SIZE": "10",
        "NUM_PROCESSES": "1",
        "CONCURRENCY": "4",
        "PROCESS_STATUS_FILE": cfg.process_status_file,
    }
    yield cfg, env, db_name, tmp_path
    client = MongoClient("mongodb://127.0.0.1:27017", serverSelectionTimeoutMS=5000)
    try:
        client.drop_database(db_name)
    finally:
        client.close()


def _cli(env: dict[str, str], *args: str, timeout: int = 30) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-m", "xrpl_ingest", *args],
        cwd=str(ROOT), env=env, capture_output=True, text=True, timeout=timeout,
    )


def test_corrupted_num_transactions_and_hashes_detected_and_repaired(adv_env):
    """Shallow & deep verify CLI detect corrupted ledger counts & parent_hash; repair heals counts."""
    cfg, env, _, _ = adv_env
    lo, hi = 32570, 32579
    with FakeXrpld(first=lo, latest=hi) as node:
        env = {**env, "SERVERS": node.url}
        assert _cli(env, "backfill", "--start", str(lo), "--end", str(hi)).returncode == 0

        store = MongoStore.from_config(cfg)
        try:
            # 1. Corrupt num_transactions -> shallow verify CLI must fail (exit 1)
            store.ledgers.update_one({"block_number": 32573}, {"$set": {"num_transactions": 999}})
        finally:
            store.close()

        v1 = _cli(env, "verify", "--start", str(lo), "--end", str(hi))
        assert v1.returncode == 1

        # 2. Corrupt parent_hash -> deep verify CLI must detect chain break (exit 1)
        store = MongoStore.from_config(cfg)
        try:
            store.ledgers.update_one({"block_number": 32574}, {"$set": {"parent_hash": "0" * 64}})
        finally:
            store.close()

        v2 = _cli(env, "verify", "--start", str(lo), "--end", str(hi), "--deep")
        assert v2.returncode == 1 and "chain breaks 1" in v2.stdout

        # 3. Repair shallow mismatch (num_transactions) and verify shallowly
        rep = _cli(env, "verify", "--start", str(lo), "--end", str(hi), "--repair")
        assert rep.returncode == 0, rep.stdout + rep.stderr
        assert _cli(env, "verify", "--start", str(lo), "--end", str(hi)).returncode == 0


def test_inconsistent_checkpoint_ahead_of_stored_ledgers_schedules_recovery(adv_env):
    """If checkpoint > highest_ledger on startup, tail schedules a recovery_range for the gap."""
    cfg, env, _, _ = adv_env
    with FakeXrpld(first=32570, latest=32589) as node:
        env = {**env, "SERVERS": node.url}
        assert _cli(env, "backfill", "--start", "32570", "--end", "32579").returncode == 0

        store = MongoStore.from_config(cfg)
        try:
            store.set_checkpoint(32585)  # checkpoint ahead of highest stored (32579)
            class _Src:
                async def latest_validated(self):
                    return 32585
            asyncio.run(tail(_Src(), store, RetryPolicy(attempts=1, jitter=False),
                             poll_interval=0.05, stop_check=lambda: False, max_iterations=1))
            jobs = list(store.meta.find({"kind": "recovery_range"}))
            assert any(j["start"] == 32580 and j["end"] == 32585 for j in jobs), jobs
        finally:
            store.close()


def test_disk_guard_blocks_backfill_when_min_free_gb_exceeded(adv_env):
    """MIN_FREE_GB exceeding available space stops backfill with exit 1 before writing."""
    _, env, db_name, _ = adv_env
    with FakeXrpld(first=32570, latest=32579) as node:
        low_env = {**env, "SERVERS": node.url, "MIN_FREE_GB": "999999"}
        res = _cli(low_env, "backfill", "--start", "32570", "--end", "32579")
        assert res.returncode == 1
        assert "free" in (res.stdout + res.stderr).lower() or "disk" in (res.stdout + res.stderr).lower()

        client = MongoClient("mongodb://127.0.0.1:27017")
        try:
            assert client[db_name]["block_number"].count_documents({}) == 0
        finally:
            client.close()


@pytest.mark.parametrize("bad_overrides", [
    {"NUM_PROCESSES": "0"},
    {"CONCURRENCY": "0"},
    {"CHUNK_SIZE": "0"},
    {"MAX_MESSAGE_MB": "0"},
    {"REQUEST_TIMEOUT": "0"},
    {"MONGO_URI": "http://127.0.0.1:27017"},
    {"SERVERS": "http://127.0.0.1:6006"},
    {"MONGO_URI_FILE": "/nonexistent/secret.txt"},
])
def test_invalid_config_boundaries_fail_with_exit_2(adv_env, bad_overrides):
    """Invalid configuration boundaries fail fast with EXIT_CONFIG (2)."""
    _, env, _, _ = adv_env
    bad_env = {**env, **bad_overrides}
    res = _cli(bad_env, "config")
    assert res.returncode == 2, f"{bad_overrides}: {res.stdout} {res.stderr}"
