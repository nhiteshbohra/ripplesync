"""Operator-perspective end-to-end journeys and XRPL domain integrity tests.

Exercises RippleSync (python -m xrpl_ingest) as an operator using subprocess CLI
invocations against an isolated disposable MongoDB replica-set database and FakeXrpld.
Never touches .env or production databases.
"""
from __future__ import annotations

import os
import subprocess
import sys
import time
import uuid
from pathlib import Path

import pytest
from pymongo import MongoClient
from pymongo.errors import PyMongoError

from fake_xrpld import FakeXrpld, tx_count
from xrpl_ingest.store import MongoStore
from xrpl_ingest.config import Config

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
def op_env(tmp_path):
    db_name = f"{DB_PREFIX}{uuid.uuid4().hex}"
    env_file = tmp_path / ".env"
    env_file.write_text("", encoding="utf-8")
    os.chmod(env_file, 0o600)
    status_file = tmp_path / "process_status.txt"
    range_file = tmp_path / "backfill_range.txt"
    base_env = {
        **os.environ,
        "XRPL_INGEST_HOME": str(tmp_path),
        "ENV_FILE": str(env_file),
        "MONGO_URI": f"{MONGO_RS}&serverSelectionTimeoutMS=2000",
        "DB_NAME": db_name,
        "CHUNK_SIZE": "10",
        "NUM_PROCESSES": "2",
        "CONCURRENCY": "4",
        "POLLING_INTERVAL_SECONDS": "0.2",
        "PROCESS_STATUS_FILE": str(status_file),
        "BACKFILL_RANGE_FILE": str(range_file),
    }
    yield base_env, db_name, tmp_path
    client = MongoClient("mongodb://127.0.0.1:27017", serverSelectionTimeoutMS=5000)
    try:
        client.drop_database(db_name)
    finally:
        client.close()


def _cli(env: dict[str, str], *args: str, timeout: int = 30) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-m", "xrpl_ingest", *args],
        cwd=str(ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout,
    )


def test_journey_b_historical_backfill_idempotency_and_unavailable_range(op_env):
    """Journey B: backfill -> verify XRPL relationships -> idempotent rerun -> unavailable range."""
    env, db_name, _ = op_env
    lo, hi = 32570, 32599
    with FakeXrpld(first=lo, latest=hi) as node:
        env = {**env, "SERVERS": node.url}

        r1 = _cli(env, "backfill", "--start", str(lo), "--end", str(hi))
        assert r1.returncode == 0, r1.stdout + r1.stderr

        # Idempotent repeat of exact same range
        r2 = _cli(env, "backfill", "--start", str(lo), "--end", str(hi))
        assert r2.returncode == 0, r2.stdout + r2.stderr

        # Unavailable range -> exit 3
        r_unavail = _cli(env, "backfill", "--start", "32570", "--end", str(hi + 5))
        assert r_unavail.returncode == 3

        # Invalid range -> exit 2
        r_bad = _cli(env, "backfill", "--start", "40000", "--end", "32570")
        assert r_bad.returncode == 2

        # Verify actual MongoDB records, tx-to-ledger relationships, and metadata
        client = MongoClient("mongodb://127.0.0.1:27017")
        try:
            db = client[db_name]
            assert db["block_number"].count_documents({}) == 30
            expected_txs = sum(tx_count(i) for i in range(lo, hi + 1))
            assert db["transactions"].count_documents({}) == expected_txs
            assert db["internal_data"].count_documents({}) == expected_txs
            for ldoc in db["block_number"].find({}):
                bn = ldoc["block_number"]
                assert db["transactions"].count_documents({"block_number": bn}) == ldoc["num_transactions"]
                assert len(ldoc["block_hash"]) == 64
                assert len(ldoc["parent_hash"]) == 64
        finally:
            client.close()


def test_journey_c_overlap_between_backfill_and_live_tail_no_duplicates(op_env):
    """Journey C: backfill 32570-32589 then live tail 32590-32599 -> zero gaps or duplicates."""
    env, db_name, tmp_path = op_env
    status_file = tmp_path / "process_status.txt"
    with FakeXrpld(first=32570, latest=32599) as node:
        env = {**env, "SERVERS": node.url}

        assert _cli(env, "backfill", "--start", "32570", "--end", "32589").returncode == 0

        status_file.write_text("tail=1\n", encoding="utf-8")
        proc = subprocess.Popen(
            [sys.executable, "-m", "xrpl_ingest", "tail"],
            cwd=str(ROOT),
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        time.sleep(2.0)
        status_file.write_text("tail=0\n", encoding="utf-8")
        out, _ = proc.communicate(timeout=15)
        assert proc.returncode == 0, out

        client = MongoClient("mongodb://127.0.0.1:27017")
        try:
            db = client[db_name]
            assert db["block_number"].count_documents({}) == 30
            assert db["transactions"].count_documents({}) == sum(tx_count(i) for i in range(32570, 32600))
            assert db["last_processed_block_no"].find_one({"_id": "last_processed_ledger"})["index"] == 32599
        finally:
            client.close()


def test_journey_d_e_unreachable_mongo_and_secret_redaction(op_env):
    """Journey D/E: unreachable MongoDB fails with exit 4 and never leaks credentials."""
    env, _, _ = op_env
    bad_env = {
        **env,
        "MONGO_URI": "mongodb://secret_user:super_secret_pw@127.0.0.1:27999/?serverSelectionTimeoutMS=500",
        "SERVERS": "ws://127.0.0.1:1",
    }
    res = _cli(bad_env, "status")
    assert res.returncode == 4
    combined = res.stdout + res.stderr
    assert "super_secret_pw" not in combined
    assert "secret_user" not in combined

    cfg_res = _cli(bad_env, "config")
    assert cfg_res.returncode == 0
    assert "super_secret_pw" not in cfg_res.stdout
