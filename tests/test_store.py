from datetime import datetime, timedelta, timezone

import mongomock
import pytest

from conftest import NOW, make_result
from xrpl_ingest.errors import ConfigError
from xrpl_ingest.store import LAST_LEDGER_ID
from xrpl_ingest.transform import parse_ledger_result


def bundle(idx, n=2):
    return parse_ledger_result(idx, make_result(idx, n), NOW)


def test_indexes_created(store):
    # unique indexes are what make every upsert idempotent; a plain index would allow duplicates
    for coll, name in [(store.txs, "hash_1"), (store.ledgers, "block_number_1"),
                       (store.metas, "transaction_hash_1"), (store.failed, "block_number_1")]:
        assert coll.index_information()[name].get("unique") is True, (coll.name, name)


def test_removed_indexes_stay_removed_after_restart(store):
    from xrpl_ingest.store import MongoStore

    restarted = MongoStore(store.client, store.cfg)
    restarted.ensure_indexes()
    for coll, names in [
        (restarted.ledgers, {"block_number_1"}),
        (restarted.txs, {"hash_1", "block_number_1"}),
        (restarted.metas, {"transaction_hash_1", "block_number_1"}),
        (restarted.failed, {"block_number_1"}),
        (restarted.meta, {"kind_1_start_1"}),
    ]:
        assert set(coll.index_information()) - {"_id_"} == names, coll.name


def test_new_tx_fields_roundtrip_and_query(store):
    from bson.decimal128 import Decimal128
    a, b = "rHb9CJAWyB4rj91VRWn96DkukG4bwdtyTh", "rPT1Sjq2YGrBMTttX4GZHjKu9dyfzbpAYe"
    result = make_result(1, 1)
    tx = result["ledger"]["transactions"][0]
    tx["tx_json"].update(Account=a, Destination=b)
    tx["meta"]["delivered_amount"] = "1000000"
    store.save_ledger_bundle(*parse_ledger_result(1, result, NOW))
    doc = store.txs.find_one({"affected_accounts": b})
    assert doc["affected_accounts"] == sorted([a, b])
    assert doc["delivered_xrp"] == Decimal128("1.000000") and doc["delivered_amount"] == 1000000


def test_save_is_idempotent_and_replaces(store):
    store.save_ledger_bundle(*bundle(1))
    store.save_ledger_bundle(*bundle(1))
    assert store.txs.count_documents({}) == 2
    assert store.metas.count_documents({}) == 2
    assert store.ledgers.count_documents({}) == 1


def test_save_empty_ledger(store):
    store.save_ledger_bundle(*bundle(1, 0))
    assert store.ledgers.count_documents({}) == 1 and store.txs.count_documents({}) == 0
    assert store.ledger_progress(1, 1)["ingested_contiguous"] == 1


def test_checkpoint_roundtrip(store):
    assert store.get_checkpoint() == 0
    store.set_checkpoint(50)
    store.set_checkpoint(51)
    assert store.get_checkpoint() == 51


def test_legacy_string_checkpoint_is_converted_once(store, caplog):
    """A legacy doc with index "100" (a string) sorts above every number in BSON, so $max
    alone would never move it again: tail would restart from 100 forever."""
    store.meta.insert_one({"_id": LAST_LEDGER_ID, "index": "100"})
    assert store.get_checkpoint() == 100
    with caplog.at_level("WARNING", logger="xrpl_ingest.store"):
        store.set_checkpoint(150)
        store.set_checkpoint(160)
    assert store.get_checkpoint() == 160
    assert store.meta.find_one({"_id": LAST_LEDGER_ID})["index"] == 160  # stored as a number
    assert len([m for m in caplog.messages if "not a number" in m]) == 1


def test_legacy_string_checkpoint_ahead_is_kept(store):
    store.meta.insert_one({"_id": LAST_LEDGER_ID, "index": "500"})
    store.set_checkpoint(150)
    assert store.meta.find_one({"_id": LAST_LEDGER_ID})["index"] == 500  # never moves back


def test_highest_ledger(store):
    assert store.highest_ledger() == 0
    for idx in (7, 30, 12):
        store.save_ledger_bundle(*bundle(idx))
    assert store.highest_ledger() == 30


def test_highest_ledger_reports_damaged_block_number(store):
    store.ledgers.insert_one({"block_number": "broken"})
    with pytest.raises(ConfigError, match="block_number"):
        store.highest_ledger()


def test_checkpoint_never_moves_back(store):
    store.set_checkpoint(100)
    store.set_checkpoint(50)  # e.g. a second, older tail process
    assert store.get_checkpoint() == 100
    assert store.meta.find_one({"_id": LAST_LEDGER_ID})["updated_at"] is not None


def test_chunk_progress(store):
    store.mark_chunk_done(10, 19, ok=10, failed=0)
    with pytest.raises(ValueError, match="failed ledgers"):
        store.mark_chunk_done(20, 29, ok=9, failed=1)
    store.mark_chunk_done(10, 19, ok=10, failed=0)  # re-mark: no duplicate
    assert store.done_chunks(0, 100) == {(10, 19)}
    assert store.done_chunks(15, 100) == set()
    assert store.done_chunks(0, 25) == {(10, 19)}


def test_chunk_docs_do_not_disturb_checkpoint(store):
    store.mark_chunk_done(1, 5, 5, 0)
    assert store.get_checkpoint() == 0


def test_failure_counts_and_clear(store):
    store.record_failure(5, "a")
    store.record_failure(5, "b")
    store.record_failure(3, "c")
    assert store.list_failed() == [3, 5]
    assert store.failed.find_one({"block_number": 5})["retry_count"] == 2
    store.clear_failure(5)
    store.clear_failure(99)  # unknown: no error
    assert store.list_failed() == [3]


def test_find_gaps(store):
    for i in (1, 2, 5, 6, 9):
        store.save_ledger_bundle(*bundle(i, 0))
    assert store.find_gaps(1, 10) == [(3, 4), (7, 8), (10, 10)]
    assert store.find_gaps(1, 2) == []
    assert store.find_gaps(20, 25) == [(20, 25)]


def test_tx_count_mismatch_detected(store):
    store.save_ledger_bundle(*bundle(1, 3))
    store.save_ledger_bundle(*bundle(2, 2))
    store.txs.delete_one({"block_number": 2})  # simulate lost tx
    assert store.tx_count_mismatches(1, 2) == [(2, 2, 1)]
    store.txs.delete_many({"block_number": 1})
    assert store.tx_count_mismatches(1, 2) == [(1, 3, 0), (2, 2, 1)]


def test_deep_verify_queries(store):
    for i in (3, 1, 2, 5):
        store.save_ledger_bundle(*bundle(i))
    assert store.ledger_numbers(1, 4) == [1, 2, 3] and store.ledger_numbers(6, 9) == []
    assert store.ledger_links(2, 5) == [(2, "LH2", "LH1"), (3, "LH3", "LH2"), (5, "LH5", "LH4")]
    assert store.tx_hashes(2) == {"H2_0", "H2_1"} and store.tx_hashes(4) == set()


def test_find_tx(store):
    store.save_ledger_bundle(*bundle(4))
    doc = store.find_tx("H4_1")
    assert doc["block_number"] == 4 and "_id" not in doc
    assert store.find_tx("nope") is None


def test_stats(store):
    store.save_ledger_bundle(*bundle(1))
    s = store.stats()
    assert s["failed"] == 0 and s["checkpoint"] == 0


def test_incomplete_bundle_is_rejected_before_ledger_commit(store):
    ledger, txs, metas = bundle(81)
    with pytest.raises(ValueError, match="expected 2 transactions"):
        store.save_ledger_bundle(ledger, txs, metas[:1])
    assert store.ledgers.find_one({"block_number": 81}) is None


def test_transaction_hash_cannot_be_overwritten_by_another_ledger(store):
    first = bundle(82)
    second = bundle(83)
    second[1][0]["hash"] = first[1][0]["hash"]
    second[2][0]["transaction_hash"] = first[1][0]["hash"]
    store.save_ledger_bundle(*first)
    with pytest.raises(Exception):
        store.save_ledger_bundle(*second)
    assert store.ledgers.find_one({"block_number": 83}) is None
    assert store.txs.find_one({"hash": first[1][0]["hash"]})["block_number"] == 82


def test_bundle_mismatch_and_progress_stages(store):
    store.record_ledger_attempt(84)
    assert store.ledger_progress(84, 85) == {
        "attempted": 1, "ingested": 0, "verified": 0,
        "attempted_contiguous": 1, "ingested_contiguous": 0, "verified_contiguous": 0,
    }
    store.save_ledger_bundle(*bundle(84))
    assert store.ledger_progress(84, 84)["ingested_contiguous"] == 1
    store.metas.delete_one({"block_number": 84})
    assert store.bundle_mismatches(84, 84) == [(84, 2, 2, 1)]
    assert store.ledger_progress(84, 84)["ingested_contiguous"] == 0


def test_recovery_jobs_persist_claim_and_reject_stale_fencing_token(store):
    from datetime import datetime, timedelta, timezone

    job_id = store.schedule_recovery_range(90, 99, "not yet available",
                                           blocked=True, retry_after_seconds=0)
    now = datetime.now(timezone.utc)
    claimed = store.claim_recovery_job("worker-a", now=now)
    assert claimed["_id"] == job_id and claimed["fencing_token"] == 1
    stolen = store.claim_recovery_job(
        "worker-b", now=now + timedelta(seconds=301), lease_seconds=30)
    assert stolen["_id"] == job_id and stolen["fencing_token"] == 2
    assert not store.renew_recovery_lease(job_id, 1, now=now + timedelta(seconds=302))
    assert not store.finish_recovery_job(job_id, 1, "verified")
    assert store.finish_recovery_job(job_id, 2, "blocked", reason="source lacks range",
                                     retry_after_seconds=60)
    saved = store.recovery_jobs(status="blocked")
    assert len(saved) == 1 and saved[0]["reason"] == "source lacks range"


def test_recovery_lease_renewal_prevents_duplicate_claim(store):
    from datetime import datetime, timedelta, timezone

    job_id = store.schedule_recovery_range(100, 110, "long verification")
    now = datetime.now(timezone.utc)
    claimed = store.claim_recovery_job("worker-a", now=now, lease_seconds=300)
    assert claimed["_id"] == job_id
    assert store.renew_recovery_lease(
        job_id, claimed["fencing_token"], now=now + timedelta(seconds=200),
        lease_seconds=300)
    assert store.claim_recovery_job(
        "worker-b", now=now + timedelta(seconds=301), lease_seconds=300) is None


def test_source_verification_advances_only_verified_progress(store):
    store.record_ledger_attempt(100)
    store.save_ledger_bundle(*bundle(100, 0))
    store.schedule_recovery_range(100, 100, "verification pending")
    before = store.ledger_progress(100, 100)
    assert before["ingested_contiguous"] == 1 and before["verified_contiguous"] == 0
    store.mark_ledgers_verified(100, 100)
    after = store.ledger_progress(100, 100)
    assert after["verified_contiguous"] == 1
    assert store.recovery_jobs(status="verified") == []
    assert store.recovery_jobs(status="pending")[0]["start"] == 100


def test_recovery_job_cannot_be_marked_verified_without_full_node_evidence(store):
    job_id = store.schedule_recovery_range(120, 122, "verification pending")
    claimed = store.claim_recovery_job("worker")

    with pytest.raises(ValueError, match="requires verification evidence"):
        store.finish_recovery_job(job_id, claimed["fencing_token"], "verified")

    with pytest.raises(ValueError, match="covering the complete job range"):
        store.finish_recovery_job(
            job_id, claimed["fencing_token"], "verified",
            verification={
                "start": 120, "end": 122, "checked_ranges": [(121, 122)],
                "node_checked": True, "remaining": 0, "stopped": False,
            })

    assert store.recovery_jobs(status="running")[0]["start"] == 120


def test_reconciliation_records_exact_bounded_source_coverage(store):
    partial = store.record_reconciliation_pass(
        200, 209, source_ranges=[(203, 209)], checked_ranges=[(203, 209)],
        remaining=0, node_checked=True)
    assert partial["status"] == "incomplete"
    assert partial["uncovered_ranges"] == [[200, 202]]
    assert partial["coverage_complete"] is False

    verified = store.record_reconciliation_pass(
        200, 209, source_ranges=[(200, 204), (207, 220)],
        checked_ranges=[(200, 204), (205, 209)], remaining=0, node_checked=True)
    assert verified["status"] == "verified"
    assert verified["coverage_complete"] is True
    assert verified["uncovered_ranges"] == []
    stored = store.meta.find_one({"_id": "reconciliation_range:200-209"})
    persisted_at = stored["last_checked_at"].replace(tzinfo=timezone.utc)
    assert abs((persisted_at - verified["last_checked_at"]).total_seconds()) < 0.001


def test_tail_lease_has_one_owner_and_rejects_stale_fencing_tokens(store):
    now = datetime.now(timezone.utc)
    token_a = store.claim_tail_lease("host-a", now=now, lease_seconds=300)
    assert token_a == 1
    assert store.claim_tail_lease("host-b", now=now + timedelta(seconds=1)) is None
    assert store.renew_tail_lease("host-a", token_a, now=now + timedelta(seconds=200))

    token_b = store.claim_tail_lease(
        "host-b", now=now + timedelta(seconds=501), lease_seconds=300)
    assert token_b == 2
    assert not store.tail_lease_valid("host-a", token_a, now=now + timedelta(seconds=502))
    assert store.tail_lease_valid("host-b", token_b, now=now + timedelta(seconds=502))
    assert not store.release_tail_lease("host-a", token_a, now=now + timedelta(seconds=503))


def test_backfill_lease_serializes_hosts_and_fences_old_owner(store):
    now = datetime.now(timezone.utc)
    token_a = store.claim_backfill_lease("host-a", now=now, lease_seconds=300)
    assert token_a == 1
    assert store.claim_backfill_lease("host-b", now=now + timedelta(seconds=1)) is None

    token_b = store.claim_backfill_lease(
        "host-b", now=now + timedelta(seconds=301), lease_seconds=300)
    assert token_b == 2
    assert not store.release_backfill_lease("host-a", token_a, now=now + timedelta(seconds=302))
    assert store.release_backfill_lease("host-b", token_b, now=now + timedelta(seconds=303))


def test_fenced_write_fails_closed_without_transaction_support(cfg):
    from xrpl_ingest.store import MongoStore, TAIL_OWNER_ID

    store = MongoStore(mongomock.MongoClient(), cfg)
    store.meta.insert_one({
        "_id": TAIL_OWNER_ID, "kind": "tail_owner", "worker_id": "worker",
        "fencing_token": 1, "lease_until": datetime.now(timezone.utc) + timedelta(minutes=5),
    })
    with pytest.raises(ConfigError, match="replica-set or sharded transaction support"):
        store.run_fenced_write("tail", "worker", 1, lambda: store.set_checkpoint(10))


def test_rolling_verification_queue_tracks_each_ingested_ledger(store):
    store.save_ledger_bundle(*bundle(201, 0))
    store.save_ledger_bundle(*bundle(202, 0))
    assert store.pending_ledger_verifications(10) == [201, 202]
    assert store.count_unverified_ledgers() == 2

    store.mark_ledgers_verified(201, 201)
    store.record_ledger_verification_failure(202, "source unavailable", retry_after_seconds=300)
    assert store.pending_ledger_verifications(10) == []
    assert store.count_unverified_ledgers() == 1
    assert store.pending_ledger_verifications(
        10, now=datetime.now(timezone.utc) + timedelta(seconds=301)) == [202]


def test_rolling_reconciliation_persists_exact_checked_coverage(store):
    record = store.record_rolling_reconciliation_pass(
        checked_ledgers=[202, 201, 205], verified_ledgers=[201, 202],
        remaining_unverified=1, source_ranges=[(201, 203), (205, 206)],
        node_checked=True)
    assert record["status"] == "issues"
    assert record["checked_ranges"] == [[201, 202], [205, 205]]
    saved = store.meta.find_one({"_id": "rolling_reconciliation"})
    assert saved["remaining_unverified"] == 1


def test_mark_ledgers_verified_retains_only_last_ten_verified_progress_docs(store):
    for n in range(100, 116):
        store.save_ledger_bundle(*bundle(n, 0))
    # Verify 100..114 (15 ledgers); leave 115 unverified
    store.mark_ledgers_verified(100, 114)

    verified = sorted(
        d["ledger"] for d in store.meta.find({"kind": "ledger_progress", "verified": True}, {"ledger": 1})
    )
    assert verified == list(range(105, 115))  # only latest 10 retained (100..104 deleted)
    assert store.pending_ledger_verifications(10) == [115]  # unverified preserved


def test_save_ledger_bundle_retains_at_most_twenty_progress_docs(store):
    for n in range(1, 67):
        store.save_ledger_bundle(*bundle(n, 0))
    kept = sorted(
        d["ledger"] for d in store.meta.find({"kind": "ledger_progress"}, {"ledger": 1})
    )
    assert kept == list(range(47, 67))  # sliding window of 20 most recent ledgers


def test_schedule_recovery_range_caps_to_ten_and_clears_on_save(store):
    for n in range(1, 25):
        store.schedule_recovery_range(n, n, "transient")
    kept = sorted(d["end"] for d in store.meta.find({"kind": "recovery_range"}, {"end": 1}))
    assert kept == list(range(15, 25))
    store.save_ledger_bundle(*bundle(24, 0))
    assert store.meta.find_one({"_id": "recovery_range:24-24"}) is None


def test_save_ledger_bundles_bulk_persists_without_readback(store, monkeypatch):
    def fail_verify(*args, **kwargs):
        raise AssertionError("verify_readback should be skipped in bulk mode")

    monkeypatch.setattr(store, "_verify_bundles_readback", fail_verify)
    bundles = [bundle(500, 2), bundle(501, 1)]
    store.save_ledger_bundles_bulk(bundles)

    assert store.ledgers.count_documents({"block_number": {"$in": [500, 501]}}) == 2
    assert store.txs.count_documents({"block_number": {"$in": [500, 501]}}) == 3
    assert store.meta.find_one({"_id": "ledger_progress:500"}) is not None
    assert store.meta.find_one({"_id": "ledger_progress:501"}) is not None
