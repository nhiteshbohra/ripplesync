# Investigation: Can `last_processed_block_no` Be Eliminated?

**Verdict:** **NO — Keep `last_processed_block_no` (`self.meta`) as a separate collection (Option A).**  
Eliminating it into `block_number` (`self.ledgers`) breaks the non-sparse unique `block_number` index, violates the ledger commit-marker invariant, breaks `highest_ledger()` and `estimated_document_count()`, and (for a single embedded doc) hits the 16 MB BSON limit and causes severe write contention.

---

## 1. Current Schema & Indexes

- **`block_number` (`self.ledgers`, [store.py:173](../../xrpl_ingest/store.py#L173)):**
  - Index: `[("block_number", ASCENDING)], unique=True` (non-sparse).
  - Purpose: Immutable XRPL ledger headers, written **last** as the commit marker after `transactions` and `internal_data` pass `_verify_bundle_readback()`.
- **`last_processed_block_no` (`self.meta`, [store.py:179](../../xrpl_ingest/store.py#L179)):**
  - Index: `[("kind", ASCENDING), ("start", ASCENDING)], sparse=True` (plus `_id` primary index).
  - Purpose: Mutable operational control, lease, checkpoint, chunk, recovery, and reconciliation state.

---

## 2. Complete Collection Contents (Observed in `xrpl_test`)

| `kind` | `_id` Pattern | Observed Count (`xrpl_test`) | Purpose of Key Fields |
|---|---|---|---|
| *(none)* | `last_processed_ledger` | `1` | Live-tail `$max` checkpoint (`index`, `updated_at`) |
| `tail_owner` | `live_tail_owner` | `1` | Live-tail lease (`worker_id`, `fencing_token`, `fenced_write_sequence`, `lease_until`) |
| `backfill_owner` | `backfill_owner` | `1` | Shared backfill lease (`fencing_token`, `fenced_write_sequence`, `lease_until`) |
| `backfill_chunk` | `backfill_chunk:<s>-<e>` | `1` | Completed backfill chunk marker (`start`, `end`, `ok`, `failed`, `completed_at`) |
| `recovery_range` | `recovery_range:<s>-<e>` | `9` | Durable gap-recovery jobs, per-job lease, `attempts`, `next_attempt_at`, `status` |
| `reconciliation_range` | `reconciliation_range:<s>-<e>` | `1` | Bounded deep-verify coverage (`checked_ranges`, `uncovered_ranges`, `coverage_complete`) |
| `rolling_reconciliation` | `rolling_reconciliation` | `1` | Rolling verification cursor (`verified_ledgers`, `remaining_unverified`, `source_ranges`) |
| `ledger_progress` | `ledger_progress:<N>` | `2,904` | Per-ledger attempt/ingest/verify state (`attempts`, `status`, `verified`, `verification_status`) |

---

## 3. Dependencies on `last_processed_block_no`
- **`store.py`:** `run_fenced_write` (line 138), `save_ledger_bundles` (line 220), `get_checkpoint`/`set_checkpoint` (lines 285–305), `claim_tail_lease`/`renew_tail_lease`/`release_tail_lease`, `claim_backfill_lease`, `done_chunks`/`mark_chunk_done`, `schedule_recovery_range`/`claim_recovery_job`, `record_reconciliation_range`, `record_rolling_reconciliation`, `record_ledger_attempt`, `ledger_progress`, `counts`.
- **`tail.py`, `backfill.py`, `recovery.py`, `repair.py`, `cli.py`, `doctor.py`, `monitor.py`:** All depend on `self.meta` via `MongoStore` for leases, checkpoints, chunks, recovery, reconciliation, and health lag checks.

---

## 4. Three-Architecture Comparison

| Dimension | A. Separate `last_processed_block_no` (Current) | B. Embed in Every `block_number` Doc | C. Single Control Doc in `block_number` |
|---|---|---|---|
| **Unique Index (`block_number`)** | **Safe** (clean separation) | **Unsafe** for non-ledger state (leases/chunks/recovery) | **Fails** (`E11000` on `block_number: null` if >1 non-ledger doc; breaks `highest_ledger()`) |
| **Commit-Marker Integrity** | **Preserved** (`block_number` exists iff ledger is complete) | **Broken** (`ledger_progress` attempts exist *before* ledger is committed) | **Broken** (mixes control doc into `ledgers` collection) |
| **Concurrency & Locks** | **High** (per-job/per-chunk/per-ledger docs) | **Poor** (high-frequency updates on archival docs) | **Severe contention** (all workers contend on 1 doc) |
| **16 MB BSON Limit** | **Safe** (bounded per-document size) | Safe per doc, but omits range/lease docs | **Fails** at scale (108M+ `ledger_progress` / chunk entries) |
| **Query Simplicity** | **Clean** (`ledgers` = 100% ledgers; `estimated_document_count()` accurate) | Polluted | Polluted (`highest_ledger()`, `find_gaps()`, `counts()` all need filters) |

---

## 5. Compatibility & Consistency Findings
1. **Non-sparse unique index (`store.py:173`):** `self.ledgers.create_index([("block_number", ASCENDING)], unique=True)` rejects multiple documents lacking `block_number` (`E11000` duplicate `null`).
2. **`highest_ledger()` (`store.py:273-279`):** Raises `ConfigError` if any document in `block_number` lacks a valid integer `block_number`.
3. **`counts()` (`store.py:847`):** Uses `self.ledgers.estimated_document_count()`, which would miscount if control docs lived in `block_number`.

---

## 6. Recommendation, Migration, Rollback & Testing
- **Recommended Schema:** **Keep Option A** (`last_processed_block_no` separate), with bounded retention for `ledger_progress` documents: `MongoStore.mark_ledgers_verified()` calls `prune_verified_ledger_progress(keep=10)` so only the **last 10 verified `ledger_progress` documents** are retained as new ledgers are verified (while unverified `ledger_progress` documents remain until checked by `reconcile --rolling`).
- **Migration / Rollback Strategy:** Not applicable (no schema change recommended). If an operator prefers a clearer collection name, `METADATA_COLLECTION` is already configurable in `.env`.
- **Performance Implications:** Keeping `last_processed_block_no` separate avoids write amplification on `block_number` and allows `estimated_document_count()` (`O(1)`) on `block_number`.
- **Regression Tests:** Already covered by `tests/test_store.py`, `tests/test_crash_and_integrity.py`, and `tests/test_adversarial_integrity.py`.
