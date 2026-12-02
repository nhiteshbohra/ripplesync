# User Acceptance Test Plan (Operator Journeys)

Repeatable operator scenarios for **RippleSync** (`python -m xrpl_ingest`). Always use a disposable database (`xrpl_test` or `xrpl_ingest_test_*`) and never production credentials.

## Journey A — Fresh Installation & Configuration
1. Clone `https://github.com/nhiteshbohra/ripplesync.git`, check out `test`, and create a Python 3.12 `.venv`.
2. Install dependencies from `requirements-linux-py312-x86_64.lock` (or `requirements-dev.txt`).
3. Copy `.env.example` to `.env` (`chmod 600 .env`), set `MONGO_URI` (replica set `rs0`), `DB_NAME=xrpl_test`, and `SERVERS=ws://127.0.0.1:6006`.
4. Run `python -m xrpl_ingest config` and `python -m xrpl_ingest doctor` (expect `exit 0`).
5. Run `python -m xrpl_ingest fetch --ledger <VALIDATED_SEQ>` and verify `status` shows `ledgers >= 1`.

## Journey B — Historical Ledger Synchronization (`backfill`)
1. Run `python -m xrpl_ingest backfill --start N --end M` for a bounded range in `complete_ledgers`.
2. Verify `block_number`, `transactions`, and `internal_data` counts match `num_transactions` and `block_hash`/`parent_hash` are 64-hex-char hashes.
3. Re-run the exact same `backfill` range and verify idempotency (`0` duplicates).
4. Request an out-of-range end ledger (`exit 3`) and an inverted range `--start M --end N` (`exit 2`).

## Journey C — Continuous Live Synchronization (`tail`)
1. Run `backfill` up to `L`, then start `python -m xrpl_ingest tail`.
2. Confirm `last_processed_ledger` advances as new validated ledgers arrive.
3. Stop gracefully via `tail=0` in `process_status.txt` or `SIGTERM` (`exit 0`).
4. Run `python -m xrpl_ingest verify --start ... --end ... --deep --repair` and confirm zero gaps or duplicates.

## Journey D — MongoDB & Persistence Resilience
1. Point `MONGO_URI` at an unreachable port with embedded credentials and run `status` (`exit 4`, credentials redacted).
2. Point `MONGO_URI` at a standalone MongoDB and run `doctor` (fails closed on `mongo transactions`).
3. Simulate `SIGKILL` mid-backfill; confirm immediate restart returns `exit 5` while leased, and completes cleanly after lease expiry.

## Journey E — Operator Diagnostics & Health
1. Run `python -m xrpl_ingest health` while `tail` is active (`exit 0`) and while stopped (`exit 1` when lagging/stale).
2. Run `python -m xrpl_ingest tx --hash <HASH>` and confirm `same` (`exit 0`).
