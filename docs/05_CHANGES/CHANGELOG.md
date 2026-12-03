# Changelog

All notable changes to this project will be documented in this file.

## [Unreleased]

### Added
- Added WebSocket `subscribe` (`streams=["ledger"]`) push wakeups (`WsSource.subscribe_ledgers()` / `wait_for_ledger()`) and periodic lag-aware `probe_health(max_lag=10)` in `xrpl_ingest/source.py` and `xrpl_ingest/tail.py`, plus `AdaptiveConcurrency` (AIMD) in `xrpl_ingest/fetcher.py` and `xrpl_ingest/backfill.py`.
- Added per-server circuit breaker (`SOURCE_COOLDOWN_SECONDS`), multi-connection pooling (`SOURCE_CONNS_PER_SERVER`), `WsSource.server_health()` / `WsSource.probe_health()` in `xrpl_ingest/source.py`, and `MONGO_MAX_POOL_SIZE` in `xrpl_ingest/config.py` to increase effective request throughput and reduce failover downtime (also documented in `.env.example`).
- Added `--fast-bulk` CLI flag on `backfill` (`BACKFILL_FAST_BULK` env var in `xrpl_ingest/config.py`) and `MongoStore.save_ledger_bundles_bulk(...)` (`verify_readback=False`) to bypass per-ledger MongoDB transaction splitting and per-ledger attempt tracking during high-throughput historical backfills while preserving lease fencing and `rs0` snapshot transactions for `tail` and default `backfill`.

### Changed
- Batched `_verify_bundle_readback` via `_verify_bundles_readback` (`2` `$in` queries instead of `2*N` per batch) in `xrpl_ingest/store.py`, raised `WRITE_BATCH_LEDGERS=32` / `WRITE_BATCH_DOCUMENTS=4000` and scoped `release_memory()` to chunk boundaries in `xrpl_ingest/backfill.py`, and added `SOURCE_ROUND_ROBIN` (`WsSource(..., round_robin=True)`) for multi-node request scaling (`2.24x` synthetic benchmark speedup: `137.3` → `307.5` ledgers/s).
- Added `release_memory()` (`gc.collect()` + Linux `malloc_trim(0)`) in `xrpl_ingest/fetcher.py` and `xrpl_ingest/backfill.py` so fetched ledger bundles and write batches are released from RAM immediately after MongoDB persistence.
- Changed `_auto_retry_failed` in `xrpl_ingest/tail.py` to trigger **only** when `>= 100` failed ledgers are queued (removed the 60-second periodic timer trigger to avoid unnecessary CPU/RAM checks).
- Expanded `README.md` with a step-by-step **Installation & Setup** guide covering automated `install.sh` (`--mode test` / `--mode server`), manual/developer `.venv` + `.env` setup, MongoDB `rs0` initialization, and `systemd` quick commands.
- Added a complete 13-command CLI reference table and exit-code guide to `README.md`.

### Fixed
- Capped `recovery_range` documents in `last_processed_block_no` to at most `10` (`MongoStore.prune_recovery_ranges(keep=10)` in `schedule_recovery_range`) and auto-deleted single-ledger `recovery_range:N-N` entries inside `save_ledger_bundles` once recovered.
- Added a `retry_cooldown_until` backoff to `_auto_retry_failed` in `xrpl_ingest/tail.py` so `tail` does not tight-loop when `>= 100` unrecoverable/pruned ledgers remain in `failed_transactions`.
- Bounded `ledger_progress` documents in `last_processed_block_no` to at most `20` recent ledgers on every write (`save_ledger_bundles` and `record_ledger_attempt` via `MongoStore.prune_ledger_progress(keep=20)`), so `last_processed_block_no` stays bounded even without `reconcile` running.
- Removed `logging` calls inside `request_stop` and `_graceful_sigint` signal handlers (`xrpl_ingest/support/runcontrol.py`) to eliminate `QueueHandler`/`BufferedWriter` deadlock risks on `SIGTERM`/`SIGINT`.
- Added a 5s timeout to `WsSource._drop` (`conn.ws.close()`) in `xrpl_ingest/source.py`.
- Fixed `run_backfill(..., inline=True)` reusing a closed-loop `WsSource` across `discover()` and `run_all()`, and added a 15s grace-period escalation in `_run_pool` before terminating wedged workers (`xrpl_ingest/backfill.py`).
- Mapped `StopRequested` to exit code `1` (`EXIT_FAILED`), bounded `backfill` heartbeat thread join (`5s`) with `PyMongoError` guard on lease release, and offloaded `_print_ledger_progress` via `asyncio.to_thread` in `xrpl_ingest/cli.py`.

### Removed
- Removed automated Linux installer (`install.sh`, `setup/`) and installer-only tests (`tests/test_linux_install_safety.sh`, `tests/check_python.sh`, `tests/test_edit_cfg.py`, `tests/test_envfile.py`, `tests/test_xrpld_check.py`); moved `monitor_services.sh` to `deploy/systemd/monitor_services.sh` and replaced `README.md` setup with a complete step-by-step manual installation, node-sync, MongoDB `rs0`, and verification guide.
- Merged `requirements-dev.txt` into `requirements.txt` and `reconcile_range.txt.example` into `backfill_range.txt.example`, removing the duplicate files and updating CI, `setup/common.sh`, `deploy/systemd/xrpl-reconcile.timer`, `README.md`, and `docs/ARCHITECTURE.md`.
- Removed unused imports (`threading`, `uuid`, `BACKFILL_LEASE_SECONDS`) from `xrpl_ingest/backfill.py` and dead function `first_line` from `xrpl_ingest/support/runcontrol.py`.
- Removed Windows-only files (`install.cmd`, `install.ps1`, `deploy/windows/`, `tests/start_overnight.ps1`, `tests/windows_resource_snapshot.ps1`) and their two `skipif(os.name != "nt")` tests in `tests/test_environment_fixes.py`.

### Checked / Verified
- Verified local Ubuntu 26.10 (`x86_64`) environment with Python 3.12.16 (`.venv` via `uv`) and locked dependencies (`requirements-linux-py312-x86_64.lock`).
- Verified full `pytest` suite (`956 passed, 8 skipped`), including 4 live MongoDB integration tests against local `mongod` 8.0.38.
- Verified `tests/check_python.sh` (fails without `FORCE=1` due to Ubuntu 26.10 being outside the reviewed OS matrix; passes with `FORCE=1`).
- Ran `xrpl_ingest doctor` and `xrpl_ingest health` against local MongoDB (`127.0.0.1:27017`), identifying two local blockers: standalone MongoDB (replica set required for transactions) and no local `xrpld` node on `127.0.0.1:6006`.
- Verified `tests/benchmark_ingest.py` (`442.0 ledgers/s` median, all runs verified), `tests/test_linux_install_safety.sh` (`PASS`), `systemd-analyze verify` on all 7 rendered `deploy/systemd/` units (`exit 0`), and an end-to-end CLI feature matrix against a disposable MongoDB 8.0.38 replica set + `FakeXrpld`.
