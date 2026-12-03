# Task Log

## 2026-12-02 — Full Local System Check & Test Verification
- **Objective:** Run and check `xrpl_ingest` completely on the local Ubuntu 26.10 system.
- **Actions & Results:**
  - Created `.venv` with CPython 3.12.16 via `uv` and installed 13 locked packages from `requirements-linux-py312-x86_64.lock`.
  - Ran `XRPL_INGEST_NO_INTEGRATION=1 .venv/bin/python -m pytest -q`: `952 passed, 12 skipped in 10.79s`.
  - Ran `.venv/bin/python -m pytest -m integration -v`: `4 passed in 1.71s` against local `mongod` 8.0.38 (throwaway DB).
  - Ran `.venv/bin/python -m pytest -rs -q`: `956 passed, 8 skipped in 12.22s` (8 Windows-only tests skipped).
  - Ran `bash tests/check_python.sh`: exited 1 on OS check (`ubuntu 26.10` outside reviewed matrix); with `FORCE=1`, exited 0 (`PASS`).
  - Ran `xrpl_ingest doctor` and `xrpl_ingest health` (with `ENV_FILE=.env.example` and local `127.0.0.1` overrides): MongoDB 8.0.38 reachable, `mongo transactions` failed (standalone topology), `node` failed (`ws://127.0.0.1:6006` connection refused).
- **Files Created:**
  - `docs/00_OVERVIEW/PROJECT_BRIEF.md`
  - `docs/05_CHANGES/CHANGELOG.md`
  - `docs/06_AUDIT_TRAIL/TASK_LOG.md`

## 2026-12-02 — Comprehensive Feature & QA Matrix Verification
- **Objective:** Test every feature, standalone QA script, systemd unit, and failure/recovery path on the local system.
- **Actions & Results:**
  - `bash tests/test_linux_install_safety.sh`: exited 0 (`PASS`).
  - `.venv/bin/python tests/benchmark_ingest.py --ledgers 300 --transactions 20`: exited 0 (`pipeline median: 442.0 ledgers/s`, all 3 runs verified).
  - `systemd-analyze verify` on all 7 rendered `deploy/systemd/*.service` and `*.timer` units (systemd 261): exited 0 with zero warnings.
  - E2E CLI matrix against disposable MongoDB 8.0.38 replica set (`rs0` on `127.0.0.1:27018`, cleaned up on exit) + `FakeXrpld`:
    - `config`, `backfill`, `fetch`, `verify`, `verify --repair`, `tail` (graceful stop), `health`, `recover-gaps --once`: all exited `0`.
    - `doctor`: exited `1` (warning only; `mongo transactions: OK`, `node state: full`).
    - `tx`, `retry-failed`, `verify --deep`, `reconcile` (`deep=True`): hit `FakeXrpld` mock limitations (`lgrNotFound` / `unchecked`); these code paths are covered by the passing unit tests (`test_repair.py`, `test_recovery.py`, `test_cli_data.py`).
    - `monitor`: exited `2` (`ALERT_WEBHOOK_URL is not configured`, expected when unset).

## 2026-12-02 — Re-verified E2E Matrix (Gap Repair, Retry-Failed, Status, Monitor Webhook)
- `status`: exited 0 (`chunks 4/4 (100.0%), failed ledgers 0`).
- `verify` (gap detection): exited 1 after deleting `block_number=32585`; `verify --repair` exited 0 (`found=1, attempted=1, repaired=1, remaining=0`).
- `retry-failed`: exited 0 after inserting `block_number=32611` into `failed_transactions` (`failed=0` in final DB state).
- `monitor`: exited 0 with loopback HTTP webhook (`webhook_hits=8`).
- Final DB state: `ledgers=50, txs=100, failed=0`.

## 2026-12-02 — Live Systemd, Freeze/Deadlock Fixes, Windows Cleanup, & Docs Organization
- **Live Systemd (`xrpl-tail.service`):** Started cleanly after `live_tail_owner` lease expiry, ingested live ledgers (`108708311–108708350`), passed `health`, and stopped cleanly (`inactive`).
- **Live Mainnet Verification (`xrpld` 3.4.1-2 + MongoDB `rs0`):**
  - `doctor`: `0 failure(s), 0 warning(s) -> exit 0`.
  - `tx --hash 0073B3FD6BF21F09CBE9083667F053F99E183096F837DB87F385D55202A3FAD1`: `same` (`exit 0`).
  - `verify --deep` / `reconcile --once`: detected and repaired `108708293` (`repaired=1, remaining=0`), then passed deep & rolling reconciliation (`exit 0`).
- **Freeze/Deadlock Fixes:**
  - Removed `logging` from signal handlers in `xrpl_ingest/support/runcontrol.py` (`QueueHandler` deadlock fix).
  - Added 5s timeout to `WsSource._drop` and reset `self._lock = None` in `WsSource.close()` (`xrpl_ingest/source.py`).
  - Added 15s grace-period escalation in `backfill._run_pool` and proper `inline` cleanup (`xrpl_ingest/backfill.py`).
  - Mapped `StopRequested` to exit `1`, bounded `backfill` heartbeat `thread.join(timeout=5.0)` with `PyMongoError` guard, and offloaded `_print_ledger_progress` in `xrpl_ingest/cli.py`.
- **Windows Cleanup:** Removed `install.cmd`, `install.ps1`, `deploy/windows/`, `tests/start_overnight.ps1`, `tests/windows_resource_snapshot.ps1`, and 2 dead Windows-only tests in `tests/test_environment_fixes.py`.
- **Docs Organization:** Arranged all markdown files into `docs/` (`00_OVERVIEW/`, `01_SPECS/`, `02_DEVELOPMENT/`, `03_DECISIONS/`, `04_OPERATIONS/`, `05_CHANGES/`, `06_AUDIT_TRAIL/`) with [docs/README.md](../README.md).
- **Final Verification:** `.venv/bin/python -m pytest -rs -q` -> **957 passed, 2 skipped in 12.93s**; `git diff --check` -> **exit 0**.

## 2026-12-02 — Public Branding, SEO, Governance Files & Social Preview
- Implemented approved **XRPL Ingest** (`xrpl-ingest`) branding:
  - Rewrote `README.md` (SEO-optimized, concise developer-first structure linking to `docs/`).
  - Added `LICENSE` (MIT), `CONTRIBUTING.md`, `SECURITY.md`, `.github/ISSUE_TEMPLATE/{bug_report.md,feature_request.md}`, `.github/PULL_REQUEST_TEMPLATE.md`, and `docs/assets/social-preview.svg`.

## 2026-12-02 — Test Branch Cleanup, Dependency Consolidation & Tooling Organization
- Split `requirements.txt` (runtime only) and `requirements-dev.txt` (dev/tests); removed obsolete Windows `requirements-lock.txt`; retained `requirements-linux-py312-x86_64.lock`.
- Moved standalone QA/benchmark tools out of `reviews/` and `tests/` into `tools/qa/` (`clio_driver.py`, `reliability_soak.py`) and `tools/benchmarks/` (`benchmark_ingest.py`); removed obsolete WSL1/Windows harnesses (`overnight_remaining.py`, `run_remaining_tests.py`, `wsl_real_sustained.py`).
- Consolidated `docs/00_OVERVIEW/ARCHITECTURE.md`, moved historical audit reports to `docs/archive/`, fixed `SECURITY.md` branding, and verified all links in `README.md` and `docs/README.md`.
- Verified `961 passed, 2 skipped` (`pytest -rs -q`), `compileall`, `bash -n`, `git diff --check`, and clean-venv `requirements-dev.txt` install.

## 2026-12-02 — Dead Code & Unused Import Cleanup
- Removed unused imports (`threading`, `uuid`, `BACKFILL_LEASE_SECONDS`) from `xrpl_ingest/backfill.py`.
- Removed unreachable top-level helper `first_line` from `xrpl_ingest/support/runcontrol.py`.
- Verified `LOG_FORMAT` in `xrpl_ingest/config.py` is actively imported by `tests/test_config.py` and retained it.
- Verified with `.venv/bin/python -m compileall -q xrpl_ingest tests tools`, `git diff --check`, and `.venv/bin/python -m pytest -rs -q` (`980 passed, 2 skipped in 51.45s`).

## 2026-12-02 — README Complete CLI Command Reference
- Expanded `## CLI Usage` in `README.md` with a complete table of all 13 `python -m xrpl_ingest` commands, flags/defaults, graceful stop rules, and exit codes (`0`–`6`, `130`).
- Verified against `python -m xrpl_ingest <cmd> --help` and `git diff --check`.

## 2026-12-02 — README Easy Installation & Setup Guide
- Replaced `## Quick Start` with a step-by-step `## Installation & Setup` guide in `README.md` covering MongoDB `rs0` initialization, automated `install.sh` (`--check`, `--mode test`, `--mode server`, `--yes`, `--skip-tests`, `--trial`), manual `.venv` + `.env` setup, `doctor`/`status`/`tail`/`backfill` startup, and `systemd` management.

## 2026-12-02 — Merge Duplicate Requirement & Range Example Files
- Merged `requirements-dev.txt` (`pytest`, `mongomock`) into `requirements.txt` and removed `requirements-dev.txt` (retaining `requirements-linux-py312-x86_64.lock` for hash-locked Linux Python 3.12 installs).
- Merged `reconcile_range.txt.example` into `backfill_range.txt.example` and removed `reconcile_range.txt.example`, updating `.github/workflows/ci.yml`, `setup/common.sh`, `deploy/systemd/xrpl-reconcile.timer`, `README.md`, and `docs/ARCHITECTURE.md`.

## 2026-12-02 — Sliding-Window Cap (20) on `ledger_progress` in `last_processed_block_no`
- Added `MongoStore.prune_ledger_progress(keep=20)` (sharing `_prune_progress` with `prune_verified_ledger_progress(keep=10)`) and called it from `save_ledger_bundles` and `record_ledger_attempt` in `xrpl_ingest/store.py`.
- Added regression test `test_save_ledger_bundle_retains_at_most_twenty_progress_docs` in `tests/test_store.py`.

## 2026-12-03 — Automatic Failed-Ledger Retry Inside `tail`
- Added `_auto_retry_failed` to `xrpl_ingest/tail.py` so live `tail` automatically re-ingests ledgers from `failed_transactions` every 60s or immediately when `>= 100` failed ledgers are queued (up to 100 per sweep, lease-fenced via `_FencedTailStore`).
- Added unit tests `test_tail_auto_retries_failed_ledgers_after_interval` and `test_tail_auto_retries_immediately_at_100_failed_threshold` in `tests/test_tail.py` (`31 passed`).

## 2026-12-03 — Cooldown Backoff on Unrecoverable `>= 100` Failed Ledgers in `tail`
- Added `cooldown_until` backoff in `_auto_retry_failed` (`xrpl_ingest/tail.py`) when `recovered == 0`, preventing tight-loop retries when `>= 100` pruned/unrecoverable ledgers are in `failed_transactions`.
- Added regression test `test_tail_auto_retry_backs_off_when_100_failed_are_unrecoverable` in `tests/test_tail.py`.

## 2026-12-03 — Cap `recovery_range` Docs to 10 & Auto-Delete on Save
- Added `MongoStore.prune_recovery_ranges(keep=10)` (sharing `_prune_by_field` in `xrpl_ingest/store.py`) called from `schedule_recovery_range`, and auto-deleted single-ledger `recovery_range:N-N` docs in `save_ledger_bundles` when recovered.
- Added regression test `test_schedule_recovery_range_caps_to_ten_and_clears_on_save` in `tests/test_store.py`.

## 2026-12-03 — Threshold-Only (`>= 100`) Auto-Retry in `tail`
- Removed the 60-second periodic timer trigger from `_auto_retry_failed` in `xrpl_ingest/tail.py` so `tail` auto-retries failed ledgers **only** when `>= 100` failed ledgers accumulate (preserving cooldown backoff if `recovered == 0`).
- Updated `tests/test_tail.py` (`test_tail_does_not_auto_retry_below_100_threshold`, `32 passed`).

## 2026-12-03 — Manual-Only Setup & Removal of Automated Installers
- Removed `install.sh`, `setup/` (`common.sh`, `db_path_guard.sh`, `edit_cfg.py`, `envfile.py`, `xrpld_check.py`, `check_node.sh`), and installer-only tests; moved `monitor_services.sh` to `deploy/systemd/monitor_services.sh`.
- Rewrote `README.md` with a complete line-by-line, step-by-step **Manual Installation & Setup** guide covering `xrpld` installation/sync checks, MongoDB `8.0` `rs0` setup, `.venv`/`.env`, `doctor`/`config`/`status` pre-flight checks, starting `tail`/`backfill`, and manual `systemd` unit installation.

## 2026-12-03 — Immediate RAM Release After Ledger Persistence
- Added `release_memory()` (`gc.collect()` + Linux `libc.malloc_trim(0)`) in `xrpl_ingest/fetcher.py` (called after `persist_bundles` in `ingest_ledger`) and cleared/released `batch` in `xrpl_ingest/backfill.py` (`writer`) immediately after `write(batch)`.
- Added `test_ingest_ledger_releases_memory_after_persist` in `tests/test_fetcher.py`.

## 2026-12-03 — Phases 1–3 Performance & Request-Scaling Upgrade
- **Phase 1 (`xrpl_ingest/store.py`):** Batched `_verify_bundle_readback` via `_verify_bundles_readback` (`2` `$in` queries instead of `2*N` per batch).
- **Phase 2 (`xrpl_ingest/backfill.py`):** Increased `WRITE_BATCH_LEDGERS=32`, `WRITE_BATCH_DOCUMENTS=4000`, and moved `release_memory()` to chunk completion while keeping `batch.clear()` per batch.
- **Phase 3 (`xrpl_ingest/source.py`, `xrpl_ingest/config.py`, `docs/04_OPERATIONS/ENVIRONMENT_VARS.md`):** Added `SOURCE_ROUND_ROBIN` / `WsSource(..., round_robin=True)` for multi-node request scaling across `SERVERS`, plus `test_round_robin_distributes_requests_across_servers` in `tests/test_source.py`.

## 2026-12-03 — High-Throughput Fast-Bulk Backfill Mode
- Added `BACKFILL_FAST_BULK` (`Config.backfill_fast_bulk`) in `xrpl_ingest/config.py` and `--fast-bulk` CLI flag on `backfill` in `xrpl_ingest/cli.py`.
- Added `verify_readback` flag to `MongoStore.save_ledger_bundles` and `MongoStore.save_ledger_bundles_bulk` in `xrpl_ingest/store.py`, and updated `_FencedBackfillStore.fenced_write` and `process_chunk` in `xrpl_ingest/backfill.py` to write full 32-ledger batches directly without per-ledger transaction splitting or per-ledger attempt writes when `backfill_fast_bulk` is enabled.
- Added regression tests `test_save_ledger_bundles_bulk_persists_without_readback` (`tests/test_store.py`) and `test_backfill_fast_bulk_flag_sets_config` (`tests/test_cli.py`), and updated `README.md`, `docs/04_OPERATIONS/ENVIRONMENT_VARS.md`, and `docs/05_CHANGES/CHANGELOG.md`.

## 2026-12-03 — Circuit Breaker, Multi-Connection Pooling & Mongo Pool Tuning (development)
- Added `SOURCE_COOLDOWN_SECONDS` (`WsSource` per-server circuit breaker), `SOURCE_CONNS_PER_SERVER` (multi-socket pooling per server), `WsSource.server_health()`, `WsSource.probe_health()` in `xrpl_ingest/source.py`, and `MONGO_MAX_POOL_SIZE` in `xrpl_ingest/config.py`.
- Added unit tests in `tests/test_source.py` and `tests/test_config.py`, and updated `README.md` with High-Throughput & High-Availability Tuning guidance.
- Updated `.env.example` with `SOURCE_ROUND_ROBIN`, `SOURCE_COOLDOWN_SECONDS`, `SOURCE_CONNS_PER_SERVER`, `MONGO_MAX_POOL_SIZE`, and `BACKFILL_FAST_BULK`.
- Restructured `.env.example` into 7 clearly explained sections for end-user readability.

## 2026-12-03 — Live Push Subscribe, Lag-Aware Health Probing & AIMD Concurrency (development)
- Added `WsSource.subscribe_ledgers()`, `WsSource.wait_for_ledger()`, `ledgerClosed` dispatch in `_read_loop()`, and lag-aware `probe_health(max_lag=10)` in `xrpl_ingest/source.py`, wired into `xrpl_ingest/tail.py`.
- Added `AdaptiveConcurrency` (AIMD) in `xrpl_ingest/fetcher.py` and wired it into `process_chunk()` in `xrpl_ingest/backfill.py`.
- Added unit tests in `tests/test_source.py` and `tests/test_fetcher.py`, and updated `README.md` and `docs/05_CHANGES/CHANGELOG.md`.
- Rewrote `README.md` for complete beginner clarity (plain-English XRPL/`xrpld`/`rs0` overview, step-by-step setup explanations, `server_info` field table, and beginner troubleshooting table).
- Refined `README.md` with end-to-end data flow walkthrough, complete module-by-module guide (`xrpl_ingest/`, `support/`, `deploy/systemd/`, `tools/`), and expanded MongoDB collection fields & query examples.
