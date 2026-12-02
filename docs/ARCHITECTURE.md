# RippleSync Architecture

## 1. Architecture Overview

RippleSync (`xrpl_ingest`) is an independent XRP Ledger (XRPL) data synchronization system that retrieves historical ledger data (`backfill`) and continuously synchronizes newly validated ledgers (`tail`) from an operator's own `xrpld` node into MongoDB. It is designed around crash-safe ordered writes, MongoDB replica-set lease fencing, automated gap recovery, and deep payload verification.

---

## 2. System Architecture Diagram

Solid arrows (`-->`) represent data flow, dashed arrows (`-.->`) represent control/configuration/lease coordination, and thick arrows (`==>`) represent verification and recovery paths.

```mermaid
flowchart LR
    subgraph EXT["External Systems"]
        XRPL["XRPL Network / Peers"] --> XRPLD["Local xrpld Node (WS JSON-RPC v2 :6006)"]
        MONGO[("MongoDB 7/8 Replica Set rs0 (:27017)")]
        HOOK["Operator Webhook Endpoint (Optional HTTP/HTTPS)"]
    end

    subgraph APP["Application Interface & Lifecycle"]
        CLI["CLI Entrypoint (python -m xrpl_ingest)"]
        CMDS["13 Commands: backfill, tail, retry-failed, recover-gaps, reconcile, verify, fetch, tx, status, doctor, health, monitor, config"]
        CFG["Config & Env (.env / ENV_FILE / backfill_range.txt)"]
        CTRL["Run Control (InstanceLock, StopFlag, Signals, Rotating Logs)"]
        CLI --- CMDS
        CLI -.-> CFG
        CLI -.-> CTRL
    end

    subgraph ING["Synchronization Pipelines"]
        BF["Historical Backfill (chunk planner + ProcessPoolExecutor)"]
        TL["Live Tail (poll server_info seq, checkpoint+1..latest)"]
        SRC["WsSource (multiplexed WS, failover, backoff, network_id guard)"]
        BF --> SRC
        TL --> SRC
        SRC <-->|"WS API v2: server_info, ledger, tx"| XRPLD
    end

    subgraph PROC["Processing & Integrity"]
        FET["Fetcher (RetryPolicy, prepare_ledger, persist_bundles)"]
        TR["Transform (validated check, v1/v2 tx, metadata extraction)"]
        VAL["_validate_bundle & _verify_bundle_readback"]
        SRC --> FET
        FET --> TR
        TR --> VAL
    end

    subgraph REL["Concurrency, Leases & Recovery"]
        LEASE["DB Leases & Fencing Tokens (tail / backfill / recovery)"]
        TXN["run_fenced_write (rs0 snapshot / majority txn)"]
        REC["Recovery & Verification (verify --deep --repair, reconcile, recover-gaps, retry-failed)"]
        MON["Health & Monitoring (doctor, health, monitor, alerts.py)"]
        LEASE -.-> TXN
        REC ==> SRC
    end

    subgraph DB["MongoDB Collections"]
        C_TX["transactions (unique: hash)"]
        C_META["internal_data (unique sparse: transaction_hash)"]
        C_LGR["block_number (unique: block_number — commit marker LAST)"]
        C_FAIL["failed_transactions (unique: block_number)"]
        C_CTRL["last_processed_block_no (leases, checkpoint, chunks, ledger_progress, recovery, reconcile)"]
    end

    subgraph INFRA["Deployment & Automation"]
        INST["install.sh + setup/*"]
        SYS["systemd: xrpl-tail, xrpl-backfill, xrpl-recover, xrpl-reconcile.timer, xrpl-monitor.timer"]
        INST -.-> SYS
        SYS -.-> CLI
    end

    CMDS -.-> BF
    CMDS -.-> TL
    CMDS ==> REC
    CMDS -.-> MON
    VAL --> TXN
    TXN --> C_TX
    TXN --> C_META
    TXN --> C_LGR
    TXN --> C_CTRL
    FET -.-> C_FAIL
    REC ==> C_LGR
    REC ==> C_CTRL
    MON -.-> C_CTRL
    MON -.-> HOOK
    C_TX --- MONGO
    C_META --- MONGO
    C_LGR --- MONGO
    C_FAIL --- MONGO
    C_CTRL --- MONGO
```

---

## 3. Component Descriptions

- **CLI & Dispatch (`xrpl_ingest/cli.py`, `__main__.py`):** Parses all 13 commands, acquires `InstanceLock`, installs signal handlers (`SIGTERM`, `SIGINT`, `SIGBREAK`), manages lease heartbeats, and maps exceptions to exit codes (`0` ok, `1` failed/stopped, `2` config, `3` node lacks range, `4` unreachable, `5` locked, `6` internal, `130` Ctrl+C).
- **Configuration (`xrpl_ingest/config.py`, `support/files.py`):** Loads `.env` (UTF-8/BOM/UTF-16 safe) without ancestor-directory walking, validates all settings into a frozen `Config` dataclass, and redacts `MONGO_URI` / `ALERT_WEBHOOK_URL` / server credentials.
- **XRPL Source (`xrpl_ingest/source.py`):** `WsSource` multiplexes JSON-RPC v2 requests over one WebSocket, verifies `network_id`, rotates across `SERVERS` on failure, and enforces a `5.0s` close timeout.
- **Fetcher & Transform (`xrpl_ingest/fetcher.py`, `transform.py`):** `prepare_ledger` fetches and transforms (`asyncio.to_thread` for ledgers with `>= 64` transactions); `parse_ledger_result` enforces `validated is True` and normalizes v1/v2 transactions and metadata.
- **MongoDB Store (`xrpl_ingest/store.py`):** `MongoStore` enforces `ensure_indexes()`, replica-set `run_fenced_write`, and ordered bundle persistence (`transactions` → `internal_data` → `_verify_bundle_readback` → `block_number` LAST).
- **Backfill & Tail (`xrpl_ingest/backfill.py`, `tail.py`):** `backfill` aligns chunks (`CHUNK_SIZE`, default `1000`) against `complete_ledgers` and executes across `ProcessPoolExecutor` workers; `tail` polls `server_info` and ingests `checkpoint+1..latest`.
- **Verification, Repair & Recovery (`xrpl_ingest/repair.py`, `recovery.py`):** Detects gaps, tx-count mismatches, chain breaks, and deep payload/hash/metadata mismatches; schedules and executes `recovery_range` jobs.
- **Support & Monitoring (`xrpl_ingest/support/`):** `doctor.py`, `monitor.py` (`DiskGuard`, `health`, `monitor`), `alerts.py` (webhook dispatch), `runcontrol.py` (async-signal-safe stop flags & locks), `logsetup.py`.

---

## 4. Complete Data-Flow Explanation

1. **Acquisition:** `WsSource.get_ledger(index)` sends `ledger` (`transactions: true, expand: true, api_version: 2`) to the local `xrpld` node.
2. **Validation & Transform:** `parse_ledger_result` rejects unvalidated ledgers (`NotValidated`) and malformed payloads (`MalformedLedger`), extracting `ledger_doc`, `tx_docs`, and `meta_docs`.
3. **Pre-Write Validation:** `MongoStore._validate_bundle` verifies counts, hashes, and required fields.
4. **Ordered Persistence:** `save_ledger_bundles` upserts `transactions`, then `internal_data`, calls `_verify_bundle_readback` to confirm persisted counts/hashes, and only then upserts `block_number` (the commit marker).
5. **Bookkeeping:** Clears any matching `failed_transactions` entry and records `ledger_progress:<N>` (`status: "ingested"`, `verified: false`).

---

## 5. CLI Execution Architecture

All 13 subcommands share `_main()` in `xrpl_ingest/cli.py`:
- **Read/Diagnostic commands** (`status`, `doctor`, `health`, `monitor`, `config`) run without acquiring write ingestion locks.
- **Data commands** (`backfill`, `tail`, `retry-failed`, `recover-gaps`, `reconcile`, `verify`, `fetch`, `tx`) validate `Config`, check `DiskGuard` (`MIN_FREE_GB`), and verify node readiness (`server_info`).
- **Leased commands** (`tail`, `backfill`, `recover-gaps`) acquire both a local `InstanceLock` file and a MongoDB lease document with background heartbeat renewal.

---

## 6. XRPL Connection Architecture

- `WsSource` uses `websockets.asyncio.client.connect` with `open_timeout`, `max_size=MAX_MESSAGE_MB`, and a single `asyncio.Lock` (reset to `None` in `close()` for multi-loop safety).
- `server_info` checks `network_id == EXPECTED_NETWORK_ID` (default `0` = mainnet); mismatch across all `SERVERS` raises `NetworkMismatch` (exit `2`, not retried).
- `RetryPolicy` applies exponential backoff with equal jitter (`RECONNECT_DELAY_BASE` up to `BACKOFF_MAX`).

---

## 7. MongoDB Architecture

- **Required Topology:** Replica set (`rs0`) or sharded cluster. `require_transaction_support()` fails closed on standalone `mongod`.
- **Collections & Unique Indexes:**
  - `block_number`: unique `block_number`
  - `transactions`: unique `hash`, non-unique `block_number`
  - `internal_data`: unique sparse `transaction_hash`, non-unique `block_number`
  - `failed_transactions`: unique `block_number`
  - `last_processed_block_no`: sparse `(kind, start)` plus control documents (`live_tail_owner`, `backfill_owner`, `last_processed_ledger`, `backfill_chunk:<s>-<e>`, `ledger_progress:<N>`, `recovery_range:<s>-<e>`, `reconciliation_range:<s>-<e>`, `rolling_reconciliation`)
- **Transaction Fencing:** `run_fenced_write(scope, owner_id, token, op)` updates `fenced_write_sequence` on the active lease inside a `ReadConcern("snapshot")` / `WriteConcern("majority")` transaction before executing writes; stale tokens raise `StopRequested`.

---

## 8. Backfill and Live-Tail Lifecycle

- **Backfill:** `discover_node` intersects `complete_ledgers` with `[start, end]`. Unavailable intervals are recorded as blocked `recovery_range` jobs and return exit `3` if no ledger failed. Grid-aligned chunks run in `ProcessPoolExecutor(max_workers=NUM_PROCESSES)` using `spawn` workers with queue-based logging and a `15s` stop-escalation timeout.
- **Live Tail:** Resumes from `last_processed_ledger` (or `start_after(highest_stored, latest)` if within `BIG_GAP=1000`, otherwise `latest - 1` while scheduling a `recovery_range` for the gap). Advances checkpoint monotonically via `$max`.

---

## 9. Failure Recovery Architecture

- **Partial Writes:** If a crash occurs after `transactions`/`internal_data` writes but before `block_number`, `find_gaps` / `verify` detects the missing `block_number` and `verify --repair` replays the bundle idempotently.
- **Permanent/Transient Failures:** Exhausted retries record the ledger in `failed_transactions` (`retry-failed` retries connection-lost oversized ledgers last, one at a time).
- **Reconciliation & Gap Recovery:** `reconcile --rolling` deep-checks `ledger_progress` entries; `recover-gaps` claims `recovery_range` jobs with per-job leases, backfills, and deep-verifies before marking complete.

---

## 10. Process and Systemd Architecture

- `install.sh` + `setup/common.sh` install `xrpld`, create `.venv` (Python 3.12 via `requirements-linux-py312-x86_64.lock`), configure `.env`, and render `deploy/systemd/` units:
  - `xrpl-tail.service`, `xrpl-backfill.service`, `xrpl-recover.service` (`ExecStartPre` runs `doctor --mongo --node`; `After=network-online.target mongod.service xrpld.service`).
  - `xrpl-reconcile.timer` (`1min`) → `xrpl-reconcile.service` (`reconcile --rolling --once`).
  - `xrpl-monitor.timer` (`1min`) → `xrpl-monitor.service` → `setup/monitor_services.sh` → `python -m xrpl_ingest monitor`.

---

## 11. Source-Code & File-Level Architecture Diagram

```mermaid
flowchart TB
    subgraph ENTRY["Entrypoint & CLI"]
        MAIN["xrpl_ingest/__main__.py"] --> CLI["xrpl_ingest/cli.py (build_parser, _main)"]
    end

    subgraph CORE["Core Sync & Data Pipeline"]
        CFG["xrpl_ingest/config.py (Config, ENV_VARS)"]
        ERR["xrpl_ingest/errors.py (IngestError hierarchy)"]
        RNG["xrpl_ingest/ledger_ranges.py (parse_ranges, subtract)"]
        SRC["xrpl_ingest/source.py (WsSource)"]
        FET["xrpl_ingest/fetcher.py (RetryPolicy, prepare_ledger, persist_bundles)"]
        TR["xrpl_ingest/transform.py (parse_ledger_result)"]
        STO["xrpl_ingest/store.py (MongoStore, run_fenced_write)"]
        BF["xrpl_ingest/backfill.py (run_backfill, _run_pool)"]
        TL["xrpl_ingest/tail.py (tail, _FencedTailStore)"]
        REP["xrpl_ingest/repair.py (verify_range, repair_range, compare_ledger_payloads)"]
        REC["xrpl_ingest/recovery.py (recover_jobs, _FencedStore)"]
    end

    subgraph SUP["Support & Operations (xrpl_ingest/support/)"]
        FIL["files.py (load_env, range file)"]
        LOG["logsetup.py (setup_logging, QueueListener)"]
        RUN["runcontrol.py (InstanceLock, StopFlag, signals)"]
        MON["monitor.py (DiskGuard, run_health, run_monitor)"]
        DOC["doctor.py (run_doctor, run_config)"]
        ALT["alerts.py (WebhookAlertDispatcher)"]
    end

    subgraph DEPLOY["Installer, Services & QA Tools"]
        SH["install.sh + setup/*.sh + setup/*.py"]
        SYS["deploy/systemd/*.service & *.timer"]
        QA["tools/qa/{clio_driver.py, plumb.py, reliability_soak.py}"]
        BM["tools/benchmarks/benchmark_ingest.py"]
    end

    CLI --> CFG
    CLI --> BF
    CLI --> TL
    CLI --> REC
    CLI --> REP
    CLI --> STO
    CLI --> SRC
    CLI --> DOC
    CLI --> MON
    CLI --> RUN

    CFG --> FIL
    CFG --> LOG
    BF --> SRC
    BF --> FET
    BF --> STO
    BF --> RNG
    BF --> RUN
    BF --> MON
    TL --> FET
    REC --> BF
    REC --> REP
    REC --> FET
    REC --> RNG
    REP --> FET
    REP --> TR
    REP --> RNG
    FET --> TR
    SRC --> FET
    STO --> RNG

    DOC --> STO
    DOC --> MON
    DOC --> FIL
    DOC --> RUN
    MON --> STO
    MON --> SRC
    MON --> ALT
    RUN --> FIL

    SH -.-> SYS
    SYS -.-> MAIN
    QA -.-> CLI
    BM -.-> BF
```

---

## 12. File Responsibility Reference Table

| File | Responsibility | Key Symbols | Primary Callers | External I/O |
|---|---|---|---|---|
| `xrpl_ingest/__main__.py` | Package entrypoint | `main()` | `python -m xrpl_ingest` | — |
| `xrpl_ingest/cli.py` | CLI parser, command dispatch, lease threads/tasks | `build_parser`, `_main`, `error_exit_code` | `__main__.py`, `tests/` | `stdout`/`stderr`, signals |
| `xrpl_ingest/config.py` | Frozen config, env validation, URI redaction | `Config`, `ENV_VARS`, `redact_mongo_uri` | `cli.py`, `store.py`, `source.py` | — |
| `xrpl_ingest/errors.py` | Exception hierarchy & retry classification | `IngestError`, `StopRequested`, `is_retryable` | All modules | — |
| `xrpl_ingest/ledger_ranges.py` | Pure interval math & chunk slicing | `parse_ranges`, `subtract`, `chunk_ranges` | `backfill.py`, `repair.py`, `store.py` | — |
| `xrpl_ingest/source.py` | Async WebSocket JSON-RPC v2 client & failover | `WsSource` | `cli.py`, `backfill.py`, `monitor.py` | `xrpld` WS |
| `xrpl_ingest/fetcher.py` | Retry/backoff fetch, transform & bundle persist | `RetryPolicy`, `prepare_ledger`, `ingest_ledger` | `backfill.py`, `tail.py`, `repair.py` | `WsSource`, thread pool |
| `xrpl_ingest/transform.py` | Pure ledger/tx/metadata normalization | `parse_ledger_result`, `build_ledger_doc` | `fetcher.py`, `repair.py` | — |
| `xrpl_ingest/store.py` | Idempotent MongoDB writes, indexes & fenced txns | `MongoStore`, `save_ledger_bundles`, `run_fenced_write` | `cli.py`, `backfill.py`, `doctor.py` | MongoDB (`pymongo`) |
| `xrpl_ingest/backfill.py` | Chunk planning & `ProcessPoolExecutor` workers | `run_backfill`, `process_chunk`, `_run_pool` | `cli.py`, `recovery.py` | Multiprocessing |
| `xrpl_ingest/tail.py` | Live validated ledger follower & checkpointing | `tail`, `_FencedTailStore`, `start_after` | `cli.py` | `WsSource`, `MongoStore` |
| `xrpl_ingest/repair.py` | Verification, gap/hash/metadata repair, `tx` check | `verify_range`, `repair_range`, `compare_ledger_payloads` | `cli.py`, `recovery.py` | `WsSource`, `MongoStore` |
| `xrpl_ingest/recovery.py` | Durable recovery job execution | `recover_jobs`, `_FencedStore` | `cli.py` | `MongoStore` |
| `xrpl_ingest/support/files.py` | `.env` & range-file loading (BOM/UTF-16 safe) | `load_env`, `read_range_file` | `config.py`, `doctor.py`, `runcontrol.py` | Local filesystem |
| `xrpl_ingest/support/logsetup.py` | Rotating logs, worker queue logging, ETA | `setup_logging`, `start_queue_listener` | `cli.py`, `backfill.py`, `config.py` | Log files / `stderr` |
| `xrpl_ingest/support/runcontrol.py` | Instance lock, stop file & async-signal-safe handlers | `InstanceLock`, `StopFlag`, `request_stop` | `cli.py`, `backfill.py`, `doctor.py` | Lock/stop files, signals |
| `xrpl_ingest/support/monitor.py` | Disk guard, `health`, and systemd `monitor` | `DiskGuard`, `run_health`, `run_monitor` | `cli.py`, `backfill.py`, `doctor.py` | `systemctl`, MongoDB |
| `xrpl_ingest/support/alerts.py` | Webhook alert dispatch & deduplication | `WebhookAlertDispatcher` | `monitor.py` | HTTP/HTTPS webhook |
| `xrpl_ingest/support/doctor.py` | Environment, dependency, Mongo & node diagnostics | `run_doctor`, `run_config` | `cli.py` | `xrpld`, MongoDB |
| `install.sh` & `setup/*` | Linux setup, `xrpld` config, venv & systemd install | `make_venv`, `edit_cfg.py`, `xrpld_check.py` | Operator / `xrpl-monitor` | `apt`, `uv`, `systemctl` |
| `tools/qa/*`, `tools/benchmarks/*` | Standalone QA drivers, soak & synthetic benchmark | `clio_driver`, `plumb`, `reliability_soak`, `benchmark_ingest` | Manual QA / tests | `FakeXrpld` / Clio / Mongo |

---

## 13. Critical Execution Paths

1. **Historical Backfill:** `cli._cmd_backfill` → `InstanceLock` → `claim_backfill_lease` → `run_backfill` → `discover_node` → `plan_chunks` → `_run_pool` (`ProcessPoolExecutor`) → `process_chunk` (`prepare_ledger` + `persist_bundles`) → `_FencedBackfillStore.run_fenced_write` → `save_ledger_bundles` → `mark_chunk_done`.
2. **Live Tail:** `cli._cmd_tail` → `InstanceLock` → `claim_tail_lease` → `_run_tail` (async heartbeat + `tail`) → `ingest_ledger` → `_FencedTailStore.run_fenced_write` → `save_ledger_bundle` → `set_checkpoint($max)`.
3. **Recovery & Reconciliation:** `xrpl-reconcile.timer` → `reconcile --rolling --once` → `compare_ledger_payloads` → schedules `recovery_range` on mismatch → `xrpl-recover.service` (`recover-gaps`) claims job → `repair_range` + `verify_range(deep=True)`.

---

## 14. External Dependencies

- **Runtime (`requirements.txt`):** `pymongo>=4.9,<4.11` (MongoDB 7.0/8.0), `python-dotenv>=1.2.2,<2`, `websockets>=13,<18`.
- **Development/Test (`requirements-dev.txt`):** `pytest>=8,<10`, `mongomock>=4.3,<5`.
- **Reproducible Linux Lock:** `requirements-linux-py312-x86_64.lock` (13 hash-pinned wheel packages for CPython 3.12 `x86_64`).

---

## 15. Architectural Limitations & Known Risks

- **Standalone MongoDB unsupported:** Transaction fencing requires a replica set or sharded cluster (`require_transaction_support()` fails closed).
- **Bidirectional `config` ↔ `support` imports:** `config.py` imports `support.files` and `support.logsetup`, while `support/` modules import `..config`; works cleanly today but requires care when adding module-level imports.
- **Unverified at full-history scale:** 24h/72h endurance soak (`tools/qa/reliability_soak.py`) and multi-host MongoDB failover contention remain unverified. See [KNOWN_LIMITATIONS.md](./testing/KNOWN_LIMITATIONS.md).
