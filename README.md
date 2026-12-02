# RippleSync

**An independent XRP Ledger (XRPL) data synchronization system that retrieves historical ledger data and continuously synchronizes newly validated ledgers into MongoDB.** Supports historical backfilling, live ledger synchronization, data verification, recovery, and resumable ingestion.

[![CI](https://github.com/nhiteshbohra/ripplesync/actions/workflows/ci.yml/badge.svg)](https://github.com/nhiteshbohra/ripplesync/actions/workflows/ci.yml)
![Python 3.12](https://img.shields.io/badge/python-3.12-blue.svg)
![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)

> **Disclaimer:** RippleSync is an independent open-source project and is **not affiliated with, endorsed by, or sponsored by Ripple Labs**. It is a ledger data synchronization system for MongoDB—not a wallet, exchange, or XRP price/trading tracker.

`xrpl_ingest` copies validated XRP Ledger (XRPL) headers, transactions, and full transaction metadata from an operator's own `xrpld` node into MongoDB via WebSocket JSON-RPC (API v2). It supports parallel historical backfill, continuous live `tail`, transaction-fenced worker leases, automated gap recovery, and deep payload verification.

---

## Why RippleSync?

- **No public-node rate limits:** Connects directly to your own local `xrpld` / `rippled` node instead of rate-limited public endpoints, with `network_id` validation to prevent mixed-network data.
- **Lossless & crash-safe:** Writes transactions and metadata before writing the ledger document (commit marker). A crash mid-ledger never leaves a range falsely marked complete.
- **Transaction-fenced ownership:** `tail`, `backfill`, and `recover-gaps` use MongoDB replica-set transactions to fence out stale workers and prevent duplicate or conflicting writes.
- **Self-healing verification:** `verify --deep --repair`, `reconcile`, and `recover-gaps` detect missing ledgers, hash/metadata mismatches, and failed retries automatically.
- **Minimal runtime footprint:** Built on `pymongo`, `websockets`, and `python-dotenv` with hash-locked Linux dependencies (`requirements-linux-py312-x86_64.lock`).

---

## Architecture

RippleSync separates XRPL acquisition, validation/transformation, lease-fenced MongoDB persistence, verification, and operational monitoring into independent layers.

### 1. System Architecture Diagram

Solid arrows (`-->`) show data flow, dashed arrows (`-.->`) show control/configuration/lease coordination, and thick arrows (`==>`) show verification and recovery paths.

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

### Major Components
- **Acquisition (`source.py`, `fetcher.py`):** `WsSource` multiplexes JSON-RPC v2 requests over WebSocket with `network_id` validation, failover, and jittered retry backoff.
- **Transformation & Integrity (`transform.py`, `store.py`):** `parse_ledger_result` validates ledger/transaction/metadata shapes; `save_ledger_bundles` upserts `transactions` → `internal_data` → `_verify_bundle_readback` → `block_number` (commit marker written last).
- **Concurrency & Recovery (`backfill.py`, `tail.py`, `recovery.py`, `repair.py`):** `InstanceLock` + MongoDB `run_fenced_write` (`rs0` snapshot/majority transactions) prevent stale workers from writing; `verify --deep --repair`, `reconcile`, and `recover-gaps` detect and heal gaps.

### 2. Source-Code & File-Level Architecture Diagram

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

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the complete 15-section technical architecture reference and file responsibility table, and [docs/01_SPECS/DATA_MODELS.md](docs/01_SPECS/DATA_MODELS.md) for collection schemas.

---

## Prerequisites & System Requirements

- **OS:** Linux (`x86_64` Ubuntu 20.04/22.04/24.04+ or Debian 11/12 with `systemd`)
- **Python:** CPython `3.12` (tested; managed automatically via `uv` or `apt` by `install.sh`)
- **MongoDB:** `7.0` or `8.0` configured as a **replica set** (`rs0`) or sharded cluster (standalone MongoDB is rejected for fenced ingestion)
- **XRPL Node:** Local `xrpld` / `rippled` with WebSocket JSON-RPC enabled (default `ws://127.0.0.1:6006`)

| Tier | RAM | CPU | Storage | Notes |
|---|---|---|---|---|
| **Test / Development** *(verified)* | 16 GB+ | 4+ cores | 50 GB+ SSD | Pruned `xrpld` (~2h recent history) + `xrpl_test` DB (~23 MB for 33 ledgers). |
| **Recommended (Multi-process)** | 24 GB+ | 8+ cores | NVMe SSD | Smooth concurrent `backfill` (`NUM_PROCESSES=4`) + MongoDB `rs0`. |
| **Full-History Archival** *(unverified)* | 64 GB+ | 8+ cores | ~39 TB NVMe (XFS) | XRPLF `xrpld` full-history sizing guideline; not endurance-tested in this repo. |

---

## Installation & Setup

### Step 1: Clone the Repository

```bash
git clone https://github.com/nhiteshbohra/ripplesync.git
cd ripplesync
```

### Step 2: Ensure MongoDB Replica Set (`rs0`)

RippleSync requires a transaction-capable MongoDB replica set (or sharded cluster). On a single-node local MongoDB server:

```bash
# In /etc/mongod.conf, add:
# replication:
#   replSetName: "rs0"
sudo systemctl restart mongod
mongosh --eval 'rs.initiate()'
```

### Step 3: Choose Your Setup Path

#### Option A — Automated Linux Install (`install.sh`, Recommended)

Run as your normal user (the script prompts for `sudo` only when needed; re-running is safe):

```bash
# 1. Inspect hardware, Python, MongoDB, and xrpld without making changes
bash install.sh --check

# 2a. Small test server (pruned xrpld ~2h history + systemd services + live trial)
MONGO_URI="mongodb://127.0.0.1:27017/?replicaSet=rs0" bash install.sh --mode test

# 2b. Full-history production server (~64 GB RAM, ~39 TB NVMe XFS)
MONGO_URI="mongodb://127.0.0.1:27017/?replicaSet=rs0" bash install.sh --mode server
```

Useful `install.sh` flags & environment overrides:
- `--yes` — accept all defaults non-interactively
- `--skip-tests` — skip the post-install `pytest` run
- `--trial` — re-run the real-data live trial (`--mode test`)
- `FORCE=1` — bypass OS/hardware matrix checks (e.g., newer Ubuntu releases)
- `DB_PATH=/data/xrpld/nudb` — custom `xrpld` NuDB path

#### Option B — Manual / Developer Setup (Local Work & Testing)

```bash
# 1. Create a Python 3.12 virtual environment
python3.12 -m venv .venv
source .venv/bin/activate

# 2. Install dependencies
# Reproducible Linux x86_64 CPython 3.12 (runtime + tests, hash-locked):
pip install --require-hashes --only-binary=:all: -r requirements-linux-py312-x86_64.lock
# Or range-based (runtime only: requirements.txt | runtime + tests: requirements-dev.txt):
# pip install -r requirements-dev.txt

# 3. Configure environment
cp .env.example .env
chmod 600 .env
```

Edit `.env` to match your environment (see [Environment Variables](docs/04_OPERATIONS/ENVIRONMENT_VARS.md) for all options):
- `MONGO_URI=mongodb://127.0.0.1:27017/?replicaSet=rs0` *(or set `MONGO_URI_FILE` to keep credentials out of `.env`)*
- `DB_NAME=xrpl_data_collection`
- `SERVERS=ws://127.0.0.1:6006`
- `EXPECTED_NETWORK_ID=0` *(`0` = XRPL mainnet; prevents accidental testnet mixing)*

### Step 4: Verify & Start Syncing

```bash
# 1. Verify Python, dependencies, MongoDB rs0, and xrpld connectivity
python -m xrpl_ingest doctor

# 2. Check effective (redacted) config and node/DB status
python -m xrpl_ingest config
python -m xrpl_ingest status

# 3. Start live synchronization (or run a historical backfill)
python -m xrpl_ingest tail
python -m xrpl_ingest backfill --start 32570 --end 100000
```

If you installed `systemd` services via `install.sh`:

```bash
sudo systemctl status xrpl-tail
sudo systemctl restart xrpl-tail
journalctl -u xrpl-tail -f
```

---

## CLI Usage

### Quick Examples

```bash
python -m xrpl_ingest doctor                  # Check Python, deps, MongoDB rs0, and xrpld
python -m xrpl_ingest status                  # Show node complete_ledgers & DB progress
python -m xrpl_ingest health                  # Check live tail lag (0=healthy, 1=stale, 4=unreachable)

python -m xrpl_ingest backfill --start 32570 --end 100000
python -m xrpl_ingest tail                    # Follow validated ledgers live
python -m xrpl_ingest retry-failed            # Retry ledgers in failed_transactions

python -m xrpl_ingest verify --start 32570 --end 100000 --deep --repair
python -m xrpl_ingest reconcile --rolling --once
python -m xrpl_ingest recover-gaps --once
python -m xrpl_ingest fetch --ledger 108708294
python -m xrpl_ingest tx --hash <TX_HASH>
python -m xrpl_ingest monitor                 # Check systemd units & send webhook alerts
python -m xrpl_ingest config                  # Print redacted effective configuration
```

### All CLI Commands (`python -m xrpl_ingest <command>`)

| Command | Purpose | Options & Flags |
|---|---|---|
| `backfill` | Fetch historical ledgers (resumable, multi-process) | `--start START` (default: range file, else `32570`), `--end END` (default: range file, else node's latest validated), `--range-file PATH` (default: `BACKFILL_RANGE_FILE`), `--no-range-file` |
| `tail` | Follow newly validated ledgers live | *(no command-specific flags)* |
| `retry-failed` | Re-fetch ledgers recorded in `failed_transactions` | `--max-rounds MAX_ROUNDS` |
| `recover-gaps` | Automatically ingest and verify persisted historical gaps | `--once` (process at most one due job and exit), `--poll-interval SECONDS` (default: `30`) |
| `reconcile` | Continuously compare stored ledgers against the XRPL node | `--start START`, `--end END`, `--rolling` (deep-verify newly ingested ledgers from progress queue), `--batch-size N` (default: `250`), `--range-file PATH`, `--interval SECONDS` (default: `300`), `--once` |
| `verify` | Find missing ledgers and tx-count mismatches in a range | `--start START` *(required)*, `--end END` *(required)*, `--repair` (re-ingest missing/mismatched ledgers), `--deep` (check `parent_hash` links + compare tx hashes, headers, and metadata with node) |
| `fetch` | Fetch and store one ledger immediately (no chunk progress) | `--ledger N\|validated` *(required: ledger index or `validated`)* |
| `tx` | Spot-check one stored transaction against the XRPL node | `--hash H` *(required: 64-hex-digit transaction hash)* |
| `status` | Show node `complete_ledgers`, DB state, and backfill progress | *(no command-specific flags)* |
| `doctor` | Check installation, config, paths, MongoDB `rs0`, and `xrpld` | `--node` (node checks only), `--mongo` (MongoDB checks only), `--json` (machine-readable output) |
| `health` | Check whether `tail` is keeping up (`0` healthy, `1` stale, `4` unreachable) | `--max-lag N` (default: `50` ledgers), `--max-age S` (default: `120` seconds) |
| `monitor` | Check systemd units, ingestion, recovery, and verification; send alerts | *(no command-specific flags)* |
| `config` | Print effective configuration (secrets redacted) and value sources | *(no command-specific flags)* |

### Exit Codes & Graceful Stop

- **Graceful stop:** Write `current_process=0` (all commands) or `<command>=0` (`tail`, `backfill`, `retry-failed`, `recover-gaps`, `reconcile`) in `PROCESS_STATUS_FILE` (`process_status.txt`), or send `SIGTERM` / `Ctrl+C` (second `Ctrl+C` aborts with exit `130`).
- **Exit codes:**
  - `0` — OK / healthy / matching
  - `1` — Partial failures, stopped early (`stop` file / signal / `MIN_FREE_GB`), `verify` / `tx` mismatch, `health` lagging/stale, or `doctor` warnings
  - `2` — Config or usage error (including wrong `network_id` or bad MongoDB credentials)
  - `3` — `backfill` had no failures, but the node lacks some requested ledgers (`complete_ledgers`)
  - `4` — `xrpld` node or MongoDB unreachable / error
  - `5` — Another local instance holds this command's lock, or another host owns `live_tail_owner`
  - `6` — Unexpected internal error (traceback written to log)
  - `130` — Interrupted (`Ctrl+C`)

---

## MongoDB Collections

| Collection | Purpose |
|---|---|
| `block_number` | Validated ledger headers (unique index on `block_number`, written last as commit marker) |
| `transactions` | Normalized XRPL transactions (unique index on `hash`, index on `block_number`) |
| `internal_data` | Transaction metadata & memos (unique sparse index on `transaction_hash`) |
| `failed_transactions` | Permanent/retriable ledger failures (`block_number`, `reason`, `retry_count`) |
| `last_processed_block_no` | Worker leases (`live_tail_owner`, `backfill_owner`), checkpoints, chunk progress, recovery & reconciliation state |

---

## Testing

```bash
# Unit tests only (no MongoDB or xrpld required)
XRPL_INGEST_NO_INTEGRATION=1 python -m pytest -rs -q

# Full suite including live MongoDB replica-set & crash-recovery integration tests
python -m pytest -rs -q

# Synthetic throughput benchmark (writes only to a throwaway DB)
python tools/benchmarks/benchmark_ingest.py --ledgers 300 --transactions 20
```

---

## Project Structure

```text
├── xrpl_ingest/          # Core package (source, transform, store, backfill, tail, repair, recovery, cli)
│   └── support/          # Config/env helpers, doctor, monitor, alerts, runcontrol, logging
├── setup/                # Linux installer helpers (common.sh, envfile.py, edit_cfg.py, xrpld_check.py)
├── deploy/systemd/       # Systemd service & timer templates
├── tests/                # Unit, integration, and crash-recovery tests
├── tools/                # Standalone QA drivers (tools/qa/) & benchmarks (tools/benchmarks/)
├── docs/                 # Architecture, data models, operations, changelog, audit trail, archive
├── install.sh            # Automated Linux installer
├── requirements.txt      # Runtime dependencies
├── requirements-dev.txt  # Development & test dependencies
├── requirements-linux-py312-x86_64.lock  # Hash-locked Linux x86_64 CPython 3.12 dependencies
├── CONTRIBUTING.md       # Contribution workflow and coding standards
├── SECURITY.md           # Security policy and operational hardening
└── LICENSE               # MIT License
```

---

## Documentation

- [Documentation Index](docs/README.md)
- [Architecture](docs/ARCHITECTURE.md)
- [Data Models](docs/01_SPECS/DATA_MODELS.md)
- [Environment Variables](docs/04_OPERATIONS/ENVIRONMENT_VARS.md)
- [Linux Deployment Guide](docs/04_OPERATIONS/LINUX_DEPLOYMENT_GUIDE.md) & [Rollback Guide](docs/04_OPERATIONS/LINUX_ROLLBACK_GUIDE.md)
- [Changelog](docs/05_CHANGES/CHANGELOG.md)

---

## Known Limitations & Troubleshooting

- **Standalone MongoDB fails closed:** `doctor` and all ingestion commands require a MongoDB replica set (`rs0`) or sharded cluster for transaction-fenced leases.
- **Fresh `xrpld` 3.4.1-2 package `[node_db]` stanza:** `xrpld` ships with a default `[node_db]` (`online_delete=512`). On first setup, run `sudo python3 setup/edit_cfg.py /etc/xrpld/xrpld.cfg --db-path /var/lib/xrpld/db/nudb --history pruned --node-size medium --overwrite-existing` before rerunning `install.sh`.
- **Unverified in production:** 24h/72h continuous soak, multi-host MongoDB failover contention, and automated firewall/MongoDB auth hardening have not been certified in production.

---

## Contributing & License

Contributions are welcome — see [CONTRIBUTING.md](CONTRIBUTING.md) and [SECURITY.md](SECURITY.md).
Licensed under the [MIT License](LICENSE).
