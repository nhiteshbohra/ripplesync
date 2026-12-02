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

RippleSync separates acquisition, transformation, lease-fenced persistence, verification, and operational supervision into distinct layers:

### 1. End-to-End System Architecture

```mermaid
flowchart TB
    subgraph EXT["Layer A: External Systems"]
        XRPL["XRPL Mainnet / Peers"] --> XRPLD["Local xrpld Node (WS JSON-RPC v2 :6006)"]
        MONGO[("MongoDB 7/8 Replica Set rs0 (:27017)")]
    end

    subgraph APP["Layer B: RippleSync CLI & Runtime Control"]
        CLI["python -m xrpl_ingest (cli.py)"]
        CFG["Config & Env (.env / config.py / files.py)"]
        CTRL["Run Control (InstanceLock, StopFlag, Signals, logsetup.py)"]
        CLI --- CFG
        CLI --- CTRL
    end

    subgraph ING["Layer C: Data Ingestion Paths"]
        direction LR
        subgraph HIST["Historical Synchronization"]
            BF["backfill.py (plan_chunks)"] --> POOL["ProcessPoolExecutor (N workers)"]
        end
        subgraph LIVE["Live Synchronization"]
            TL["tail.py (poll server_info seq)"] --> GAP{"Gap > BIG_GAP (1000)?"}
            GAP -- "Yes" --> WARN["Warn + schedule_recovery_range"]
            GAP -- "No" --> SEQ["Fetch checkpoint+1..latest"]
        end
        SRC["WsSource (source.py: failover, backoff, network_id guard)"]
        POOL --> SRC
        SEQ --> SRC
        SRC <-->|"WS API v2: server_info, ledger, tx"| XRPLD
    end

    subgraph PROC["Layer D: Processing & Integrity"]
        FET["fetcher.py (prepare_ledger / persist_bundles)"]
        TR["transform.py (parse_ledger_result: validated, v1/v2 tx)"]
        FET --> TR
    end

    subgraph REL["Layer E: Concurrency & Reliability"]
        LEASE["Leases & Fencing Tokens (tail / backfill / recovery)"]
        TXN["MongoStore.run_fenced_write (snapshot / majority txn)"]
        RETRY["RetryPolicy (jittered backoff) & failed_transactions"]
        LEASE --> TXN
    end

    subgraph DB["Layer F: MongoDB Collections"]
        C_TX["transactions (unique: hash)"]
        C_META["internal_data (unique sparse: transaction_hash)"]
        C_LGR["block_number (unique: block_number — commit marker)"]
        C_FAIL["failed_transactions (unique: block_number)"]
        C_CTRL["last_processed_block_no (leases, checkpoint, chunks, recovery, reconcile)"]
    end

    subgraph OPS["Layer G: Operations, Verification & Services"]
        VERIFY["verify / reconcile / recover-gaps / retry-failed"]
        TOOLS["fetch / tx / status / doctor / health / config"]
        MON["monitor.py + alerts.py (webhook) + systemd units/timers"]
    end

    CLI --> BF
    CLI --> TL
    CLI --> VERIFY
    CLI --> TOOLS
    CLI --> MON
    SRC --> FET
    TR --> TXN
    TXN --> C_TX
    TXN --> C_META
    TXN --> C_LGR
    TXN --> C_CTRL
    FET --> RETRY
    RETRY --> C_FAIL
    VERIFY --> SRC
    VERIFY --> DB
    MON --> DB
    C_TX -.-> MONGO
    C_LGR -.-> MONGO
    C_CTRL -.-> MONGO
```

### 2. Bundle Persistence & Data Integrity Order (`MongoStore.save_ledger_bundle`)

To prevent partial writes from appearing as completed ledgers, `save_ledger_bundle` / `save_ledger_bundles` strictly enforces this sequence before advancing any checkpoint or chunk marker:

```mermaid
flowchart LR
    V["1. _validate_bundle (types, counts, hashes)"] --> T["2. bulk_write transactions (upsert by hash + block_number)"]
    T --> M["3. bulk_write internal_data (upsert by transaction_hash + block_number)"]
    M --> RB["4. _verify_bundle_readback (read back & verify counts/hashes)"]
    RB --> L["5. upsert block_number (COMMIT MARKER written LAST)"]
    L --> F["6. delete from failed_transactions & mark ledger_progress=ingested"]
```

### 3. Concurrency, Lease Fencing & Recovery Lifecycle

```mermaid
flowchart TB
    START["Start worker (tail / backfill / recover-gaps)"] --> LOCK["Acquire local InstanceLock (.lock file)"]
    LOCK --> CLAIM["Claim DB lease (live_tail_owner / backfill_owner / recovery_range)"]
    CLAIM -- "Active owner exists" --> EXIT5["Fail closed: EXIT_LOCKED (5)"]
    CLAIM -- "Token acquired" --> HB["Background lease heartbeat renewal"]
    HB --> WRITE{"run_fenced_write (MongoDB rs0 txn)"}
    WRITE -- "Token superseded / expired" --> ABORT["Raise StopRequested (abort write)"]
    WRITE -- "Committed" --> RECON["reconcile (--rolling / bounded) & verify (--deep --repair)"]
    RECON -- "Missing / mismatched ledger" --> REC["Schedule recovery_range -> recover-gaps"]
```

See [Architecture Reference](docs/00_OVERVIEW/ARCHITECTURE.md) and [Data Models](docs/01_SPECS/DATA_MODELS.md) for full details.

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

## Quick Start

### 1. Clone & Install Dependencies

```bash
git clone https://github.com/nhiteshbohra/ripplesync.git
cd ripplesync
python3.12 -m venv .venv
source .venv/bin/activate
# Reproducible Linux x86_64 CPython 3.12 (runtime + test, hash-locked)
pip install --require-hashes --only-binary=:all: -r requirements-linux-py312-x86_64.lock

# Or range-based: runtime only (requirements.txt) or runtime + tests (requirements-dev.txt)
# pip install -r requirements-dev.txt
```

### 2. Automated Linux Setup (Test or Server Mode)

Enable a single-node replica set on local MongoDB if not already configured (`/etc/mongod.conf` → `replication: { replSetName: "rs0" }` + `rs.initiate()`), then run:

```bash
# Small test setup (pruned xrpld + xrpl_test DB + systemd units + live trial)
MONGO_URI="mongodb://127.0.0.1:27017/?replicaSet=rs0" bash install.sh --mode test

# Full-history server setup (~64 GB RAM, ~39 TB NVMe XFS)
MONGO_URI="mongodb://127.0.0.1:27017/?replicaSet=rs0" bash install.sh --mode server
```

*(On newer Ubuntu releases outside the `20.04/22.04/24.04` matrix, pass `FORCE=1`.)*

### 3. Manual Configuration

Copy `.env.example` to `.env` (`chmod 600 .env`) and set `MONGO_URI`, `DB_NAME`, and `SERVERS`. See [Environment Variables](docs/04_OPERATIONS/ENVIRONMENT_VARS.md) for all options.

---

## CLI Usage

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

Graceful stop: write `current_process=0` or `<command>=0` in `process_status.txt`, or send `SIGTERM` / `Ctrl+C`.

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
- [Architecture](docs/00_OVERVIEW/ARCHITECTURE.md)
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
