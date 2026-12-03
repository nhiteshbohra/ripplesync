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
        SYS["systemd (manual install): xrpl-tail, xrpl-backfill, xrpl-recover, xrpl-reconcile.timer, xrpl-monitor.timer"]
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

    subgraph DEPLOY["Services & QA Tools"]
        SYS["deploy/systemd/*.service, *.timer & monitor_services.sh"]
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

    SYS -.-> MAIN
    QA -.-> CLI
    BM -.-> BF
```

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the complete 15-section technical architecture reference and file responsibility table, and [docs/01_SPECS/DATA_MODELS.md](docs/01_SPECS/DATA_MODELS.md) for collection schemas.

---

## Prerequisites & System Requirements

- **OS:** Linux (`x86_64` Ubuntu 20.04/22.04/24.04+ or Debian 11/12 with `systemd`)
- **Python:** CPython `3.12` (tested on Ubuntu/Debian `x86_64`)
- **MongoDB:** `7.0` or `8.0` configured as a **replica set** (`rs0`) or sharded cluster (standalone MongoDB is rejected for fenced ingestion)
- **XRPL Node:** Local `xrpld` / `rippled` with WebSocket JSON-RPC enabled (default `ws://127.0.0.1:6006`)

| Tier | RAM | CPU | Storage | Notes |
|---|---|---|---|---|
| **Test / Development** *(verified)* | 16 GB+ | 4+ cores | 50 GB+ SSD | Pruned `xrpld` (~2h recent history) + `xrpl_test` DB (~23 MB for 33 ledgers). |
| **Recommended (Multi-process)** | 24 GB+ | 8+ cores | NVMe SSD | Smooth concurrent `backfill` (`NUM_PROCESSES=4`) + MongoDB `rs0`. |
| **Full-History Archival** *(unverified)* | 64 GB+ | 8+ cores | ~39 TB NVMe (XFS) | XRPLF `xrpld` full-history sizing guideline; not endurance-tested in this repo. |

---

## Manual Installation & Setup (Step-by-Step)

RippleSync uses a **manual setup only** (no automated installer scripts). Follow every step in order from a fresh Linux (`x86_64` Ubuntu/Debian) server.

---

### Step 1: Install System Prerequisites & Python 3.12

```bash
sudo apt-get update
sudo apt-get install -y curl gnupg ca-certificates git python3.12 python3.12-venv python3-pip
```

---

### Step 2: Download, Configure & Sync the Ripple (`xrpld`) Node

RippleSync reads validated ledgers directly from your own `xrpld` (`rippled`) node over local WebSocket (`ws://127.0.0.1:6006`).

#### 2.1 Add the XRPLF Repository & Install `xrpld`

```bash
sudo mkdir -p /usr/share/keyrings
curl -fsSL https://repos.ripple.com/repos/api/gpg/key/public | sudo gpg --dearmor -o /usr/share/keyrings/ripple.gpg
echo "deb [signed-by=/usr/share/keyrings/ripple.gpg] https://repos.ripple.com/repos/rippled-deb jammy stable" | sudo tee /etc/apt/sources.list.d/ripple.list
sudo apt-get update
sudo apt-get install -y xrpld
```

#### 2.2 Configure `/etc/xrpld/xrpld.cfg`

Edit `/etc/xrpld/xrpld.cfg` so `xrpld` exposes local admin WebSocket on `127.0.0.1:6006` and uses your chosen history mode:

```ini
[server]
port_rpc_admin_local
port_ws_admin_local

[port_rpc_admin_local]
port = 5005
ip = 127.0.0.1
admin = 127.0.0.1
protocol = http

[port_ws_admin_local]
port = 6006
ip = 127.0.0.1
admin = 127.0.0.1
protocol = ws

# Choose node_size based on RAM: small (8-16 GB), medium (24+ GB), huge (64+ GB)
[node_size]
medium

# Pruned mode (keeps ~2 hours of recent ledgers — ~256 ledgers):
[node_db]
type=NuDB
path=/var/lib/xrpld/db/nudb
online_delete=2000
advisory_delete=0

# --- OR Full-History Archival mode (~39 TB NVMe XFS, 64+ GB RAM) ---
# Omit online_delete so xrpld retains all historical ledgers from 32570 onward.
```

Ensure the NuDB directory is owned by `xrpld` and start the node:

```bash
sudo mkdir -p /var/lib/xrpld/db/nudb
sudo chown -R xrpld:xrpld /var/lib/xrpld
sudo systemctl enable --now xrpld
sudo systemctl status xrpld
```

#### 2.3 Check `xrpld` Sync Status (And Why You Must Wait)

Run `server_info` on the local RPC port (`5005`) to check your node's state:

```bash
curl -s -X POST http://127.0.0.1:5005 -d '{"method":"server_info"}' | python3 -m json.tool | grep -E "server_state|peers|complete_ledgers|seq"
```

**Why you must wait before starting RippleSync:**
- On startup, `xrpld` progresses through: `disconnected` → `connected` → `syncing` → `tracking` → **`full`**.
- Do **not** start `tail` or `backfill` until:
  1. `server_state` is **`"full"`** (the node is consensus-synced with the network).
  2. `peers` is **`> 0`** (typically `10+` peers).
  3. `complete_ledgers` shows a valid range (e.g., `"108708279-108711835"`), meaning `xrpld` has persisted those ledgers to NuDB and can serve them over WebSocket.
- Pruned nodes typically take **10–30 minutes** on first sync; full-history nodes take weeks/months.

---

### Step 3: Download, Configure & Verify MongoDB 8.0 (`rs0` Replica Set)

RippleSync uses MongoDB multi-document transactions for lease fencing (`tail`, `backfill`, `recover-gaps`). **Standalone MongoDB is rejected** — MongoDB must run as a replica set (`rs0`).

#### 3.1 Install MongoDB 8.0

```bash
curl -fsSL https://www.mongodb.org/static/pgp/server-8.0.asc | sudo gpg --dearmor -o /usr/share/keyrings/mongodb-server-8.0.gpg
echo "deb [ arch=amd64,arm64 signed-by=/usr/share/keyrings/mongodb-server-8.0.gpg ] https://repo.mongodb.org/apt/ubuntu noble/mongodb-org/8.0 multiverse" | sudo tee /etc/apt/sources.list.d/mongodb-org-8.0.list
sudo apt-get update
sudo apt-get install -y mongodb-org
```

#### 3.2 Enable Single-Node Replica Set (`rs0`) in `/etc/mongod.conf`

Edit `/etc/mongod.conf` and add the `replication` block:

```yaml
replication:
  replSetName: "rs0"
```

Restart MongoDB and initiate the replica set:

```bash
sudo systemctl enable --now mongod
sudo systemctl restart mongod
mongosh --eval 'rs.initiate()'
```

#### 3.3 Check MongoDB Replica Set Status

```bash
mongosh --quiet --eval 'rs.status().ok'       # Must print: 1
mongosh --quiet --eval 'db.hello().setName'   # Must print: rs0
mongosh --quiet --eval 'db.hello().isWritablePrimary'  # Must print: true
```

---

### Step 4: Clone RippleSync, Install Python Dependencies & Configure `.env`

```bash
git clone https://github.com/nhiteshbohra/ripplesync.git
cd ripplesync

# Create and activate Python 3.12 virtual environment
python3.12 -m venv .venv
source .venv/bin/activate

# Install hash-locked dependencies (Linux x86_64 CPython 3.12):
pip install --require-hashes --only-binary=:all: -r requirements-linux-py312-x86_64.lock
# Or range-based (any platform):
# pip install -r requirements.txt

# Create private .env file
cp .env.example .env
chmod 600 .env
```

Edit `.env` with your values (see [Environment Variables](docs/04_OPERATIONS/ENVIRONMENT_VARS.md) for all options):

```ini
MONGO_URI=mongodb://127.0.0.1:27017/?replicaSet=rs0
DB_NAME=xrpl_data_collection
SERVERS=ws://127.0.0.1:6006
EXPECTED_NETWORK_ID=0
NUM_PROCESSES=4
CONCURRENCY=16
# Optional high-throughput & multi-node resilience settings:
# SOURCE_ROUND_ROBIN=1
# SOURCE_COOLDOWN_SECONDS=15
# SOURCE_CONNS_PER_SERVER=2
# REQUEST_TIMEOUT=10
# MONGO_MAX_POOL_SIZE=64
# BACKFILL_FAST_BULK=0
```

*(For production servers with MongoDB authentication, store the URI in a `chmod 600` file and set `MONGO_URI_FILE=/etc/xrpl-ingest/mongo_uri` instead of putting credentials in `.env`.)*

---

### Step 5: Pre-Flight Verification (Before Starting Sync)

Always run these three checks before starting ingestion:

```bash
# 1. Full environment check (Python, deps, .env perms, MongoDB rs0, xrpld state & network_id)
python -m xrpl_ingest doctor

# 2. Print effective configuration (secrets redacted) and where each value came from
python -m xrpl_ingest config

# 3. Check node complete_ledgers vs current DB state
python -m xrpl_ingest status
```

**What `doctor` must show before you start the code:**
- `mongo transactions`: `ok` (`replica-set/sharded topology supports fenced worker transactions`)
- `node state`: `ok` (`full`)
- `node network`: `ok` (`network_id 0`)
- `doctor` exits with **`0`** (`0 failure(s)`). If `doctor` exits non-zero, resolve the reported blocker before running `tail` or `backfill`.

---

### Step 6: Start Synchronization & Monitor

#### 6.1 Run Directly in Terminal

```bash
# Start live synchronization (follows newly validated ledgers; auto-retries at >= 100 failed)
python -m xrpl_ingest tail

# In another terminal, run historical backfill over a range within node complete_ledgers
python -m xrpl_ingest backfill --start <START_LEDGER> --end <END_LEDGER>
```

#### 6.2 Check Sync Health & Data Integrity

```bash
python -m xrpl_ingest health                  # Exit 0 = healthy, 1 = lagging/stale, 4 = unreachable
python -m xrpl_ingest status                  # Compare node complete_ledgers vs stored ledgers
python -m xrpl_ingest verify --start <START> --end <END> --deep --repair
python -m xrpl_ingest reconcile --rolling --once
```

#### 6.3 Optional: Install `systemd` Services Manually (Production Background Mode)

To run RippleSync as supervised `systemd` services, render the templates in [deploy/systemd/](deploy/systemd/) with your username and repo path:

```bash
REPO_DIR="$(pwd)"
RUN_USER="$(whoami)"
for unit in xrpl-tail.service xrpl-backfill.service xrpl-recover.service xrpl-reconcile.service xrpl-reconcile.timer xrpl-monitor.service xrpl-monitor.timer; do
  sed -e "s|@REPO_DIR@|$REPO_DIR|g" -e "s|@USER@|$RUN_USER|g" "deploy/systemd/$unit" | sudo tee "/etc/systemd/system/$unit" >/dev/null
done
sudo systemctl daemon-reload
sudo systemctl enable --now xrpl-tail xrpl-recover xrpl-reconcile.timer xrpl-monitor.timer
sudo systemctl status xrpl-tail
journalctl -u xrpl-tail -f
```

#### 6.4 High-Throughput & High-Availability Tuning

- **Scale XRPL Request Throughput (`SERVERS` + Pooling + Circuit Breaker):**
  - Configure comma-separated XRPL/Clio WebSocket endpoints in `SERVERS` and enable `SOURCE_ROUND_ROBIN=1`.
  - Set `SOURCE_CONNS_PER_SERVER=2` (or higher) to open multiple WebSocket sockets per node and eliminate single-socket head-of-line blocking.
  - `SOURCE_COOLDOWN_SECONDS=15` automatically cools down any node returning `slowDown`/`tooBusy`, `RequestTimeout`, or `ConnectionLost`, and `tail` runs periodic lag-aware `probe_health()` checks (`max_lag=10`) so lagging or dead nodes are skipped immediately.
  - Live `tail` subscribes to XRPL `ledger` close push events (`subscribe` -> `ledgerClosed`) with automatic fallback to `POLLING_INTERVAL_SECONDS`, eliminating polling lag.
  - Historical `backfill` uses AIMD `AdaptiveConcurrency` to scale down automatically on throttling and ramp back up as nodes recover.
  - Lower `REQUEST_TIMEOUT=10` when multiple nodes are configured in `SERVERS` so failover occurs quickly without 30-second stalls.
- **Maximize MongoDB Write Speed & Minimize User Read Contention:**
  - Use `python -m xrpl_ingest backfill --fast-bulk` (or `BACKFILL_FAST_BULK=1`) for large historical backfills to bypass per-ledger transaction splitting while keeping `rs0` snapshot transactions enabled for `tail` and default `backfill`.
  - Tune `MONGO_MAX_POOL_SIZE` (e.g., `64`) for high-concurrency multi-process workloads.
  - In production, upgrade MongoDB from a single-node `rs0` to a **3-node `rs0` replica set** on NVMe SSDs and direct user-facing read queries to secondaries (`readPreference=secondaryPreferred`) while `xrpl-tail` and `backfill` write to the primary.

---

## CLI Usage

### Quick Examples

```bash
python -m xrpl_ingest doctor                  # Check Python, deps, MongoDB rs0, and xrpld
python -m xrpl_ingest status                  # Show node complete_ledgers & DB progress
python -m xrpl_ingest health                  # Check live tail lag (0=healthy, 1=stale, 4=unreachable)

python -m xrpl_ingest backfill --start 32570 --end 100000
python -m xrpl_ingest backfill --start 32570 --end 100000 --fast-bulk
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
| `backfill` | Fetch historical ledgers (resumable, multi-process) | `--start START` (default: range file, else `32570`), `--end END` (default: range file, else node's latest validated), `--range-file PATH` (default: `BACKFILL_RANGE_FILE`), `--no-range-file`, `--fast-bulk` (bypass per-ledger transactions for max bulk write speed) |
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
├── deploy/systemd/       # Systemd service & timer templates + monitor_services.sh
├── tests/                # Unit, integration, and crash-recovery tests
├── tools/                # Standalone QA drivers (tools/qa/) & benchmarks (tools/benchmarks/)
├── docs/                 # Architecture, data models, operations, changelog, audit trail, archive
├── requirements.txt      # Runtime & test dependencies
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
- **Unverified in production:** 24h/72h multi-host MongoDB failover contention and full-history (~39 TB) archival endurance have not been certified in production.

---

## Contributing & License

Contributions are welcome — see [CONTRIBUTING.md](CONTRIBUTING.md) and [SECURITY.md](SECURITY.md).
Licensed under the [MIT License](LICENSE).
