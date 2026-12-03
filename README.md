# RippleSync

**An independent XRP Ledger (XRPL) data synchronization system that downloads historical ledgers and continuously saves newly validated ledgers into MongoDB.**

[![CI](https://github.com/nhiteshbohra/ripplesync/actions/workflows/ci.yml/badge.svg)](https://github.com/nhiteshbohra/ripplesync/actions/workflows/ci.yml)
![Python 3.12](https://img.shields.io/badge/python-3.12-blue.svg)
![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)

> **Disclaimer:** RippleSync is an independent open-source project and is **not affiliated with, endorsed by, or sponsored by Ripple Labs**. It is a ledger data synchronization tool for MongoDB — not a wallet, exchange, or XRP price/trading tracker.

---

## Plain-English Overview (Start Here if You're New to Ripple / XRPL)

If you have never worked with the XRP Ledger before, here are the 4 things you need to know:

1. **What is a Ledger?** On the XRP Ledger, transactions are grouped into numbered **ledgers** (similar to "blocks" on other blockchains). A new ledger closes roughly every **3–5 seconds**.
2. **What is `xrpld`?** `xrpld` (also called `rippled`) is the official Ripple node software. It connects to the global XRPL peer-to-peer network, verifies transactions, and stores ledgers locally. RippleSync connects to **your own `xrpld` node** over a local WebSocket (`ws://127.0.0.1:6006`) so you never hit public API rate limits.
3. **Why MongoDB (`rs0` Replica Set)?** RippleSync saves every ledger header, transaction, and metadata into MongoDB. It requires MongoDB to run with **replica set (`rs0`) enabled** (even on a single server) so database transactions guarantee crash-safe, duplicate-free writes.
4. **`tail` vs. `backfill`:**
   - **`tail`** = **Live mode.** Listens for new ledgers as they close in real time and saves them immediately.
   - **`backfill`** = **History mode.** Downloads a specific range of older ledgers (e.g., `--start 108708000 --end 108710000`) in parallel.

### Quick Navigation
- [Why RippleSync?](#why-ripplesync)
- [Prerequisites & Hardware](#prerequisites--system-requirements)
- [Step-by-Step Manual Setup (Zero Prior Knowledge Needed)](#manual-installation--setup-step-by-step)
  - [Step 1: System Tools & Python 3.12](#step-1-install-system-prerequisites--python-312)
  - [Step 2: Install, Configure & Sync the Ripple (`xrpld`) Node](#step-2-download-configure--sync-the-ripple-xrpld-node)
  - [Step 3: Install & Configure MongoDB 8.0 (`rs0`)](#step-3-download-configure--verify-mongodb-80-rs0-replica-set)
  - [Step 4: Download RippleSync & Create `.env`](#step-4-clone-ripplesync-install-python-dependencies--configure-env)
  - [Step 5: Pre-Flight Check (`doctor`, `config`, `status`)](#step-5-pre-flight-verification-before-starting-sync)
  - [Step 6: Start Syncing, Verify Data & Run in Background](#step-6-start-synchronization--monitor)
- [CLI Usage & All Commands](#cli-usage)
- [How RippleSync Works End-to-End](#how-ripplesync-works-end-to-end)
- [Architecture](#architecture)
- [Complete Module-by-Module Guide](#complete-module-by-module-guide)
- [MongoDB Collections](#mongodb-collections)
- [Testing & Troubleshooting](#testing)

---

## Why RippleSync?

- **No public-node rate limits:** Connects directly to your own `xrpld` / Clio node(s) with `network_id` verification so testnet/devnet data can never mix with mainnet.
- **Lossless & crash-safe:** Saves transactions and metadata *before* saving the ledger commit marker (`block_number`). If the server loses power mid-ledger, nothing is falsely marked complete.
- **Instant live sync + fast history:** Uses WebSocket `subscribe` (`ledgerClosed`) push events for real-time `tail` and multi-process AIMD-paced `backfill` (`--fast-bulk` optional for huge initial loads).
- **Multi-node resilience:** Supports `SOURCE_ROUND_ROBIN=1`, multi-socket pooling (`SOURCE_CONNS_PER_SERVER`), per-server circuit-breaker cooldowns (`SOURCE_COOLDOWN_SECONDS`), and lag-aware health probing.
- **Self-healing:** `verify --deep --repair`, `reconcile`, and `recover-gaps` automatically detect and repair missing ledgers or metadata mismatches.

---

## Prerequisites & System Requirements

- **Operating System:** Linux `x86_64` (Ubuntu 20.04 / 22.04 / 24.04+ or Debian 11 / 12 with `systemd`)
- **Python:** `3.12`
- **MongoDB:** `7.0` or `8.0` with replica set (`rs0`) enabled
- **XRPL Node:** Local `xrpld` with WebSocket JSON-RPC enabled (`ws://127.0.0.1:6006`)

| Setup Tier | RAM | CPU | Disk Space | Best For |
|---|---|---|---|---|
| **Starter / Pruned** *(verified)* | 16 GB+ | 4+ cores | 50 GB+ SSD | Live sync (`tail`) + recent ~2 hours of ledgers. Syncs in ~10–30 minutes. |
| **Production (Multi-process)** | 24 GB+ | 8+ cores | NVMe SSD | Smooth `backfill` (`NUM_PROCESSES=4`) + live `tail` + MongoDB `rs0`. |
| **Full-History Archival** *(unverified)* | 64 GB+ | 8+ cores | ~39 TB NVMe (XFS) | Keeping every XRPL ledger since `32570`. Takes weeks/months to sync. |

---

## Manual Installation & Setup (Step-by-Step)

RippleSync uses a **manual setup** so you have full control over every service on your server. Follow Steps 1 to 6 in order.

---

### Step 1: Install System Prerequisites & Python 3.12

Update your package list and install `curl`, `git`, `gnupg`, and Python 3.12:

```bash
sudo apt-get update
sudo apt-get install -y curl gnupg ca-certificates git python3.12 python3.12-venv python3-pip
```

Verify Python 3.12 is installed:

```bash
python3.12 --version
```

---

### Step 2: Download, Configure & Sync the Ripple (`xrpld`) Node

#### 2.1 Install `xrpld` from the Official Ripple Repository

```bash
sudo mkdir -p /usr/share/keyrings
curl -fsSL https://repos.ripple.com/repos/api/gpg/key/public | sudo gpg --dearmor -o /usr/share/keyrings/ripple.gpg
echo "deb [signed-by=/usr/share/keyrings/ripple.gpg] https://repos.ripple.com/repos/rippled-deb jammy stable" | sudo tee /etc/apt/sources.list.d/ripple.list
sudo apt-get update
sudo apt-get install -y xrpld
```

#### 2.2 Configure `/etc/xrpld/xrpld.cfg`

Open `/etc/xrpld/xrpld.cfg` (for example with `sudo nano /etc/xrpld/xrpld.cfg`) and make sure these sections are present. They tell `xrpld` to listen locally on port `5005` (HTTP status checks) and port `6006` (WebSocket for RippleSync):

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

# Choose node_size based on your server RAM:
# small (8-16 GB), medium (24+ GB), huge (64+ GB)
[node_size]
medium

# --- Option A: Pruned Mode (Recommended for most users; keeps ~2 hours of recent ledgers) ---
[node_db]
type=NuDB
path=/var/lib/xrpld/db/nudb
online_delete=2000
advisory_delete=0

# --- Option B: Full-History Mode (~39 TB NVMe XFS, 64+ GB RAM) ---
# To keep ALL historical ledgers from 32570 onward, remove `online_delete` and `advisory_delete`.
```

Create the database folder, set permissions, and start `xrpld`:

```bash
sudo mkdir -p /var/lib/xrpld/db/nudb
sudo chown -R xrpld:xrpld /var/lib/xrpld
sudo systemctl enable --now xrpld
sudo systemctl status xrpld
```

#### 2.3 Check `xrpld` Sync Status (And Why You Must Wait)

Run this command to ask your local `xrpld` node how its sync is going:

```bash
curl -s -X POST http://127.0.0.1:5005 -d '{"method":"server_info"}' | python3 -m json.tool | grep -E "server_state|peers|complete_ledgers|seq"
```

**What the output means:**

| Field | What It Means | Ready Value |
|---|---|---|
| `server_state` | Where the node is in joining the network: `disconnected` → `connected` → `syncing` → `tracking` → **`full`** | Must be **`"full"`** |
| `peers` | How many other XRPL servers your node is connected to | Must be **`> 0`** (usually `10+`) |
| `complete_ledgers` | Which ledger numbers are saved on your disk and ready to read (e.g. `"108708279-108711835"`) | Must show a range (not `"empty"`) |
| `seq` | The newest validated ledger number on the network | Increases every ~3–5 seconds |

> **Why you must wait:** While `server_state` is `connected` or `syncing`, `xrpld` does not yet have validated ledgers ready. On a fresh pruned node, wait **10–30 minutes** until `server_state` shows **`"full"`** and `complete_ledgers` shows a range before moving on.

---

### Step 3: Download, Configure & Verify MongoDB 8.0 (`rs0` Replica Set)

#### 3.1 Install MongoDB 8.0

```bash
curl -fsSL https://www.mongodb.org/static/pgp/server-8.0.asc | sudo gpg --dearmor -o /usr/share/keyrings/mongodb-server-8.0.gpg
echo "deb [ arch=amd64,arm64 signed-by=/usr/share/keyrings/mongodb-server-8.0.gpg ] https://repo.mongodb.org/apt/ubuntu noble/mongodb-org/8.0 multiverse" | sudo tee /etc/apt/sources.list.d/mongodb-org-8.0.list
sudo apt-get update
sudo apt-get install -y mongodb-org
```

*(Note: If you are on Ubuntu 22.04 Jammy instead of 24.04 Noble, replace `noble` with `jammy` in the `echo` line above.)*

#### 3.2 Turn On Replica Set Mode (`rs0`) in `/etc/mongod.conf`

Even if you only have **one** MongoDB server, RippleSync needs replica set mode turned on so MongoDB supports multi-document transactions.

Open `/etc/mongod.conf` (`sudo nano /etc/mongod.conf`) and add these 2 lines at the bottom:

```yaml
replication:
  replSetName: "rs0"
```

Start MongoDB and initialize `rs0` (run `rs.initiate()` **only once**):

```bash
sudo systemctl enable --now mongod
sudo systemctl restart mongod
mongosh --eval 'rs.initiate()'
```

#### 3.3 Verify MongoDB `rs0` Is Ready

Run these three commands and confirm the exact outputs:

```bash
mongosh --quiet --eval 'rs.status().ok'                 # Must print: 1
mongosh --quiet --eval 'db.hello().setName'             # Must print: rs0
mongosh --quiet --eval 'db.hello().isWritablePrimary'   # Must print: true
```

---

### Step 4: Clone RippleSync, Install Python Dependencies & Configure `.env`

Download RippleSync, set up a Python virtual environment (`.venv`), and install its packages:

```bash
git clone https://github.com/nhiteshbohra/ripplesync.git
cd ripplesync

# Create and activate Python 3.12 virtual environment
python3.12 -m venv .venv
source .venv/bin/activate

# Install locked dependencies (Linux x86_64 Python 3.12):
pip install --require-hashes --only-binary=:all: -r requirements-linux-py312-x86_64.lock
# Or standard install:
# pip install -r requirements.txt
```

Create your private `.env` configuration file from the template:

```bash
cp .env.example .env
chmod 600 .env
```

Open `.env` (`nano .env`). For a single-server setup, these are the key lines to check:

```ini
MONGO_URI=mongodb://127.0.0.1:27017/?replicaSet=rs0
DB_NAME=xrpl_data_collection
SERVERS=ws://127.0.0.1:6006
EXPECTED_NETWORK_ID=0
NUM_PROCESSES=4
CONCURRENCY=16
```

*(See [.env.example](.env.example) or [Environment Variables](docs/04_OPERATIONS/ENVIRONMENT_VARS.md) for every optional setting explained in plain English. For production servers with MongoDB passwords, put the URI in a `chmod 600` file and set `MONGO_URI_FILE=/etc/xrpl-ingest/mongo_uri` instead of keeping passwords in `.env`.)*

---

### Step 5: Pre-Flight Verification (Before Starting Sync)

Always run these 3 read-only checks before starting synchronization:

```bash
# 1. Check Python, dependencies, .env permissions, MongoDB rs0, and xrpld state
python -m xrpl_ingest doctor

# 2. Show effective settings (secrets are automatically hidden)
python -m xrpl_ingest config

# 3. Compare what xrpld has (complete_ledgers) vs what is in MongoDB
python -m xrpl_ingest status
```

**What `doctor` must show before you start:**
- `mongo transactions`: `ok`
- `node state`: `ok` (`full`)
- `node network`: `ok` (`network_id 0`)
- Final result: **`0 failure(s)`** (exit code `0`).

---

### Step 6: Start Synchronization & Monitor

#### 6.1 Run Directly in Terminal (Good for First Test)

```bash
# 1. Start live synchronization (saves every new ledger as it closes)
python -m xrpl_ingest tail
```

If you also want to download older ledgers that your `xrpld` node has in `complete_ledgers`, open a second terminal (`source .venv/bin/activate`) and run:

```bash
# 2. Download a historical range (replace with numbers from `complete_ledgers` in `status`)
python -m xrpl_ingest backfill --start <START_LEDGER> --end <END_LEDGER>
```

#### 6.2 Check That Data Is Flowing & Verify Integrity

```bash
python -m xrpl_ingest health                  # Exit 0 = live tail is keeping up
python -m xrpl_ingest status                  # Shows highest stored ledger & progress
python -m xrpl_ingest verify --start <START> --end <END> --deep --repair
python -m xrpl_ingest reconcile --rolling --once
```

You can also check document counts directly in MongoDB:

```bash
mongosh xrpl_data_collection --quiet --eval 'print("ledgers:", db.block_number.countDocuments(), "txs:", db.transactions.countDocuments())'
```

#### 6.3 Optional: Run 24/7 in the Background with `systemd`

To keep RippleSync running automatically after reboots, install the `systemd` units from [deploy/systemd/](deploy/systemd/):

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

#### 6.4 High-Throughput & High-Availability Tuning (Optional)

- **Scale XRPL Request Throughput (`SERVERS` + Pooling + Circuit Breaker):**
  - List multiple `xrpld` or **Clio** WebSocket URLs in `SERVERS` (comma-separated) and set `SOURCE_ROUND_ROBIN=1`.
  - Set `SOURCE_CONNS_PER_SERVER=2` (or higher) to open multiple WebSocket sockets per node and avoid single-socket bottlenecks.
  - `SOURCE_COOLDOWN_SECONDS=15` automatically cools down any node returning `slowDown`/`tooBusy`, `RequestTimeout`, or `ConnectionLost`, and `tail` runs periodic lag-aware `probe_health()` checks (`max_lag=10`) so lagging or dead nodes are skipped immediately.
  - Live `tail` subscribes to XRPL `ledgerClosed` push events (`subscribe`) with automatic fallback to `POLLING_INTERVAL_SECONDS`, eliminating polling delay.
  - Historical `backfill` uses AIMD `AdaptiveConcurrency` to scale down automatically on throttling and ramp back up as nodes recover.
  - Lower `REQUEST_TIMEOUT=10` when multiple nodes are in `SERVERS` for faster failover.
- **Maximize MongoDB Write Speed & Minimize User Read Contention:**
  - Use `python -m xrpl_ingest backfill --fast-bulk` (or `BACKFILL_FAST_BULK=1`) for large initial historical backfills to skip per-ledger transaction splitting (always pair with `verify --deep` afterward; `tail` and default `backfill` remain strictly transactional).
  - Tune `MONGO_MAX_POOL_SIZE` (e.g., `64`) for high-concurrency multi-process workloads.
  - In production, use a **3-node `rs0` MongoDB replica set** on NVMe SSDs and point user-facing read queries to secondaries (`readPreference=secondaryPreferred`) while RippleSync writes to the primary.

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

- **Graceful stop:** Write `current_process=0` (all commands) or `<command>=0` (`tail`, `backfill`, `retry-failed`, `recover-gaps`, `reconcile`) in `PROCESS_STATUS_FILE` (`process_status.txt`), or press `Ctrl+C` / send `SIGTERM` (a second `Ctrl+C` aborts with exit `130`).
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
        BF["Historical Backfill (chunk planner + ProcessPoolExecutor + AIMD)"]
        TL["Live Tail (WS ledgerClosed push + poll fallback)"]
        SRC["WsSource (pooled WS, round-robin, circuit breaker, network_id guard)"]
        BF --> SRC
        TL --> SRC
        SRC <-->|"WS API v2: server_info, subscribe, ledger, tx"| XRPLD
    end

    subgraph PROC["Processing & Integrity"]
        FET["Fetcher (RetryPolicy, AdaptiveConcurrency, prepare_ledger, persist_bundles)"]
        TR["Transform (validated check, v1/v2 tx, metadata extraction)"]
        VAL["_validate_bundle & _verify_bundles_readback"]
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
        FET["xrpl_ingest/fetcher.py (RetryPolicy, AdaptiveConcurrency, prepare_ledger, persist_bundles)"]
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

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the complete 15-section technical architecture reference and [docs/01_SPECS/DATA_MODELS.md](docs/01_SPECS/DATA_MODELS.md) for collection schemas.

---

## How RippleSync Works End-to-End

Here is what happens to every ledger from the moment it closes on the XRP Ledger until it is safely stored in MongoDB:

1. **Fetch from `xrpld` (`source.py` + `fetcher.py`):**
   - RippleSync connects over WebSocket JSON-RPC v2 (`ws://127.0.0.1:6006`) and checks `network_id` (`0` = mainnet) so testnet/devnet data can never be mixed in.
   - In **`tail`** mode, it subscribes to `ledgerClosed` push events (with polling fallback) so new ledgers start syncing within milliseconds.
   - In **`backfill`** mode, multiple worker processes (`NUM_PROCESSES`) fetch ledger ranges concurrently, using **AIMD adaptive concurrency** (`AdaptiveConcurrency`), optional **round-robin** (`SOURCE_ROUND_ROBIN=1`), **multi-socket pooling** (`SOURCE_CONNS_PER_SERVER`), and **per-server circuit-breaker cooldowns** (`SOURCE_COOLDOWN_SECONDS`).
2. **Validate & Normalize (`transform.py`):**
   - Confirms the node returned `validated: true`, normalizes XRPL API v1/v2 fields (`tx_json` vs `tx`, `meta` vs `metaData`), converts XRPL timestamps, and splits each ledger into 3 parts: header (`block_number`), transactions (`transactions`), and metadata/memos (`internal_data`).
3. **Crash-Safe Atomic Write (`store.py`):**
   - Writes **`transactions` first**, then **`internal_data`**, verifies the written counts (`_verify_bundles_readback`), and writes **`block_number` LAST** as the commit marker inside a MongoDB `rs0` snapshot transaction.
   - Uses lease tokens (`live_tail_owner`, `backfill_owner`, `recovery_owner`) so two workers can never overwrite each other.
   - *(Optional `--fast-bulk` / `BACKFILL_FAST_BULK=1` skips per-ledger transaction splitting for maximum initial backfill speed; pair with `verify --deep` afterward.)*
4. **Self-Healing & Deep Verification (`tail.py`, `recovery.py`, `repair.py`):**
   - If a ledger fails after all retries, it is recorded in `failed_transactions` and scheduled in `recovery_range` so `tail` never stalls.
   - `recover-gaps`, `retry-failed`, `reconcile --rolling`, and `verify --deep --repair` automatically re-fetch missing ledgers and verify `parent_hash` links, transaction hashes, headers, and metadata against `xrpld`.

---

## Complete Module-by-Module Guide

### Core Package (`xrpl_ingest/`)

| File | What It Does |
|---|---|
| `__main__.py` | Entrypoint for `python -m xrpl_ingest`. |
| `cli.py` | Parses all 13 CLI commands, handles exit codes (`0`–`6`, `130`), and coordinates locks/signals. |
| `config.py` | Loads `.env` / environment variables into `Config`, redacts secrets, and builds `MongoClient` options. |
| `errors.py` | Typed error hierarchy (`TransientError`, `RpcError`, `NetworkMismatch`, `StopRequested`, etc.) + retryable error classification. |
| `source.py` | `WsSource` WebSocket JSON-RPC v2 client: multiplexing, `subscribe`/`ledgerClosed` push, round-robin pooling, circuit breaker, and lag-aware `probe_health()`. |
| `fetcher.py` | `RetryPolicy` (jittered exponential backoff), `AdaptiveConcurrency` (AIMD), `prepare_ledger()`, `persist_bundles()`, and `release_memory()`. |
| `transform.py` | Validates `validated: true` ledgers and normalizes headers, transactions, and metadata/memos. |
| `store.py` | `MongoStore`: index creation, lease fencing (`run_fenced_write`), `save_ledger_bundles` / `save_ledger_bundles_bulk`, checkpoints, chunks, and recovery queues. |
| `backfill.py` | Multi-process `ProcessPoolExecutor` historical backfill, chunk planner, batch writer, and `retry-failed`. |
| `tail.py` | Live `tail` loop with `ledgerClosed` push wakeups, periodic `probe_health()`, and automatic failed-ledger retry. |
| `repair.py` | `verify` and `reconcile`: checks gaps, tx counts, `parent_hash` links, and deep payload equality against `xrpld`. |
| `recovery.py` | `recover-gaps`: processes queued gap ranges with fenced ownership and verifies repaired ranges. |
| `ledger_ranges.py` | Parses `complete_ledgers` strings (e.g., `"32570-100000"`) and computes range differences/chunks. |

### Support & Operations (`xrpl_ingest/support/`)

| File | What It Does |
|---|---|
| `files.py` | Loads `.env` (`ENV_FILE` / `XRPL_INGEST_HOME`) and parses `backfill_range.txt`. |
| `logsetup.py` | Configures rotating file + stderr logging and multi-process `QueueListener`. |
| `runcontrol.py` | `InstanceLock` (prevents duplicate local runs), `StopFlag` (`process_status.txt`), and `SIGINT`/`SIGTERM` handlers. |
| `monitor.py` | `DiskGuard` (`MIN_FREE_GB`), `health` lag/age checks, and `monitor` service checks. |
| `doctor.py` | `doctor` pre-flight checks (Python, packages, `.env` permissions, MongoDB `rs0`, `xrpld` state/network) and `config` printer. |
| `alerts.py` | `WebhookAlertDispatcher` for sending `monitor` alerts to an HTTP/HTTPS webhook. |

### Deployment & Tools

| Path | What It Does |
|---|---|
| `deploy/systemd/` | `systemd` service/timer templates (`xrpl-tail`, `xrpl-backfill`, `xrpl-recover`, `xrpl-reconcile`, `xrpl-monitor`) and `monitor_services.sh`. |
| `tools/benchmarks/benchmark_ingest.py` | Synthetic ingestion benchmark writing to a throwaway test database. |
| `tools/qa/` | Standalone QA tools (`clio_driver.py`, `plumb.py`, `reliability_soak.py`). |

---

## MongoDB Collections

| Collection | Purpose | Key Fields & Indexes |
|---|---|---|
| `block_number` | Validated ledger headers (written **last** as commit marker) | `block_number` *(unique)*, `hash`, `parent_hash`, `close_time`, `total_coins`, `tx_count` |
| `transactions` | Normalized XRPL transactions | `hash` *(unique)*, `block_number` *(indexed)*, `TransactionType`, `Account`, `Destination`, `Fee` |
| `internal_data` | Transaction execution metadata & memos | `transaction_hash` *(unique sparse)*, `block_number` *(indexed)*, `meta`, `memos` |
| `failed_transactions` | Ledgers that failed all retries (retried later) | `block_number` *(unique)*, `reason`, `retry_count`, `updated_at` |
| `last_processed_block_no` | Internal state: worker leases, `tail` checkpoint, backfill chunks, recovery & reconcile queues | `_id`, `kind`, `ledger` / `start` / `end` |

**Quick `mongosh` query examples:**
```javascript
// Latest 5 synced ledgers
db.block_number.find({}, {block_number: 1, tx_count: 1, close_time: 1}).sort({block_number: -1}).limit(5)

// Look up a transaction by hash
db.transactions.findOne({hash: "<64_HEX_TX_HASH>"})
```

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

| Problem | Cause & Fix |
|---|---|
| `doctor` fails on `mongo transactions` | MongoDB is running in standalone mode. Follow **Step 3.2** to add `replSetName: "rs0"` and run `rs.initiate()`. |
| `doctor` warns `node state` is `connected` or `syncing` | `xrpld` is still syncing with peers. Wait 10–30 minutes until `server_state` becomes **`"full"`**. |
| `backfill` exits with code `3` | Your pruned `xrpld` node doesn't have the older ledgers you requested (`complete_ledgers`). Check `python -m xrpl_ingest status` and request a range inside `complete_ledgers`. |
| Command exits with code `5` | Another `tail` or `backfill` process is already running (or holds the lease). Check `ps aux | grep xrpl_ingest` or `systemctl status xrpl-tail`. |
| Unverified in production | 24h/72h multi-host MongoDB failover contention and full-history (~39 TB) archival endurance have not been certified in production. |

---

## Contributing & License

Contributions are welcome — see [CONTRIBUTING.md](CONTRIBUTING.md) and [SECURITY.md](SECURITY.md).
Licensed under the [MIT License](LICENSE).
