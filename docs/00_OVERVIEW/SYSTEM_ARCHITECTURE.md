# System Architecture

## Overview
RippleSync (`xrpl_ingest`) is a Python 3.12 ingestion pipeline that streams and backfills validated XRP Ledger data from a local `xrpld` node into MongoDB.

```mermaid
flowchart LR
    XRPLD["Local xrpld Node (WS :6006)"] -->|"JSON-RPC API v2"| SRC["WsSource (source.py)"]
    SRC -->|"Async Fetch"| FET["Fetcher & Transform (fetcher.py / transform.py)"]
    FET -->|"Ordered Bundle Upsert"| STORE["MongoStore (store.py)"]
    STORE -->|"Replica-Set Transactions"| MONGO["MongoDB 8.0 (rs0 :27017)"]
    TAIL["tail.py (Live Follow)"] --> SRC
    BACKFILL["backfill.py (ProcessPoolExecutor)"] --> SRC
    RECOVER["recovery.py (Gap Recovery)"] --> SRC
    REPAIR["repair.py (Verify & Reconcile)"] --> SRC
```

## Key Components
- **`xrpl_ingest/source.py`**: Multiplexed async WebSocket client with failover, exponential backoff, `network_id` guard, and bounded 5s close timeout.
- **`xrpl_ingest/transform.py`**: Pure raw-ledger → MongoDB document transformation (supports v1 & v2 tx shapes).
- **`xrpl_ingest/store.py`**: Idempotent upserts (`save_ledger_bundle` writes ledger doc last as commit marker) and transaction-fenced lease mutations.
- **`xrpl_ingest/backfill.py`**: Chunked multiprocessing backfill (`ProcessPoolExecutor`) with 15s graceful-stop escalation and per-loop `WsSource` lifecycle.
- **`xrpl_ingest/tail.py`**: Live validated ledger follower with checkpointing and stale-owner lease fencing.
- **`xrpl_ingest/recovery.py` & `repair.py`**: Durable gap recovery (`recover-gaps`) and deep/rolling reconciliation (`verify`, `reconcile`).
- **`xrpl_ingest/support/`**: Runtime controls (`runcontrol.py` async-signal-safe stop flags & locks), `doctor.py`, `monitor.py`, `alerts.py`, `files.py`, `logsetup.py`.
