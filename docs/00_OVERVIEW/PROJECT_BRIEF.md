# Project Brief: XRPL Ingest (`xrpl_ingest`)

## Mission
Ingest the full XRP Ledger history and live ledgers from a local `xrpld` node into MongoDB with idempotent upserts, durable gap recovery, transaction-fenced write ownership, and operational health checks.

## Technology Stack
- **Language:** Python 3.12 (tested; `pymongo>=4.9,<4.11`, `python-dotenv>=1.2.2,<2`, `websockets>=13,<18`)
- **Database:** MongoDB 7.0 / 8.0 (replica-set or sharded topology required for transaction-fenced ingestion)
- **Source Node:** Local `xrpld` / `rippled` WebSocket JSON-RPC (API v2)
- **Testing:** `pytest`, `mongomock`, `FakeXrpld`
- **Deployment:** Linux `systemd` units (`deploy/systemd/`) and Windows scripts (`deploy/windows/`)

## Out-of-Scope
- Public XRPL nodes or testnet/altnet servers in `SERVERS`
- Standalone MongoDB for shared-worker production ingestion (fails closed)
- Docker or macOS `launchd`
