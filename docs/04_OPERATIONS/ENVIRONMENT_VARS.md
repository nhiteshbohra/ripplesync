# Environment Variables

All configuration is loaded via `xrpl_ingest/config.py` from `.env` (or `ENV_FILE`) and environment overrides. Secrets are never logged or committed.

| Variable | Default | Description |
|---|---|---|
| `XRPL_INGEST_HOME` | `.env` dir or CWD | Base directory for lock, status, and range files. |
| `ENV_FILE` | `.env` in CWD/home | Explicit path to `.env` file. |
| `MONGO_URI` | (required) | MongoDB connection URI (replica-set required for fenced ingestion). |
| `MONGO_URI_FILE` | `""` | File containing `MONGO_URI` (0600 recommended). |
| `DB_NAME` | `xrpl_data_collection` | Target MongoDB database (`xrpl_test` in test mode). |
| `SERVERS` | `ws://127.0.0.1:6006` | Comma-separated `xrpld` WebSocket endpoints. |
| `SOURCE_ROUND_ROBIN` | `0` | Set to `1` to round-robin requests across all healthy `SERVERS` instead of primary+failover. |
| `SOURCE_COOLDOWN_SECONDS` | `15.0` | Per-server circuit-breaker cooldown duration (seconds) after rate-limit/timeout/drop errors. |
| `SOURCE_CONNS_PER_SERVER` | `1` | Number of pooled WebSocket connections opened per server when `SOURCE_ROUND_ROBIN=1`. |
| `MONGO_MAX_POOL_SIZE` | `0` | Optional `maxPoolSize` passed to `MongoClient` (`0` uses PyMongo default). |
| `BACKFILL_FAST_BULK` | `0` | Set to `1` for non-transactional bulk writes during initial `backfill` (pair with `verify --deep`). |
| `EXPECTED_NETWORK_ID` | `0` | Expected XRPL network ID (`0` = mainnet). |
| `NUM_PROCESSES` | `4` | Worker processes for `backfill`. |
| `CONCURRENCY` | `16` | Concurrent ledger fetches per worker. |
| `CHUNK_SIZE` | `1000` | Ledgers per backfill chunk. |
| `MIN_FREE_GB` | `0.0` | Minimum free disk/MongoDB GB before stopping (`0` = off). |
| `ALERT_WEBHOOK_URL` | `""` | Optional HTTPS/HTTP webhook URL for `monitor` alerts. |
