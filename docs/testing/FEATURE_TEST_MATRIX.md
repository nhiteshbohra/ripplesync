# Feature-to-Test Matrix

## 1. CLI Commands (`python -m xrpl_ingest`)

| Command | Purpose | Primary Tests | Live Verified |
|---|---|---|---|
| `backfill` | Parallel/resumable historical ledger ingestion | `test_backfill.py`, `test_integration.py`, `test_crash_and_integrity.py`, `test_operator_journeys.py` | Yes (`xrpld` 3.4.1 + `rs0`) |
| `tail` | Continuous live validated ledger synchronization | `test_tail.py`, `test_crash_and_integrity.py`, `test_operator_journeys.py` | Yes (`xrpl-tail.service`) |
| `retry-failed` | Re-fetch ledgers recorded in `failed_transactions` | `test_backfill.py`, `test_cli.py` | Yes (disposable `rs0`) |
| `recover-gaps` | Ingest and verify persisted historical recovery jobs | `test_recovery.py`, `test_cli.py` | Yes (`recover-gaps --once`) |
| `reconcile` | Bounded or rolling deep verification vs source | `test_repair.py`, `test_cli.py` | Yes (`--once`, `--rolling --once`) |
| `verify` | Find/repair gaps, tx-count, hash & metadata mismatches | `test_repair.py`, `test_crash_and_integrity.py` | Yes (`--deep --repair`) |
| `fetch` | Fetch and store a single ledger | `test_cli_data.py`, `test_fetcher.py` | Yes (`fetch --ledger 108708294`) |
| `tx` | Spot-check one stored transaction against node | `test_cli_data.py` | Yes (`same`, `exit 0`) |
| `status` | Show node `complete_ledgers`, DB counts & progress | `test_cli.py`, `test_cli_data.py` | Yes (`76` ledgers, `22,917` txs) |
| `doctor` | Validate Python, deps, config, MongoDB `rs0` & node | `test_doctor.py`, `test_environment_fixes.py` | Yes (`0` failures, `exit 0`) |
| `health` | Check `tail` checkpoint lag & freshness | `test_doctor.py`, `test_environment_fixes.py` | Yes (`healthy`, `exit 0`) |
| `monitor` | Check systemd units, health & dispatch webhook alerts | `test_alerts.py`, `test_linux_deploy.py` | Yes (loopback HTTP hook) |
| `config` | Print redacted effective configuration & sources | `test_config.py`, `test_operator_journeys.py` | Yes (`exit 0`) |

## 2. Configuration Settings (`xrpl_ingest/config.py`)

| Setting | Type | Default | Secret | Tested By |
|---|---|---|---|---|
| `MONGO_URI` / `MONGO_URI_FILE` | `str` | (required) | **Yes** (redacted) | `test_config.py`, `test_environment_fixes.py`, `test_operator_journeys.py` |
| `DB_NAME` | `str` | `xrpl_data_collection` | No | `test_config.py`, `test_integration.py` |
| `LEDGER_COLLECTION`, `TX_COLLECTION`, `META_MEMOS_COLLECTION`, `FAILED_TX_COLLECTION`, `METADATA_COLLECTION` | `str` | `block_number`, `transactions`, `internal_data`, `failed_transactions`, `last_processed_block_no` | No | `test_config.py`, `test_store.py` |
| `SERVERS` | `tuple[str, ...]` | `ws://127.0.0.1:6006` | May contain creds (redacted) | `test_config.py`, `test_source.py` |
| `EXPECTED_NETWORK_ID` | `int` | `0` | No | `test_source.py`, `test_doctor.py` |
| `NUM_PROCESSES`, `CONCURRENCY`, `CHUNK_SIZE` | `int` | `4`, `16`, `1000` | No | `test_config.py`, `test_backfill.py` |
| `MAX_MESSAGE_MB`, `MAX_RETRIES`, `REQUEST_TIMEOUT`, `RECONNECT_DELAY_BASE`, `BACKOFF_MAX`, `POLLING_INTERVAL_SECONDS` | `int`/`float` | `64`, `5`, `30`, `1.0`, `30.0`, `2.0` | No | `test_config.py`, `test_source.py`, `test_fetcher.py` |
| `MONGO_SERVER_SELECTION_TIMEOUT_MS`, `MONGO_SOCKET_TIMEOUT_MS`, `MIN_FREE_GB` | `int`/`float` | `10000`, `120000`, `0.0` | No | `test_config.py`, `test_diskspace.py` |
| `PROCESS_STATUS_FILE`, `BACKFILL_RANGE_FILE`, `LOG_FILE`, `LOG_LEVEL`, `LOG_MAX_MB`, `LOG_BACKUPS` | `str`/`int` | `process_status.txt`, `backfill_range.txt`, `""`, `INFO`, `100`, `10` | No | `test_stopflag.py`, `test_rangefile.py`, `test_logsetup.py` |
| `ALERT_WEBHOOK_URL` | `str` | `""` | May contain token (redacted) | `test_alerts.py`, `test_config.py` |
