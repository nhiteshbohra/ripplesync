# Test Strategy

## Test Layers

| Layer | Location | Environment | CI |
|---|---|---|---|
| **Unit & Regression** | `tests/test_*.py` (excl. `integration`) | In-memory / `mongomock` / `FakeXrpld` | Always (`XRPL_INGEST_NO_INTEGRATION=1`) |
| **Static, Link & Import Gates** | `tests/test_repo_links_and_qa_imports.py`, `compileall`, `bash -n`, `git diff --check` | Clean Python 3.12 env | Always |
| **MongoDB Replica-Set Integration** | `tests/test_integration.py`, `tests/test_crash_and_integrity.py`, `tests/test_operator_journeys.py` | Local `mongod` 8.0 (`rs0`) + `FakeXrpld`, throwaway `xrpl_ingest_test_*` DB | Always (`integration-mongo-rs` job) |
| **Live Mainnet & Systemd Verification** | `install.sh --mode test`, `xrpl-tail.service`, CLI (`doctor`, `verify --deep`, `tx`, `reconcile`) | Local `xrpld` 3.4.1 + MongoDB 8.0 `rs0` (`xrpl_test`) | Manual / operator-run |
| **Benchmarks & Soak** | `tools/benchmarks/benchmark_ingest.py`, `tools/qa/reliability_soak.py` | Throwaway DB | Manual / opt-in |

## Running Tests

```bash
# Unit & static checks only (no MongoDB required)
XRPL_INGEST_NO_INTEGRATION=1 python -m pytest -rs -q

# Full suite including MongoDB replica-set integration tests
python -m pytest -rs -q
```
