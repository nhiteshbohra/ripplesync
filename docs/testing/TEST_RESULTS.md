# Test Results

**Date:** 2026-12-02 · **Branch:** `test` · **Host:** Ubuntu 26.10 (`x86_64`, systemd 261) · **Python:** 3.12.16 · **MongoDB:** 8.0.38 (`rs0`) · **xrpld:** 3.4.1

## Summary of Executed Checks

| Check | Command | Result | Notes / Limitations |
|---|---|---|---|
| **Baseline & Full Pytest Suite (Linux)** | `.venv/bin/python -m pytest -rs -q` | **979 passed, 2 skipped** (`48.71s`) | The 2 Linux skips (`test_doctor.py:227`, `test_stopflag.py:198`) are Windows-only and executed on `windows-latest` below. |
| **Adversarial Integrity & Config Boundaries** | `.venv/bin/python -m pytest tests/test_adversarial_integrity.py -v` | **11 passed** (`7.00s`) | Corrupted `num_transactions`/`parent_hash`, checkpoint ahead of stored ledgers, `DiskGuard` exhaustion, and 8 invalid config boundaries. |
| **Windows-Specific Tests (`windows-latest` CI)** | `python -m pytest tests/test_doctor.py::test_env_permissions_not_checked_on_windows tests/test_stopflag.py::test_sigbreak_is_a_graceful_stop -rs -v` | **2 passed, 0 skipped** (`0.19s`) | GitHub Actions run `46830234644`, job `143285190532`, `win32` Python `3.12.10`. **Zero unexecuted tests across Linux + Windows.** |
| **QA Imports & Link Checker** | `.venv/bin/python -m pytest tests/test_repo_links_and_qa_imports.py -v` | **2 passed** (`0.06s`) | Verified `tools.qa.plumb` import & `0` broken local Markdown links. |
| **Operator Journeys (B–E)** | `.venv/bin/python -m pytest tests/test_operator_journeys.py -v` | **3 passed** (`20.38s`) | Real MongoDB `rs0` + `FakeXrpld` + subprocess CLI (`backfill`, `tail` overlap, redaction). |
| **Crash Recovery & Index Integrity** | `.venv/bin/python -m pytest tests/test_crash_and_integrity.py -v` | **6 passed** (`8.59s`) | `SIGKILL` mid-backfill, lease expiry/takeover, partial write without commit marker, concurrent `tail` lock, unique indexes, empty/150-tx/malformed ledgers. |
| **Live Mainnet & Systemd** | `install.sh --mode test`, `doctor`, `verify --deep --repair`, `tx`, `reconcile`, `xrpl-tail.service` | **PASS** | `76` ledgers, `22,917` txs in `xrpl_test`; repaired `108708293`; `xrpl-tail.service` `active`→`healthy`→`inactive`. |
| **Benchmarks (Small / Medium / Large)** | `python tools/benchmarks/benchmark_ingest.py` (`50x5`, `300x20`, `1000x30`) | **PASS** | Small: `505.9 ledgers/s` (`~2,869 tx/s`); Medium: `290.7 ledgers/s` (`~6,774 tx/s`); Large: `186.1 ledgers/s` (`~5,642 tx/s`). All runs verified. |
| **MongoDB Kill & Restart Chaos** | Disposable `mongod` (`rs0`, port `27018`) `SIGKILL` mid-`backfill` + restart | **PASS** | `MID_CRASH_EXIT: 1` → restarted `mongod` → `RECOVERY_EXIT: 0` (`ledgers=50/50, txs=100/100`, `0` duplicates). |
| **Clean-Venv (`requirements-dev.txt`)** | `uv pip install -r requirements-dev.txt` | **PASS** | Installed 12 packages cleanly and verified imports. |
