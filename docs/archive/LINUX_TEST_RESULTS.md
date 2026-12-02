# Linux Test Results

## Summary

**Native Linux qualification: NOT RUN.** Tests ran in Ubuntu 24.04.5 WSL2 (systemd 255) from this Windows host. WSL is useful development evidence but does not count as native Ubuntu or production certification. No fresh native Ubuntu/Debian VM was available.

No `.env` values were read and no MongoDB server or production database was accessed or modified. The current test run disabled integration tests and used in-memory/mock data only.

## Executed tests

| Test | Result | Environment / evidence |
|---|---|---|
| Full pytest suite, integration disabled | **PASS** — 952 passed, 12 skipped, 77.16s | Ubuntu 24.04.5 WSL2, CPython 3.12.3, using the checked-in Linux hash lock; `XRPL_INGEST_NO_INTEGRATION=1 python -m pytest -q`. No MongoDB was accessed. |
| Linux dependency-lock installation | **PASS (WSL only)** — 13 packages installed | Ubuntu 24.04.5 WSL2, CPython 3.12.3; `pip install --require-hashes --only-binary=:all: -r requirements-linux-py312-x86_64.lock`. Not a native host deployment or rollback test. |
| Installer shell self-check | **PASS (WSL development check)** | `bash tests/check_python.sh` exited 0, including shell syntax, mocked install, candidate venv, and rollback-path checks. Not a complete installer run. |
| Rendered systemd unit syntax | **PASS (WSL static check)** | All `deploy/systemd/xrpl*.service` and `*.timer` templates rendered with temporary paths and passed `systemd-analyze verify` on systemd 255. No services were installed or started. |
| HTTPS webhook behavior | **PASS (loopback only)** | The unit suite verified firing, deduplication, and resolved delivery against a local HTTP receiver. No external webhook endpoint was configured or contacted. |
| Whitespace validation | **PASS** | Final `git diff --check` returned exit 0 after the code and report edits. |

### Iteration record

The latest complete no-integration run includes the current reliability and deployment code. WSL evidence is not substituted for native Linux evidence; see the mandatory tests below.

## Mandatory native Linux tests

| Required test | Result | Reason |
|---|---|---|
| Fresh Ubuntu 24.04 installation | **NOT RUN** | WSL is not a fresh native Ubuntu host/VM. |
| Fresh Debian installation | **NOT RUN** | No native Debian host/VM available. |
| Repeated installer execution | **NOT RUN natively** | Only the mocked shell self-check ran. |
| Installer failure and rollback | **PARTIALLY TESTED** | Stub-based candidate/rollback paths pass; no actual native Linux installer swap/recovery was run. |
| Service-unit syntax | **PASS in WSL only** | Rendered templates pass `systemd-analyze verify`; no native service manager exercised them. |
| Service startup dependency/readiness | **NOT RUN natively** | No native systemd host. |
| Linux reboot recovery | **NOT RUN** | No native Linux host. |
| SIGTERM and SIGKILL interruption | **NOT RUN natively** | Prior WSL trials are development-only and predate current unit changes. |
| XRPL node disconnect/reconnect | **NOT RUN natively** | No native Linux node/source failure test. |
| MongoDB service restart | **NOT RUN natively** | The Windows integration suite is not a Linux service-restart test. |
| Firewall and authentication | **NOT RUN** | Installer does not configure these controls; no disposable Linux network testbed. |
| Missing historical ledger recovery | **NOT RUN in this Linux task** | Existing bounded reliability tests are not native Linux evidence. |
| Simultaneous live and historical ingestion | **NOT RUN natively** | Prior unit coverage is not a Linux service/system test. |
| MongoDB transaction fencing/takeover and multi-server contention | **NOT RUN** | No disposable replica-set/sharded MongoDB or multi-host Linux environment. |
| External alert delivery | **NOT RUN** | Local loopback receiver passed; no operator endpoint was supplied. |
| Bounded real-mainnet ingestion, interruption, recovery, and reconciliation | **NOT RUN** | No native Linux XRPL+Mongo test environment; no production database was used. |
| 24-hour endurance | **NOT RUN** | No native Linux runner. |
| 72-hour endurance | **NOT RUN** | No native Linux runner. |

## Evidence limitations

- The WSL pytest suite proves unit/regression behavior in the WSL Linux environment only; it does not exercise a live MongoDB or XRPL node.
- `systemd-analyze verify` is static syntax validation in WSL, not reboot, unit lifecycle, dependency-loss, or native systemd evidence.
- The shell self-check uses mocked package managers/interpreters for installer branches; it does not validate real package-manager semantics, filesystem permissions, or a real rollback.
- The Linux dependency lock was installed into a temporary WSL CPython 3.12.3 venv; native installation and active-environment rollback are unverified.
- No bounded real XRPL backfill/deep verification, interruption run, or sustained live-ingestion run was executed as part of this Linux hardening increment.
- The Linux-only units passed `systemd-analyze verify` in WSL but have not been exercised by a native systemd manager.
- Tail, recovery, and backfill fencing now uses MongoDB transactions and fails closed without a replica-set/sharded topology. Transaction conflict and failover behavior remains unverified against a real MongoDB deployment; backfill is one-host-at-a-time, not distributed across hosts.
- Alert dispatch passed against a loopback receiver only. External endpoint authentication/policy, successful delivery, and outage behavior remain unverified.

Production status remains **No-Go**. See [`PRODUCTION_READINESS.md`](../04_OPERATIONS/PRODUCTION_READINESS.md).
