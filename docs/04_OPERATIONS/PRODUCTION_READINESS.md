# Production Readiness

## Decision: NO-GO

RippleSync is **not certified or approved for unattended native Linux production deployment**. The current reliability changes pass the full unit suite in Ubuntu 24.04 WSL2, and rendered systemd templates pass static verification there. Native Ubuntu service, MongoDB transaction, and data qualification has not run.

## Acceptance criteria

| Criterion | Current status |
|---|---|
| Continuous durable gap recovery | **Implemented in code/templates; WSL unit tests pass.** Dedicated `xrpl-recover.service` added. Native service operation and recovery against live source data are blocked/unverified. |
| Rolling and bounded reconciliation with coverage | **Implemented; WSL unit tests pass.** Rolling mode deep-checks the durable newly-ingested queue every minute; fixed-range mode persists checked/uncovered intervals. Native scheduler and real-data evidence are blocked. |
| Never report recovery success for unavailable/unchecked data | **Implemented and unit tested.** Completion requires the current lease, complete source coverage, deep node checks, and zero remaining issues. Native source/data behavior remains unverified. |
| Stale-worker write ownership | **Implemented in source with transaction fencing.** Lease mutation and guarded writes share a MongoDB transaction; unsupported standalone topology fails closed. Replica-set/sharded transaction contention and takeover have not been tested on a real MongoDB deployment. |
| Single-owner/multi-host ingestion | **Implemented in source; operational qualification blocked.** Tail and backfill use database-wide owner leases; backfill allows one owning host with local process workers. Recovery jobs have per-job leases. Multi-host transaction and failover behavior is untested; keep one owner until qualified. |
| Failed-unit/stalled-checkpoint monitoring and external alerts | **Implemented; WSL/unit tested.** A one-minute timer checks failed units, tail health, unresolved recovery, and verification state. HTTPS webhook firing/resolved transitions passed a loopback test only; external delivery and native systemd operation are unverified. |
| Reproducible Linux dependencies and rollback-safe Python environment | **Partially verified in WSL.** CPython 3.12 x86_64 hash lock installed successfully in Ubuntu 24.04 WSL; candidate/rollback branches pass the mocked installer self-check. Native deployment and actual rollback remain blocked. |
| Firewall restrictions and MongoDB least privilege | **Blocked.** Installer does not configure either control; no disposable Linux network/auth testbed was available. |
| Clean Ubuntu 24.04 install and reboot | **Blocked.** WSL is not native Ubuntu qualification; no native host/VM is available. |
| Bounded real-mainnet ingestion/interruption/reconciliation on native Linux | **Blocked.** No native Linux XRPL+Mongo test environment. Windows/WSL results are not substituted. No production database was used. |
| 24-hour and 72-hour Linux endurance with evidence | **Blocked.** Requires a dedicated native Linux runner. |

## Blocking items

1. Run clean Ubuntu 24.04 installation, reboot, unit lifecycle, and upgrade/rollback in an isolated disposable VM; then qualify the remaining supported Ubuntu/Debian versions.
2. Verify SIGTERM/SIGKILL, service failure/restart limits, MongoDB restart, XRPL reconnect, MongoDB transaction fencing, recovery lease takeover, and tail/backfill owner takeover on native Linux.
3. Configure and test MongoDB authentication/least privilege and firewall allowlists on a disposable network; do not use production credentials or data.
4. Run bounded real-mainnet ingestion, interruption, recovery, and deep reconciliation against a dedicated local test database on native Linux.
5. Exercise the configured external webhook against an operator-approved test receiver, including timeout/HTTP failure, and arrange independent monitoring of the monitor timer itself.
6. Complete 24-hour and 72-hour endurance runs with structured evidence and independent ledger/transaction/metadata reconciliation.

See [`LINUX_BUG_REGISTER.md`](../archive/LINUX_BUG_REGISTER.md), [`LINUX_TEST_RESULTS.md`](../archive/LINUX_TEST_RESULTS.md), and [`LINUX_IMPLEMENTATION_PLAN.md`](../02_DEVELOPMENT/LINUX_IMPLEMENTATION_PLAN.md).

## Production data safety

No production database was used or modified. Code tests used isolated in-memory/mock data; no real XRPL ingestion or live MongoDB instance was used for this increment. Do not use production data for installer, interruption, repair, rollback, or endurance tests. A future release review must record the isolated database name and prove destructive actions are scoped to that test database before execution.
