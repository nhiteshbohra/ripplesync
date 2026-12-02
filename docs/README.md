# RippleSync Documentation (`docs/`)

Documentation index for **RippleSync** (`xrpl_ingest`).

## Architecture & Specifications
- [ARCHITECTURE.md](./ARCHITECTURE.md) — Complete system & source-code architecture, diagrams, and file reference table
- [DATA_MODELS.md](./01_SPECS/DATA_MODELS.md) — MongoDB collections, indexes, and ER diagram
- [INVESTIGATION_LAST_PROCESSED_BLOCK_NO.md](./03_DECISIONS/INVESTIGATION_LAST_PROCESSED_BLOCK_NO.md) — Architectural decision to keep `last_processed_block_no` separate from `block_number`

## `02_DEVELOPMENT/`
- [LINUX_IMPLEMENTATION_PLAN.md](./02_DEVELOPMENT/LINUX_IMPLEMENTATION_PLAN.md) — Linux hardening and reliability plan

## `04_OPERATIONS/`
- [ENVIRONMENT_VARS.md](./04_OPERATIONS/ENVIRONMENT_VARS.md) — Environment variable reference
- [LINUX_DEPLOYMENT_GUIDE.md](./04_OPERATIONS/LINUX_DEPLOYMENT_GUIDE.md) — Native Linux deployment guide
- [LINUX_ROLLBACK_GUIDE.md](./04_OPERATIONS/LINUX_ROLLBACK_GUIDE.md) — Rollback procedures
- [PRODUCTION_READINESS.md](./04_OPERATIONS/PRODUCTION_READINESS.md) — Production readiness assessment

## `05_CHANGES/`
- [CHANGELOG.md](./05_CHANGES/CHANGELOG.md) — Unreleased and recent change log

## `06_AUDIT_TRAIL/`
- [TASK_LOG.md](./06_AUDIT_TRAIL/TASK_LOG.md) — Session-by-session verification and task log

## `testing/`
- [USER_ACCEPTANCE_TEST_PLAN.md](./testing/USER_ACCEPTANCE_TEST_PLAN.md) — Repeatable operator/user acceptance scenarios
- [TEST_STRATEGY.md](./testing/TEST_STRATEGY.md) — Test layers, environments, and execution commands
- [FEATURE_TEST_MATRIX.md](./testing/FEATURE_TEST_MATRIX.md) — Every CLI command and config option mapped to tests
- [FAILURE_RECOVERY_MATRIX.md](./testing/FAILURE_RECOVERY_MATRIX.md) — Failure-injection boundaries and verified recovery behavior
- [BUG_REPORT.md](./testing/BUG_REPORT.md) — Discovered bugs, root causes, fixes, and verification status
- [TEST_RESULTS.md](./testing/TEST_RESULTS.md) — Actual test runs, environment, counts, and limitations
- [KNOWN_LIMITATIONS.md](./testing/KNOWN_LIMITATIONS.md) — Unresolved or unverified items

## `archive/` (Historical Audit & Test Evidence)
- [FINAL_QA_REPORT.md](./archive/FINAL_QA_REPORT.md) — Historical QA report
- [LINUX_BUG_REGISTER.md](./archive/LINUX_BUG_REGISTER.md) — Historical Linux bug register
- [LINUX_PRODUCTION_AUDIT.md](./archive/LINUX_PRODUCTION_AUDIT.md) — Historical Linux production audit
- [LINUX_TEST_RESULTS.md](./archive/LINUX_TEST_RESULTS.md) — Historical WSL Linux test results
