## Summary
<!-- Describe what this PR changes and why. -->

## Verification
- [ ] `XRPL_INGEST_NO_INTEGRATION=1 python -m pytest -rs -q` passes
- [ ] Integration tests (`python -m pytest -m integration -v`) pass (if touching `store.py`, `backfill.py`, `tail.py`, `recovery.py`, or `repair.py`)
- [ ] `bash -n deploy/systemd/monitor_services.sh` and `git diff --check` pass
- [ ] No secrets or `.env` values included
