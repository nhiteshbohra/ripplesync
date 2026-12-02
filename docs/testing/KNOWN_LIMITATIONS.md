# Known Limitations

1. **24-hour and 72-hour endurance soak (`tools/qa/reliability_soak.py`):** Not executed; long-term memory/disk growth and sustained multi-day stability remain unverified.
2. **Multi-host MongoDB failover contention:** Single-node replica set (`rs0`) was tested; multi-member replica-set elections under concurrent multi-host ingestion have not been tested.
3. **Fresh `xrpld` 3.4.1-2 package `[node_db]` stanza:** `install.sh` requires running `edit_cfg.py --overwrite-existing` once on a fresh `xrpld` deb install before continuing.
4. **Ubuntu 26.10 matrix check:** `install.sh` requires `FORCE=1` on Ubuntu 26.10 (reviewed matrix is Ubuntu 20.04/22.04/24.04 and Debian 11/12).
5. **MongoDB authentication & firewall:** Not configured automatically by `install.sh`; operators must enable MongoDB auth and host firewall rules before production exposure.
6. **Full-history archival sizing (~39 TB NVMe / 64 GB RAM):** Unverified XRPLF `xrpld` sizing guideline; only pruned test-node operation was measured locally.
