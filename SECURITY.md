# Security Policy

## Reporting a Vulnerability

If you discover a security vulnerability in **XRPL Ingest**, please do **not** open a public GitHub issue.
Instead, report it privately via GitHub Security Advisories on the repository or contact the maintainer directly.

## Operational Security Guidelines
- **Credentials:** Keep `.env` or `MONGO_URI_FILE` permissions at `0600` (`chmod 600 .env`). Never commit `.env` files.
- **MongoDB:** Enable authentication with least-privilege roles and bind `mongod` to `127.0.0.1` or a private VPC/firewall allowlist.
- **xrpld:** Keep admin/WebSocket ports (`5005`, `6006`) restricted to localhost or trusted internal hosts.
- **Logs:** `xrpl_ingest doctor` and `xrpl_ingest config` automatically redact MongoDB credentials and URLs.
