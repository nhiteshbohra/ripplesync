# Contributing to RippleSync

Thank you for considering contributing to **RippleSync** (`xrpl_ingest`).

## Development Setup

```bash
git clone https://github.com/nhiteshbohra/ripplesync.git
cd ripplesync
python3.12 -m venv .venv
source .venv/bin/activate
pip install --require-hashes --only-binary=:all: -r requirements-linux-py312-x86_64.lock
```

## Running Tests

```bash
# Unit tests (no MongoDB or xrpld required)
XRPL_INGEST_NO_INTEGRATION=1 python -m pytest -rs -q

# Full suite (requires local MongoDB 7.0/8.0 replica set on 127.0.0.1:27017)
python -m pytest -rs -q

# Shell & whitespace checks
bash -n deploy/systemd/monitor_services.sh
git diff --check
```

## Code Standards
- Python 3.12 with type hints and `logging.getLogger(__name__)`.
- No import-time side effects (never read `.env` or environment variables at module import).
- Blocking `pymongo` calls inside `async def` must run via `asyncio.to_thread(...)`.
- Never commit `.env` files, real MongoDB URIs, or credentials.
- Every bug fix or new feature must include regression tests (including failure paths).
