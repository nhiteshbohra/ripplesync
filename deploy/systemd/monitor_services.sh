#!/usr/bin/env bash
set -euo pipefail

repo_dir="${1:?usage: monitor_services.sh REPO_DIR}"
exec "$repo_dir/.venv/bin/python" -m xrpl_ingest monitor
