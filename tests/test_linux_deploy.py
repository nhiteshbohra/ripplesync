import os
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
UNIT_DIR = ROOT / "deploy" / "systemd"


@pytest.mark.parametrize("name", ["xrpl-tail.service", "xrpl-backfill.service"])
def test_systemd_unit_has_readiness_restart_limits_and_sandbox(name):
    text = (UNIT_DIR / name).read_text(encoding="utf-8")
    directives = {
        line.strip()
        for line in text.splitlines()
        if line.strip() and not line.lstrip().startswith("#")
    }

    assert "StartLimitIntervalSec=1min" in directives
    assert "StartLimitBurst=5" in directives
    assert "RestartSec=30" in directives
    assert 'ExecStartPre="@REPO_DIR@/.venv/bin/python" -m xrpl_ingest doctor --mongo --node' in directives
    assert "UMask=0077" in directives
    assert "NoNewPrivileges=true" in directives
    assert "PrivateTmp=true" in directives
    assert "ProtectSystem=full" in directives
    assert "ProtectKernelModules=true" in directives
    assert "RestrictAddressFamilies=AF_UNIX AF_INET AF_INET6" in directives
    assert "User=@USER@" in directives


def test_backfill_does_not_restart_expected_incomplete_or_stopped_runs():
    text = (UNIT_DIR / "xrpl-backfill.service").read_text(encoding="utf-8")
    assert "RestartPreventExitStatus=1 2 3 5" in text


def test_tail_retries_failures_but_has_bounded_restart_rate():
    text = (UNIT_DIR / "xrpl-tail.service").read_text(encoding="utf-8")
    assert "Restart=on-failure" in text
    assert "RestartPreventExitStatus=2 3 5" in text
    assert "StartLimitBurst=5" in text


def test_recovery_service_runs_durable_worker_with_restart_bounds():
    text = (UNIT_DIR / "xrpl-recover.service").read_text(encoding="utf-8")
    assert 'ExecStart="@REPO_DIR@/.venv/bin/python" -m xrpl_ingest recover-gaps --poll-interval 30' in text
    assert "Restart=on-failure" in text
    assert "RestartPreventExitStatus=1 2 3 5" in text
    assert "StartLimitBurst=5" in text
    assert "User=@USER@" in text and "ProtectSystem=full" in text


def test_scheduled_reconciliation_drains_rolling_verification_queue():
    service = (UNIT_DIR / "xrpl-reconcile.service").read_text(encoding="utf-8")
    timer = (UNIT_DIR / "xrpl-reconcile.timer").read_text(encoding="utf-8")
    assert "reconcile --rolling --once" in service
    assert "OnUnitActiveSec=1min" in timer
    assert "Persistent=true" in timer


def test_monitor_timer_checks_systemd_state_and_delivers_external_alerts():
    service = (UNIT_DIR / "xrpl-monitor.service").read_text(encoding="utf-8")
    timer = (UNIT_DIR / "xrpl-monitor.timer").read_text(encoding="utf-8")
    monitor = (UNIT_DIR / "monitor_services.sh").read_text(encoding="utf-8")
    assert "OnUnitActiveSec=1min" in timer
    assert "-m xrpl_ingest monitor" in monitor
    assert "ALERT_WEBHOOK_URL" in (ROOT / ".env.example").read_text(encoding="utf-8")
    assert "deploy/systemd/monitor_services.sh" in service


def test_linux_lockfile_pins_exact_dependency_versions():
    lock = (ROOT / "requirements-linux-py312-x86_64.lock").read_text(encoding="utf-8")
    assert "pymongo==4.10.1" in lock
    assert "websockets==17.4" in lock
