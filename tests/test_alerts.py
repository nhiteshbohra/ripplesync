import json
import threading
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from dataclasses import replace
from urllib.error import URLError

from xrpl_ingest.support import alerts, monitor


def test_webhook_delivery_deduplicates_and_sends_resolution(cfg, store):
    received = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            received.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
            self.send_response(204)
            self.end_headers()

        def log_message(self, _format, *_args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    configured = replace(
        cfg, alert_webhook_url=f"http://127.0.0.1:{server.server_port}/alerts")
    issue = monitor.AlertIssue("service:tail", "critical", "tail service stopped")
    now = datetime.now(timezone.utc)
    try:
        alerts.dispatch_alerts(store, configured, [issue], now=now)
        alerts.dispatch_alerts(store, configured, [issue], now=now + timedelta(minutes=5))
        alerts.dispatch_alerts(store, configured, [], now=now + timedelta(minutes=6))
    finally:
        server.shutdown()
        thread.join()
        server.server_close()

    assert [item["status"] for item in received] == ["firing", "resolved"]
    assert received[0]["event"] == "service:tail"
    assert received[0]["message"] == "tail service stopped"


def test_systemd_monitor_detects_stopped_and_failed_units(monkeypatch):
    monkeypatch.setattr(monitor.shutil, "which", lambda _name: "/usr/bin/systemctl")

    def run(args, **_kwargs):
        active = args[1] == "is-active"
        unit = args[-1]
        code = 0 if (active and unit != "xrpl-recover.service"
                     or not active and unit == "xrpl-reconcile.service") else 3
        return type("Result", (), {"returncode": code})()

    monkeypatch.setattr(monitor.subprocess, "run", run)
    issues = monitor.systemd_issues()

    assert {issue.key for issue in issues} == {
        "systemd:xrpl-recover.service", "systemd:xrpl-reconcile.service"}


def test_alert_url_is_not_in_failure_output(cfg, monkeypatch):
    configured = replace(cfg, alert_webhook_url="https://invalid.example/secret-token")

    def fail(*_args, **_kwargs):
        raise URLError("connection failed")

    monkeypatch.setattr(alerts, "urlopen", fail)
    try:
        alerts.send_webhook(configured, key="test", severity="high",
                            status="firing", message="no endpoint available")
    except alerts.AlertDeliveryError as exc:
        assert "secret-token" not in str(exc)
    else:
        raise AssertionError("an unreachable webhook unexpectedly succeeded")
