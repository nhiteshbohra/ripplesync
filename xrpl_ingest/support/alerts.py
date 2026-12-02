"""HTTPS webhook delivery and persistent alert de-duplication."""
from __future__ import annotations

import hashlib
import json
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from ..config import Config

REPEAT_AFTER = timedelta(hours=1)
REQUEST_TIMEOUT = 10


class AlertDeliveryError(RuntimeError):
    """The configured webhook did not accept an alert."""


def send_webhook(cfg: Config, *, key: str, severity: str, status: str,
                 message: str, now: datetime | None = None) -> None:
    if not cfg.alert_webhook_url:
        raise AlertDeliveryError("ALERT_WEBHOOK_URL is not configured")
    payload = {
        "source": "ripplesync",
        "event": key,
        "severity": severity,
        "status": status,
        "message": message,
        "timestamp": (now or datetime.now(timezone.utc)).isoformat(),
    }
    request = Request(
        cfg.alert_webhook_url,
        data=json.dumps(payload, separators=(",", ":")).encode("utf-8"),
        headers={"Content-Type": "application/json", "User-Agent": "RippleSync"},
        method="POST",
    )
    try:
        with urlopen(request, timeout=REQUEST_TIMEOUT) as response:
            if not 200 <= response.status < 300:
                raise AlertDeliveryError(f"webhook returned HTTP {response.status}")
    except HTTPError as exc:
        raise AlertDeliveryError(f"webhook returned HTTP {exc.code}") from None
    except (URLError, TimeoutError, OSError) as exc:
        raise AlertDeliveryError(
            f"webhook delivery failed ({type(exc).__name__})") from None


def _alert_id(key: str) -> str:
    digest = hashlib.sha256(key.encode("utf-8")).hexdigest()
    return f"monitor_alert:{digest}"


def dispatch_alerts(store: Any, cfg: Config, alerts: Iterable[Any], *,
                    now: datetime | None = None) -> int:
    """Deliver active/resolved transitions, repeating an active alert at most hourly."""
    now = now or datetime.now(timezone.utc)
    active = {alert.key: alert for alert in alerts}
    previous = list(store.meta.find({"kind": "monitor_alert", "status": "firing"}))
    for key, alert in active.items():
        doc_id = _alert_id(key)
        old = store.meta.find_one({"_id": doc_id}) or {}
        last_sent = old.get("last_sent_at")
        if isinstance(last_sent, datetime) and last_sent.tzinfo is None:
            last_sent = last_sent.replace(tzinfo=timezone.utc)
        if (old.get("message") == alert.message and isinstance(last_sent, datetime)
                and now - last_sent < REPEAT_AFTER):
            continue
        send_webhook(cfg, key=key, severity=alert.severity,
                     status="firing", message=alert.message, now=now)
        store.meta.update_one(
            {"_id": doc_id},
            {"$set": {"kind": "monitor_alert", "key": key, "status": "firing",
                      "severity": alert.severity, "message": alert.message,
                      "last_sent_at": now},
             "$setOnInsert": {"_id": doc_id}},
            upsert=True,
        )
    for old in previous:
        key = old.get("key")
        if not isinstance(key, str) or key in active:
            continue
        send_webhook(cfg, key=key, severity=old.get("severity", "warning"),
                     status="resolved", message=f"Resolved: {key}", now=now)
        store.meta.update_one(
            {"_id": old["_id"], "status": "firing"},
            {"$set": {"status": "resolved", "last_sent_at": now}},
        )
    return len(active)
