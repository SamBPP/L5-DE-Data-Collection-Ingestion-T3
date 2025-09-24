from typing import Dict, Any
from datetime import datetime, timezone
import re

def add_ingest_ts(event: Dict[str, Any]) -> Dict[str, Any]:
    e = dict(event)
    e["_ingested_at"] = datetime.now(timezone.utc).isoformat()
    return e

def parse_ts(event: Dict[str, Any]) -> Dict[str, Any]:
    """Normalize 'ts' to ISO8601 Z suffix if present."""
    e = dict(event)
    try:
        # attempt parse; if ok, normalize
        dt = datetime.fromisoformat(e["ts"].replace("Z", "+00:00"))
        e["ts"] = dt.astimezone(timezone.utc).isoformat()
    except Exception:
        e["_ts_parse_error"] = True
    return e

def filter_negative_amounts(event: Dict[str, Any]) -> Dict[str, Any]:
    if event.get("event_type") == "order" and float(event.get("amount", 0)) < 0:
        raise ValueError("Negative order amount")
    return event

def scrub_user_agent(event: Dict[str, Any]) -> Dict[str, Any]:
    """Example PII-lite sanitization: drop exact UA string, keep family token only."""
    e = dict(event)
    ua = e.pop("user_agent", None)
    if ua:
        m = re.match(r"([A-Za-z]+)/?[\d\.]*", ua)
        e["ua_family"] = m.group(1) if m else "Unknown"
    return e

PIPELINE = [parse_ts, add_ingest_ts, filter_negative_amounts, scrub_user_agent]
