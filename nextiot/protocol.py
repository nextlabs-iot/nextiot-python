"""The rules every NextIoT library follows, whatever carries the bytes.

The same rules as NextIoTProtocol.h (Arduino) and protocol.cpp (ESP-IDF):
how a receipt is read, which answers are final, how long a log line may be,
how a CA is fingerprinted and how a command's value is read.
"""

from __future__ import annotations

import hashlib
import json
import os
import time
from datetime import datetime, timezone
from typing import Any, Optional

# NextIoT keeps the first 1000 bytes of a log line.
LOG_LINE_BYTES = 1000
# Before this (2020-09-13) the clock is not set: NextIoT stamps the reading.
CLOCK_SET_AFTER = 1600000000

DELIVERED = "delivered"
REFUSED = "refused"


def refused_for_good(status: int) -> bool:
    """A 4xx that will never be taken: sending it again brings the same answer.

    401 (credentials), 408 (timeout) and 429 (slow down) may pass later.
    """
    return 400 <= status < 500 and status not in (401, 408, 429)


def log_length(text: str) -> str:
    """The line as NextIoT keeps it: at most 1000 bytes, cut between characters."""
    data = text.encode("utf-8")
    if len(data) <= LOG_LINE_BYTES:
        return text
    return data[:LOG_LINE_BYTES].decode("utf-8", errors="ignore")


def read_receipt(body: bytes | str, batch_id: str) -> Optional[str]:
    """DELIVERED, REFUSED or None (not a receipt for this batch)."""
    if not body or not batch_id:
        return None
    try:
        doc = json.loads(body)
    except (TypeError, ValueError):
        return None
    if not isinstance(doc, dict) or doc.get("external_batch_id") != batch_id:
        return None
    status = doc.get("ingestion_status")
    if not isinstance(status, str) or not status:
        return None
    # A heartbeat alone, or a batch sent again, is stored with no new
    # reading: still delivered.
    return DELIVERED if status in ("accepted", "accepted_with_warnings") else REFUSED


def normalize_pem(pem: str) -> str:
    """Lines trimmed, blank lines dropped, joined by newlines with none at
    the end: the text NextIoT hashes (certificates.normalize_pem)."""
    return "\n".join(line.strip() for line in pem.splitlines() if line.strip())


def pem_fingerprint(pem: str) -> str:
    return hashlib.sha256(normalize_pem(pem).encode("utf-8")).hexdigest()


def clock_is_set(now: float) -> bool:
    return now >= CLOCK_SET_AFTER


def timestamp(at: float) -> str:
    """RFC 3339 in this computer's time zone ("2026-12-08T14:05:00+04:00");
    "" while the clock is not set."""
    if not clock_is_set(at):
        return ""
    return datetime.fromtimestamp(int(at), tz=timezone.utc).astimezone().isoformat(timespec="seconds")


def seconds_of(measured_at: Any) -> float:
    """Seconds since 1970 from a number or a datetime (naive means local)."""
    if isinstance(measured_at, datetime):
        return measured_at.timestamp()
    if isinstance(measured_at, bool) or not isinstance(measured_at, (int, float)):
        raise TypeError("measured_at is seconds since 1970 or a datetime")
    return float(measured_at)


def check_value(value: Any) -> Any:
    """A number, a bool or a string: what a reading may hold."""
    if isinstance(value, bool) or isinstance(value, str):
        return value
    if isinstance(value, (int, float)):
        if value != value or value in (float("inf"), float("-inf")):
            raise ValueError("a reading cannot be NaN or infinite")
        return value
    raise TypeError(f"a reading is a number, a bool or a string, not {type(value).__name__}")


def sample(stamp: str, metrics: dict, units: dict) -> dict:
    """{"measured_at": ..., "metrics": {...}, "units": {...}}"""
    out: dict = {}
    if stamp:
        out["measured_at"] = stamp
    out["metrics"] = dict(metrics)
    kept = {key: unit for key, unit in units.items() if unit}
    if kept:
        out["units"] = kept
    return out


def compact(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False)


def new_batch_id(device_id: str, sequence: int) -> str:
    # Kept across retries, so a lost answer cannot store the batch twice.
    return f"{device_id}-{int(time.monotonic() * 1000) & 0xFFFFFFFF:x}-{int.from_bytes(os.urandom(4), 'big') & 0x7FFFFFFF:x}-{sequence}"


def value_text(value: Any) -> str:
    """A command's value as text: a string as it is, null as "", else JSON."""
    if isinstance(value, str):
        return value
    if value is None:
        return ""
    return compact(value)


def as_bool(value: Any) -> bool:
    """true/false, numbers (not 0), and "on", "true", "yes", "1" (any case)."""
    if value is True or value is False:
        return value
    if value is None:
        return False
    text = value_text(value).strip()
    try:
        return float(text) != 0
    except ValueError:
        return text.lower() in ("on", "true", "yes")


def as_number(value: Any) -> float:
    """The value as a number; 0 when it is not one."""
    if isinstance(value, bool):
        return 1.0 if value else 0.0
    try:
        return float(value_text(value).strip())
    except ValueError:
        return 0.0
