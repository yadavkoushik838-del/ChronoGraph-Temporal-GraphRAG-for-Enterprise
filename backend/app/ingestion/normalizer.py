from __future__ import annotations

import hashlib
import re
from datetime import datetime, timezone
from typing import Any

from dateutil import parser as dateutil_parser


_CONTROL_CHAR_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")
_MULTI_SPACE_RE = re.compile(r"[ \t]+")


def sanitize_text(text: Any) -> str:
    """Normalize whitespace and strip dangerous ASCII control characters."""
    if not isinstance(text, str):
        raise ValueError("Record text must be a string.")
    cleaned = _CONTROL_CHAR_RE.sub("", text)
    cleaned = _MULTI_SPACE_RE.sub(" ", cleaned).strip()
    if not cleaned:
        raise ValueError("Record text cannot be empty.")
    return cleaned


def normalize_timestamp(raw_timestamp: Any) -> str:
    """Parse ISO-8601, Slack ts, or Unix epoch into strict UTC ISO-8601 (YYYY-MM-DDTHH:MM:SSZ)."""
    if raw_timestamp is None:
        raise ValueError("Timestamp is required.")

    dt: datetime | None = None

    if isinstance(raw_timestamp, (int, float)):
        epoch = float(raw_timestamp)
        if epoch > 1e12:
            epoch /= 1000.0
        dt = datetime.fromtimestamp(epoch, tz=timezone.utc)
    elif isinstance(raw_timestamp, str):
        candidate = raw_timestamp.strip()
        if not candidate:
            raise ValueError("Timestamp cannot be empty.")
        # Handle Slack ts / numeric string epochs (e.g. "1673517600.000100")
        if re.fullmatch(r"\d+(\.\d+)?", candidate):
            epoch = float(candidate)
            if epoch > 1e12:
                epoch /= 1000.0
            dt = datetime.fromtimestamp(epoch, tz=timezone.utc)
        else:
            try:
                dt = dateutil_parser.parse(candidate)
            except (ValueError, TypeError, OverflowError) as exc:
                raise ValueError(f"Unparseable timestamp: {raw_timestamp!r}") from exc
    else:
        raise ValueError(f"Unsupported timestamp type: {type(raw_timestamp).__name__}")

    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)

    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def compute_content_hash(source: str, normalized_timestamp: str, text: str) -> str:
    """Compute a stable SHA-256 fingerprint for deduplication."""
    payload = f"{source.lower()}|{normalized_timestamp}|{text.strip().lower()}".encode("utf-8")
    return hashlib.sha256(payload).hexdigest()
