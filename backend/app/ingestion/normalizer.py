from __future__ import annotations

import hashlib
import re
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any

from dateutil import parser as dateutil_parser


_CONTROL_CHAR_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")
_MULTI_SPACE_RE = re.compile(r"[ \t]+")
_NUMERIC_EPOCH_RE = re.compile(r"^\d+(?:\.\d+)?$")
_DATE_ONLY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_MIN_UTC = datetime.min.replace(tzinfo=timezone.utc)


def sanitize_text(text: Any) -> str:
    """Normalize whitespace and strip dangerous ASCII control characters."""
    if not isinstance(text, str):
        raise ValueError("Record text must be a string.")
    cleaned = _CONTROL_CHAR_RE.sub("", text)
    cleaned = _MULTI_SPACE_RE.sub(" ", cleaned).strip()
    if not cleaned:
        raise ValueError("Record text cannot be empty.")
    return cleaned


def parse_utc_datetime(raw_timestamp: Any) -> datetime:
    """Parse ISO-8601 (UTC/offsets/fractional seconds), Slack/Unix epochs, or legacy dates to UTC."""
    if isinstance(raw_timestamp, datetime):
        dt = raw_timestamp
    elif isinstance(raw_timestamp, (int, float)) and not isinstance(raw_timestamp, bool):
        epoch = Decimal(str(raw_timestamp))
        if epoch > Decimal("1e12"):
            epoch /= Decimal("1000")
        secs = int(epoch)
        usec = int(((epoch - secs) * Decimal("1000000")).quantize(Decimal("1")))
        return datetime.fromtimestamp(secs, tz=timezone.utc).replace(
            microsecond=max(0, min(999999, usec))
        )
    elif isinstance(raw_timestamp, str):
        candidate = raw_timestamp.strip()
        if not candidate:
            raise ValueError("Timestamp cannot be empty.")
        if _NUMERIC_EPOCH_RE.fullmatch(candidate):
            try:
                epoch = Decimal(candidate)
            except InvalidOperation as exc:
                raise ValueError(f"Unparseable numeric timestamp: {raw_timestamp!r}") from exc
            if epoch > Decimal("1e12"):
                epoch /= Decimal("1000")
            secs = int(epoch)
            usec = int(((epoch - secs) * Decimal("1000000")).quantize(Decimal("1")))
            return datetime.fromtimestamp(secs, tz=timezone.utc).replace(
                microsecond=max(0, min(999999, usec))
            )
        try:
            dt = dateutil_parser.parse(candidate)
        except (ValueError, TypeError, OverflowError) as exc:
            raise ValueError(f"Unparseable timestamp: {raw_timestamp!r}") from exc
    else:
        raise ValueError(f"Unsupported timestamp type: {type(raw_timestamp).__name__}")

    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def try_parse_utc_datetime(raw_timestamp: Any) -> datetime | None:
    """Safely parse a timestamp to UTC datetime, returning None if missing or invalid."""
    if raw_timestamp is None or (isinstance(raw_timestamp, str) and not raw_timestamp.strip()):
        return None
    try:
        return parse_utc_datetime(raw_timestamp)
    except ValueError:
        return None


def format_utc_timestamp(dt: datetime) -> str:
    """Format a datetime in canonical UTC ISO-8601, preserving fractional microseconds when present."""
    utc_dt = dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    if utc_dt.microsecond:
        return utc_dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    return utc_dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def normalize_timestamp(raw_timestamp: Any, *, preserve_precision: bool = False) -> str:
    """Parse ISO-8601, Slack ts, or Unix epoch into strict UTC ISO-8601."""
    if raw_timestamp is None:
        raise ValueError("Timestamp is required.")
    dt = parse_utc_datetime(raw_timestamp)
    if preserve_precision:
        return format_utc_timestamp(dt)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def normalize_bound_timestamp(raw_value: str | None, *, end_of_day: bool = True) -> str | None:
    """Normalize an explicit query date/timestamp bound preserving offsets and fractional seconds."""
    if raw_value is None:
        return None
    stripped = raw_value.strip()
    if not stripped:
        return None
    if _DATE_ONLY_RE.fullmatch(stripped):
        suffix = "T23:59:59Z" if end_of_day else "T00:00:00Z"
        return f"{stripped}{suffix}"
    return normalize_timestamp(stripped, preserve_precision=True)


def is_within_time_window(
    raw_ts: Any,
    start_dt: datetime | None,
    end_dt: datetime | None,
    *,
    valid_to: Any = None,
) -> bool:
    """Return True iff timestamp falls inside [start_dt, end_dt]; missing/invalid timestamps fail closed when bounded."""
    if start_dt is None and end_dt is None:
        return True
    ts_dt = try_parse_utc_datetime(raw_ts)
    if ts_dt is None:
        return False
    if end_dt is not None and ts_dt > end_dt:
        return False
    if start_dt is not None:
        vto_dt = try_parse_utc_datetime(valid_to) if valid_to is not None else None
        if vto_dt is not None and vto_dt < start_dt:
            return False
        if ts_dt < start_dt:
            return False
    return True


def utc_sort_key(raw_ts: Any) -> tuple[int, datetime]:
    """Chronological sort key placing unparseable/missing timestamps cleanly before parseable instants."""
    parsed = try_parse_utc_datetime(raw_ts)
    if parsed is None:
        return (0, _MIN_UTC)
    return (1, parsed)


def compute_content_hash(source: str, normalized_timestamp: str, text: str) -> str:
    """Compute a stable SHA-256 fingerprint for deduplication."""
    payload = f"{source.lower()}|{normalized_timestamp}|{text.strip().lower()}".encode("utf-8")
    return hashlib.sha256(payload).hexdigest()
