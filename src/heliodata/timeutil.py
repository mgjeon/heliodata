from __future__ import annotations

from datetime import datetime, timedelta, timezone

CARRINGTON_ROTATION_DAYS = 27.2753


def parse_utc(text: str) -> datetime:
    value = text.strip()
    if value.endswith("Z"):
        value = value[:-1] + "+00:00"
    dt = datetime.fromisoformat(value)
    # PHOMAP's public CLI is UTC-centric. A timezone-less timestamp is interpreted
    # as UTC so that CLI time arguments are ergonomic and unambiguous.
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def compact_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def oft_datetime(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


def spinup_start(target: datetime, spinup_cr: float) -> datetime:
    if spinup_cr <= 0:
        raise ValueError("spinup_cr must be > 0")
    return target - timedelta(days=CARRINGTON_ROTATION_DAYS * spinup_cr)


def utc(value):
    """A timezone-aware datetime (or ISO text) in UTC; naive values are refused."""
    value=value if isinstance(value,datetime) else datetime.fromisoformat(str(value).replace('Z','+00:00'))
    if value.tzinfo is None:raise ValueError('Slot time requires a timezone')
    return value.astimezone(timezone.utc)


def anchor(value):
    """The nearest 12-minute slot anchor of ``value``."""
    return datetime.fromtimestamp(int((utc(value).timestamp()+360)//720)*720,timezone.utc)
