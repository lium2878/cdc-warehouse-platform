"""Single business time zone for partition dates, the delay gate, and daily jobs."""
from __future__ import annotations

import os
import time
from datetime import date, datetime, timedelta

try:
    from zoneinfo import ZoneInfo
except ImportError:  # Python 3.8
    from backports.zoneinfo import ZoneInfo

DEFAULT_BUSINESS_TIMEZONE = "Europe/London"


def business_timezone_name() -> str:
    configured = os.environ.get("BUSINESS_TIMEZONE", "").strip()
    if configured:
        return configured
    try:
        from configs.loader import load_config
        name = (load_config().get("timezone") or {}).get("business")
    except Exception:
        name = None
    return str(name).strip() if name else DEFAULT_BUSINESS_TIMEZONE


def business_zone():
    return ZoneInfo(business_timezone_name())


def event_day(ts: int) -> str:
    return datetime.fromtimestamp(int(ts), business_zone()).date().isoformat()


def day_close_epoch(day: str) -> int:
    """First instant of the next business day. Midnight is unambiguous on UK DST dates."""
    nxt = date.fromisoformat(day) + timedelta(days=1)
    close = datetime(nxt.year, nxt.month, nxt.day, tzinfo=business_zone())
    return int(close.timestamp())


def day_is_closed(day: str, now_ts: int, close_delay_seconds: int) -> bool:
    return int(now_ts) >= day_close_epoch(day) + int(close_delay_seconds)


def previous_business_day(now_ts: int | None = None) -> str:
    current = datetime.fromtimestamp(int(now_ts if now_ts is not None else time.time()), business_zone()).date()
    return (current - timedelta(days=1)).isoformat()
