"""Single business time zone for partition dates, the delay gate, and daily jobs."""
from __future__ import annotations

import os
import time
from pathlib import Path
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


TIMEZONE_MARKER = "_business_timezone"


def _local_has_binlog_data(binlog: Path) -> bool:
    if not binlog.exists():
        return False
    return any(path.suffix == ".parquet" or path.name.startswith("dt=") for path in binlog.rglob("*"))


def _hdfs_has_binlog_data(lake, path) -> bool:
    for item in lake.list_status(path):
        name = item.get("pathSuffix", "")
        child = path / name
        if name.startswith("dt=") or name.endswith(".parquet"):
            return True
        if item.get("type") == "DIRECTORY" and _hdfs_has_binlog_data(lake, child):
            return True
    return False


def bind_lake_timezone(lake_root) -> str:
    """Refuse to mix business time zones in one lake.

    A lake that already has binlog partitions must carry `_business_timezone`.
    An empty lake records the configured zone before the first write.
    """
    from warehouse.storage.hdfs_web import HdfsPath, WebHdfsLake, is_hdfs_root

    zone = business_timezone_name()
    message = (
        f"lake timezone mismatch or missing marker for {lake_root}. "
        f"Configured BUSINESS_TIMEZONE is {zone}. "
        "Keep writing with the zone already used by existing partitions, or rebuild those partitions "
        "and write _business_timezone before ingesting again."
    )
    if is_hdfs_root(str(lake_root)):
        lake = WebHdfsLake(str(lake_root))
        marker = HdfsPath(str(lake_root).rstrip("/")) / TIMEZONE_MARKER
        recorded = lake.read_text(marker).strip()
        if recorded:
            if recorded != zone:
                raise RuntimeError(message + f" Lake marker is {recorded}.")
            return zone
        if _hdfs_has_binlog_data(lake, HdfsPath(str(lake_root).rstrip("/")) / "ods_binlog"):
            raise RuntimeError(message)
        lake.write_text(marker, zone)
        return zone

    root = Path(lake_root)
    marker = root / TIMEZONE_MARKER
    if marker.exists():
        recorded = marker.read_text(encoding="utf-8").strip()
        if recorded != zone:
            raise RuntimeError(message + f" Lake marker is {recorded}.")
        return zone
    if _local_has_binlog_data(root / "ods_binlog"):
        raise RuntimeError(message)
    root.mkdir(parents=True, exist_ok=True)
    marker.write_text(zone, encoding="utf-8")
    return zone


def previous_business_day(now_ts: int | None = None) -> str:
    current = datetime.fromtimestamp(int(now_ts if now_ts is not None else time.time()), business_zone()).date()
    return (current - timedelta(days=1)).isoformat()
