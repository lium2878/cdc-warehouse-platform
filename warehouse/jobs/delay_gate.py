from __future__ import annotations

import json
import time
from datetime import date
from uuid import uuid4
from pathlib import Path
from warehouse.storage.hdfs_web import HdfsPath, WebHdfsLake, is_hdfs_root


def progress_path(progress_root: str | Path, database: str, table: str):
    if is_hdfs_root(progress_root):
        return HdfsPath(str(progress_root).rstrip("/")) / f"{database}.{table}.json"
    return Path(progress_root) / f"{database}.{table}.json"


def read_progress(progress_root, database, table):
    path = progress_path(progress_root, database, table)
    if isinstance(path, HdfsPath):
        content = WebHdfsLake(str(progress_root)).read_text(path)
    else:
        content = path.read_text(encoding="utf-8") if path.exists() else ""
    return json.loads(content) if content else None


def write_progress(progress_root: str | Path, database: str, table: str, latest_event_ts: int, partition_dt: str) -> Path:
    path = progress_path(progress_root, database, table)
    previous = read_progress(progress_root, database, table)
    if previous and previous.get("source") == "parquet" and previous["latest_event_ts"] >= latest_event_ts:
        return path
    payload = {
        "source": "parquet",
        "database": database,
        "table": table,
        "latest_event_ts": latest_event_ts,
        "partition_dt": partition_dt,
        "updated_at": int(time.time())
    }
    content = json.dumps(payload, ensure_ascii=False, sort_keys=True)
    if isinstance(path, HdfsPath):
        WebHdfsLake(str(progress_root)).write_text(path, content)
    else:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(f".{uuid4().hex}.tmp")
        tmp.write_text(content, encoding="utf-8")
        tmp.replace(path)
    return path


def can_merge(progress_root: str | Path, database: str, table: str, max_delay_seconds: int, now_ts: int | None = None, *, require_committed: bool = False, after_day: str | None = None) -> tuple[bool, str]:
    payload = read_progress(progress_root, database, table)
    if not payload:
        return False, f"missing progress: {progress_path(progress_root, database, table)}"
    if require_committed and payload.get("source") != "parquet":
        return False, "waiting for committed Parquet progress"
    if after_day and (not payload.get("partition_dt") or
                      date.fromisoformat(payload["partition_dt"]) <= date.fromisoformat(after_day)):
        return False, f"waiting for incremental data after {after_day}"
    current_ts = int(now_ts if now_ts is not None else time.time())
    delay = current_ts - int(payload["latest_event_ts"])
    if delay < -60:
        return False, "event timestamp is in the future"
    if delay > max_delay_seconds:
        return False, f"delay {delay}s > threshold {max_delay_seconds}s"
    return True, f"delay {delay}s <= threshold {max_delay_seconds}s"
