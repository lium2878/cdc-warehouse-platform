from __future__ import annotations

import json
import time
from uuid import uuid4
from pathlib import Path

from warehouse.business_time import day_is_closed
from warehouse.kafka_offsets import live_partition_bounds, partition_snapshot, require_no_retention_gap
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


def write_progress(progress_root: str | Path, database: str, table: str, latest_event_ts: int, partition_dt: str,
                   partitions: list[dict] | None = None) -> Path:
    path = progress_path(progress_root, database, table)
    previous = read_progress(progress_root, database, table)
    if previous and previous.get("source") == "parquet" and previous["latest_event_ts"] >= latest_event_ts and not partitions:
        return path
    payload = {
        "source": "parquet",
        "database": database,
        "table": table,
        "latest_event_ts": latest_event_ts,
        "partition_dt": partition_dt,
        "updated_at": int(time.time()),
    }
    if partitions is not None:
        payload["partitions"] = partitions
    content = json.dumps(payload, ensure_ascii=False, sort_keys=True)
    if isinstance(path, HdfsPath):
        WebHdfsLake(str(progress_root)).write_text(path, content)
    else:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(f".{uuid4().hex}.tmp")
        tmp.write_text(content, encoding="utf-8")
        tmp.replace(path)
    return path


def decide_day(biz_dt: str, rows: list[dict], now_ts: int, close_delay_seconds: int) -> tuple[bool, str]:
    """A day is complete only when every Kafka partition is caught up and the day has closed.

    A quiet partition does not block the day once its committed offset equals its
    end offset. A partition that is behind blocks the day even if another
    partition has newer events. Low-frequency tables do not need a later event:
    after the business day ends and every partition is caught up, the close
    delay is enough.
    """
    if not rows:
        return False, "no Kafka partition offsets"
    for row in rows:
        if row["committed"] is None:
            return False, f"partition {row['partition']} missing from checkpoint"
        target = row.get("target", row["end"])
        if row["committed"] < target:
            return False, (
                f"partition {row['partition']} committed {row['committed']} < target {target}"
            )
    if not day_is_closed(biz_dt, now_ts, close_delay_seconds):
        return False, f"business day {biz_dt} is not closed"
    return True, f"all {len(rows)} partitions caught up and business day {biz_dt} is closed"


def can_merge(
    progress_root: str | Path,
    database: str,
    table: str,
    max_delay_seconds: int,
    now_ts: int | None = None,
    *,
    require_committed: bool = False,
    after_day: str | None = None,
    checkpoint: str | None = None,
    bootstrap_servers: str | None = None,
    topic: str | None = None,
    bounds_reader=None,
    targets: dict[int, int] | None = None,
    wait_seconds: int = 0,
) -> tuple[bool, str]:
    if not after_day:
        return False, "business day is required"
    if not checkpoint or not bootstrap_servers or not topic:
        return False, "Kafka checkpoint, bootstrap servers and topic are required"
    if targets is None:
        frozen = (bounds_reader or live_partition_bounds)(bootstrap_servers, topic)
        targets = {partition: bound["end"] for partition, bound in frozen.items()}
    deadline = time.time() + max(0, int(wait_seconds))
    while True:
        rows = partition_snapshot(
            checkpoint, bootstrap_servers, topic, bounds_reader=bounds_reader, targets=targets
        )
        require_no_retention_gap(rows, topic)
        if require_committed:
            payload = read_progress(progress_root, database, table)
            if not payload or payload.get("source") != "parquet":
                return False, "waiting for committed Parquet progress"
        current_ts = int(now_ts if now_ts is not None else time.time())
        allowed, reason = decide_day(after_day, rows, current_ts, max_delay_seconds)
        if allowed or " < target " not in reason or time.time() >= deadline:
            return allowed, reason
        time.sleep(1)
