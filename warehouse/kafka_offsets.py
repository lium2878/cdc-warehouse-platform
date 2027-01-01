"""Read Spark Kafka checkpoint offsets and live partition bounds."""
from __future__ import annotations

import json
from pathlib import Path

from warehouse.storage.hdfs_web import HdfsPath, WebHdfsLake, is_hdfs_root


class RetentionGapError(RuntimeError):
    """Committed offset is older than the partition's earliest retained offset."""


def _read_text(path: str) -> str:
    if is_hdfs_root(path):
        return WebHdfsLake(path).read_text(HdfsPath(path))
    file_path = Path(path)
    return file_path.read_text(encoding="utf-8") if file_path.exists() else ""


def _list_names(path: str) -> list[str]:
    if is_hdfs_root(path):
        try:
            rows = WebHdfsLake(path).list_status(HdfsPath(path))
        except Exception:
            return []
        return [row.get("pathSuffix", "") for row in rows]
    directory = Path(path)
    if not directory.exists():
        return []
    return [child.name for child in directory.iterdir()]


def latest_committed_offsets(checkpoint: str, topic: str) -> dict[int, int] | None:
    """Return the offsets Spark committed after the last completed sink batch.

    Spark stores the next offset to read. A missing checkpoint means the sink
    has not committed any batch yet.
    """
    root = str(checkpoint).rstrip("/")
    commits = [name for name in _list_names(f"{root}/commits") if name.isdigit()]
    if not commits:
        return None
    batch = max(commits, key=int)
    text = _read_text(f"{root}/offsets/{batch}")
    lines = [line for line in text.splitlines() if line.strip()]
    if len(lines) < 3 or lines[0] != "v1":
        raise ValueError(f"unreadable Spark offset log: {root}/offsets/{batch}")
    payload = json.loads(lines[2])
    partitions = payload.get(topic)
    if partitions is None:
        raise ValueError(f"checkpoint {root} has no offsets for topic {topic}")
    return {int(partition): int(offset) for partition, offset in partitions.items()}


def live_partition_bounds(bootstrap_servers: str, topic: str) -> dict[int, dict[str, int]]:
    from kafka import KafkaConsumer, TopicPartition

    consumer = KafkaConsumer(bootstrap_servers=bootstrap_servers, enable_auto_commit=False)
    try:
        partition_ids = consumer.partitions_for_topic(topic)
        if not partition_ids:
            raise RuntimeError(f"topic {topic} has no partitions")
        assigned = [TopicPartition(topic, partition) for partition in sorted(partition_ids)]
        earliest = consumer.beginning_offsets(assigned)
        end = consumer.end_offsets(assigned)
        return {
            tp.partition: {"earliest": int(earliest[tp]), "end": int(end[tp])}
            for tp in assigned
        }
    finally:
        consumer.close()


def partition_snapshot(checkpoint: str, bootstrap_servers: str, topic: str, bounds_reader=None,
                       targets: dict[int, int] | None = None) -> list[dict]:
    committed = latest_committed_offsets(checkpoint, topic)
    bounds = (bounds_reader or live_partition_bounds)(bootstrap_servers, topic)
    if committed is not None and set(committed) != set(bounds):
        raise RuntimeError(
            f"Kafka partition set mismatch on {topic}: checkpoint {sorted(committed)} broker {sorted(bounds)}"
        )
    if targets is not None and set(targets) != set(bounds):
        raise RuntimeError(
            f"Kafka partition set changed on {topic}: frozen {sorted(targets)} broker {sorted(bounds)}"
        )
    rows = []
    for partition, bound in sorted(bounds.items()):
        committed_offset = None if committed is None else committed.get(partition)
        if committed_offset is not None and committed_offset > bound["end"]:
            raise RuntimeError(
                f"Kafka log truncated on {topic} partition {partition}: "
                f"committed {committed_offset} > end {bound['end']}"
            )
        target = bound["end"] if targets is None else targets[partition]
        if target > bound["end"]:
            raise RuntimeError(
                f"Kafka log truncated on {topic} partition {partition}: "
                f"frozen end {target} > current end {bound['end']}"
            )
        rows.append({
            "partition": partition,
            "committed": committed_offset,
            "earliest": bound["earliest"],
            "end": bound["end"],
            "target": target,
        })
    return rows


def retention_gaps(rows: list[dict]) -> list[dict]:
    gaps = []
    for row in rows:
        committed = row["committed"]
        if committed is not None and committed < row["earliest"]:
            gaps.append(row)
    return gaps


def require_no_retention_gap(rows: list[dict], topic: str) -> None:
    gaps = retention_gaps(rows)
    if not gaps:
        return
    detail = ", ".join(
        f"partition {row['partition']} committed {row['committed']} < earliest {row['earliest']}"
        for row in gaps
    )
    raise RetentionGapError(
        f"Kafka retention gap on {topic}: {detail}. "
        "Re-bootstrap the affected tables and reset the offline sink checkpoint before consuming again."
    )
