from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from warehouse.storage.hdfs_web import WebHdfsLake, is_hdfs_root
from warehouse.jobs.delay_gate import can_merge, read_progress
from warehouse.jobs.pyspark_ods_merge import run_pyspark_merge
from warehouse.metadata_loader import load_table_metadata

DEFAULT_HDFS_ROOT = "hdfs://localhost:8020/warehouse"


def default_biz_dt() -> str:
    from warehouse.business_time import previous_business_day
    return previous_business_day()


def binlog_partitions(metadata_path: Path, lake_root: str | Path) -> list[str]:
    metadata = load_table_metadata(metadata_path)
    if is_hdfs_root(lake_root):
        lake = WebHdfsLake(str(lake_root))
        base = lake.root / "ods_binlog" / f"db={metadata['source_database']}" / f"table={metadata['source_table']}"
        partitions: list[str] = []
        for item in sorted(lake.list_status(base), key=lambda row: row.get("pathSuffix", "")):
            suffix = item.get("pathSuffix", "")
            if not suffix.startswith("dt="):
                continue
            partition_path = base / suffix
            has_parquet = any(
                child.get("type") == "FILE"
                and child.get("pathSuffix", "").startswith("part-")
                and child.get("pathSuffix", "").endswith(".parquet")
                for child in lake.list_status(partition_path)
            )
            if has_parquet:
                partitions.append(suffix.split("=", 1)[1])
        return partitions

    base = Path(lake_root) / "ods_binlog" / f"db={metadata['source_database']}" / f"table={metadata['source_table']}"
    if not base.exists():
        return []
    return [
        dt_dir.name.split("=", 1)[1]
        for dt_dir in sorted(base.glob("dt=*"))
        if any(dt_dir.glob("part-*.parquet"))
    ]


def committed_binlog_files(lake_root: str | Path) -> list[str] | None:
    """Return parquet paths still marked added in the Spark file-sink commit log."""
    if is_hdfs_root(lake_root):
        lake = WebHdfsLake(str(lake_root))
        log_dir = lake.root / "ods_binlog" / "_spark_metadata"
        names = [item.get("pathSuffix", "") for item in lake.list_status(log_dir)]
        read = lambda name: lake.read_text(log_dir / name)
        exists = lambda path: lake.exists(type(log_dir)(path))
    else:
        log_dir = Path(lake_root) / "ods_binlog" / "_spark_metadata"
        if not log_dir.exists():
            return None
        names = [child.name for child in log_dir.iterdir()]
        read = lambda name: (log_dir / name).read_text(encoding="utf-8")
        exists = lambda path: Path(path).exists()
    logs = sorted(name for name in names if name.isdigit() or name.endswith(".compact"))
    if not logs:
        return None
    added = []
    for name in logs:
        for line in read(name).splitlines()[1:]:
            if not line.strip():
                continue
            row = json.loads(line)
            path = row.get("path", "")
            if row.get("action") == "delete":
                added = [item for item in added if item != path]
            elif row.get("action", "add") == "add" and path.endswith(".parquet"):
                added.append(path)
    missing = [path for path in added if not exists(_local_commit_path(path, lake_root))]
    if missing:
        raise RuntimeError(f"committed binlog file is missing: {missing[0]}")
    return added


def _local_commit_path(path: str, lake_root: str | Path) -> str:
    if is_hdfs_root(lake_root) or path.startswith("hdfs://") or path.startswith("file:"):
        return path[5:] if path.startswith("file:") else path
    return path


def run_daily_merge(
    metadata_root: Path,
    lake_root: str | Path,
    biz_dt: str,
    progress_root: str | Path,
    max_delay_seconds: int,
    audit_root: str | None = "data/ops/merge_audit",
    backup_root: str | None = None,
    source: str = "",
) -> list[str]:
    messages: list[str] = []
    paths = sorted(metadata_root.glob("*.json"))
    if source:
        paths = [p for p in paths if p.stem == source]
        if not paths:
            raise ValueError(f"unknown merge source: {source}")
    import os
    from warehouse.kafka_offsets import live_partition_bounds

    checkpoint = os.environ.get("SPARK_STREAMING_CHECKPOINT")
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS")
    topic = os.environ.get("KAFKA_TOPIC", "cdc.incremental.binlog")
    wait_seconds = int(os.environ.get("DELAY_GATE_WAIT_SECONDS", "0"))
    if not checkpoint or not bootstrap:
        raise RuntimeError("Kafka checkpoint and bootstrap servers are required before any table merge")
    from warehouse.business_time import bind_lake_timezone
    bind_lake_timezone(lake_root)
    frozen = {
        partition: bound["end"]
        for partition, bound in live_partition_bounds(bootstrap, topic).items()
    }
    allowed, reason = can_merge(
        progress_root,
        "",
        "",
        max_delay_seconds,
        require_committed=False,
        after_day=biz_dt,
        checkpoint=checkpoint,
        bootstrap_servers=bootstrap,
        topic=topic,
        targets=frozen,
        wait_seconds=wait_seconds,
    )
    if not allowed:
        raise RuntimeError(f"delay gate blocked Kafka catch-up: {reason}")
    committed = committed_binlog_files(lake_root)
    planned = []
    for metadata_path in paths:
        metadata = load_table_metadata(metadata_path)
        database = metadata["source_database"]
        table = metadata["source_table"]
        available_dt = set(binlog_partitions(metadata_path, lake_root))
        has_day = biz_dt in available_dt
        day_files = [] if committed is None else [
            path for path in committed
            if f"/db={database}/table={table}/dt={biz_dt}/" in path or f"\\db={database}\\table={table}\\dt={biz_dt}\\" in path
        ]
        if has_day:
            progress = read_progress(progress_root, database, table)
            if not progress or progress.get("source") != "parquet":
                raise RuntimeError(f"waiting for committed Parquet progress: {database}.{table}")
            planned.append((metadata_path, "merge"))
            continue
        if committed is None:
            raise RuntimeError(
                f"cannot prove zero change for {database}.{table} dt={biz_dt}: missing committed file log"
            )
        if day_files:
            raise RuntimeError(f"missing binlog input for {database}.{table} dt={biz_dt}")
        planned.append((metadata_path, "skipped:proven_zero_change"))
    for metadata_path, action in planned:
        if action != "merge":
            messages.append(f"{metadata_path.name} dt={biz_dt} {action}")
            continue
        result = run_pyspark_merge(str(metadata_path), str(lake_root), biz_dt,
                                   audit_root=audit_root, backup_root=backup_root)
        messages.append(f"{metadata_path.name} dt={biz_dt} pyspark:{result}")
    return messages


def main() -> None:
    parser = argparse.ArgumentParser(description="Daily offline ODS merge task. Default biz_dt is yesterday.")
    parser.add_argument("--metadata-root", default="metadata/tables")
    parser.add_argument("--lake-root", default=DEFAULT_HDFS_ROOT)
    parser.add_argument("--biz-dt", default=default_biz_dt())
    parser.add_argument("--engine", choices=["pyspark"], help=argparse.SUPPRESS)
    parser.add_argument("--source", default="", help="Limit to one database.table")
    parser.add_argument("--progress-root", default="data/progress")
    parser.add_argument("--max-delay-seconds", type=int, default=1800)
    parser.add_argument("--audit-root", default="data/ops/merge_audit")
    parser.add_argument("--backup-root", default=None)
    args = parser.parse_args()

    for message in run_daily_merge(
        Path(args.metadata_root),
        args.lake_root if is_hdfs_root(args.lake_root) else Path(args.lake_root),
        args.biz_dt,
        args.progress_root if is_hdfs_root(args.progress_root) else Path(args.progress_root),
        args.max_delay_seconds,
        args.audit_root,
        args.backup_root,
        args.source,
    ):
        print(f"spark-sql-daily-merge {message}", flush=True)


if __name__ == "__main__":
    main()
