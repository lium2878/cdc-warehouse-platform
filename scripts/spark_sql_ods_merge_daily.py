from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from warehouse.storage.hdfs_web import WebHdfsLake, is_hdfs_root
from warehouse.jobs.delay_gate import can_merge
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


def run_one_merge(
    metadata_path: Path,
    lake_root: str | Path,
    process_dt: str,
    progress_root: str | Path,
    max_delay_seconds: int,
    audit_root: str | None = "data/ops/merge_audit",
    backup_root: str | None = None,
) -> str:
    metadata = load_table_metadata(metadata_path)
    import os
    allowed, reason = can_merge(
        progress_root,
        metadata["source_database"],
        metadata["source_table"],
        max_delay_seconds,
        require_committed=True,
        after_day=process_dt,
        checkpoint=os.environ.get("SPARK_STREAMING_CHECKPOINT"),
        bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS"),
        topic=os.environ.get("KAFKA_TOPIC", "cdc.incremental.binlog"),
    )
    if not allowed:
        raise RuntimeError(f"delay gate blocked {metadata['source_database']}.{metadata['source_table']}: {reason}")
    result = run_pyspark_merge(str(metadata_path), str(lake_root), process_dt,
                               audit_root=audit_root, backup_root=backup_root)
    return f"pyspark:{result}"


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
    for metadata_path in paths:
        available_dt = set(binlog_partitions(metadata_path, lake_root))
        if biz_dt not in available_dt:
            messages.append(f"{metadata_path.name} dt={biz_dt} skipped:no_binlog_partition")
            continue
        result = run_one_merge(metadata_path, lake_root, biz_dt, progress_root, max_delay_seconds, audit_root, backup_root)
        messages.append(f"{metadata_path.name} dt={biz_dt} {result}")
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
