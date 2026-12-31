from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
from uuid import uuid4
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from ingestion.bootstrap.mysql_bootstrap import bootstrap_table, build_bootstrap_events, consistent_snapshot, write_events
from warehouse.binlog_position import MARKER, parse_position
from warehouse.storage.hdfs_web import WebHdfsLake, is_hdfs_root
from warehouse.storage.binlog_parquet import event_to_binlog_row, read_hdfs_parquet, read_local_parquet, write_hdfs_parquet, write_local_parquet
from warehouse.storage.parquet_table import parquet_bytes
from warehouse.storage.parquet_table import write_local_parquet as write_table_parquet
from warehouse.storage.local_lake import LocalLake
from warehouse.jobs.merge_ods_snapshot import run_merge
from warehouse.metadata_loader import load_table_metadata


DEFAULT_HDFS_ROOT = "hdfs://localhost:8020/warehouse"


def event_day(event: dict) -> str:
    # Match the Asia/Shanghai Spark session for contemporary Maxwell timestamps.
    return datetime.fromtimestamp(int(event["ts"]), timezone(timedelta(hours=8))).date().isoformat()


def replace_ods_binlog(metadata_path: Path, lake_root: str | Path, event_file: Path) -> list[object]:
    # Keep Spark-owned files and their commit log intact during a bootstrap refresh.
    return _write_bootstrap(metadata_path, lake_root, event_file, replace=True)


def append_ods_binlog(metadata_path: Path, lake_root: str | Path, event_file: Path, progress_root=None) -> list[object]:
    # Compatibility: a snapshot must never advance the incremental CDC watermark.
    return _write_bootstrap(metadata_path, lake_root, event_file, replace=False)


def _write_bootstrap(metadata_path, lake_root, event_file, replace):
    metadata = load_table_metadata(metadata_path)
    database = metadata["source_database"]
    table = metadata["source_table"]
    grouped: dict[str, list[dict]] = defaultdict(list)

    with event_file.open("r", encoding="utf-8") as fp:
        for line in fp:
            if not line.strip():
                continue
            event = json.loads(line)
            dt = event_day(event)
            grouped[dt].append(event_to_binlog_row(event))

    lake = WebHdfsLake(str(lake_root)) if is_hdfs_root(lake_root) else LocalLake(Path(lake_root))
    written: list[object] = []
    for dt, rows in grouped.items():
        output_path = lake.binlog_partition(database, table, dt) / "part-00000.parquet"
        if isinstance(lake, WebHdfsLake):
            existing = [] if replace else read_hdfs_parquet(lake, output_path)
            write_hdfs_parquet(lake, output_path, existing + rows)
        else:
            existing = [] if replace else read_local_parquet(output_path)
            write_local_parquet(output_path, existing + rows)
        written.append(output_path)
    return written


def snapshot_target(lake_root, database, table):
    lake = WebHdfsLake(str(lake_root)) if is_hdfs_root(lake_root) else LocalLake(Path(lake_root))
    return lake, lake.root / "ods" / f"db={database}" / f"table={table}"


def replace_ods_snapshot(metadata_path: Path, lake_root: str | Path, event_file: Path, *, initialize=False, position=None) -> list[object]:
    metadata = load_table_metadata(metadata_path)
    database = metadata["source_database"]
    table = metadata["source_table"]
    partition_column = metadata["partition_column"]
    columns = [column["name"] for column in metadata["columns"]] + ["dt"]
    grouped: dict[str, list[dict]] = defaultdict(list)

    with event_file.open("r", encoding="utf-8") as fp:
        for line in fp:
            if not line.strip():
                continue
            event = json.loads(line)
            if (event["database"], event["table"], event["type"]) != (database, table, "bootstrap-insert"):
                raise ValueError("unexpected snapshot event")
            row = {column["name"]: event["data"][column["name"]] for column in metadata["columns"]}
            if any(row[key] is None for key in metadata["primary_keys"] + [metadata["version_column"]]):
                raise ValueError("missing primary key or version")
            row["dt"] = date.fromisoformat(str(row[partition_column])[:10]).isoformat()
            grouped[row["dt"]].append(row)

    lake, target = snapshot_target(lake_root, database, table)
    remote = isinstance(lake, WebHdfsLake)
    exists = lake.exists if remote else Path.exists
    rename = lake.rename if remote else Path.rename
    remove = (lambda path: lake.delete(path, recursive=True)) if remote else shutil.rmtree
    had_snapshot = exists(target)
    if position is not None:
        parse_position(position)
    elif exists(target / MARKER):
        raise ValueError("cannot replace a positioned snapshot without --with-position")
    if had_snapshot and initialize:
        raise FileExistsError(str(target))
    if had_snapshot and not grouped:
        raise ValueError("refusing to replace an existing snapshot with empty input")
    run_id = uuid4().hex
    stage = target.parent / f"_stage_{table}_{run_id}"
    backup = target.parent / f"_previous_{table}_{run_id}"
    if remote:
        lake.mkdirs(stage)
    else:
        stage.mkdir(parents=True)
    try:
        for dt, rows in grouped.items():
            output = stage / f"dt={dt}" / "part-00000.parquet"
            if remote:
                lake.write_bytes(output, parquet_bytes(rows, columns))
            else:
                write_table_parquet(output, rows, columns)
        if position is not None:
            if remote:
                lake.write_text(stage / MARKER, position)
            else:
                (stage / MARKER).write_text(position, encoding="ascii")
        if had_snapshot:
            rename(target, backup)
        try:
            rename(stage, target)
        except Exception:
            if had_snapshot and not exists(target):
                rename(backup, target)
            raise
    finally:
        if exists(stage):
            remove(stage)
    if had_snapshot:
        remove(backup)
    return [target / f"dt={dt}" / "part-00000.parquet" for dt in grouped]


def main() -> None:
    parser = argparse.ArgumentParser(description="Bootstrap a MySQL table into HDFS ods_binlog as Maxwell bootstrap-insert events.")
    parser.add_argument("metadata_path", help="metadata/tables/<db>.<table>.json")
    parser.add_argument("--lake-root", default=os.environ.get("LAKE_ROOT", DEFAULT_HDFS_ROOT))
    parser.add_argument("--output", default=None)
    parser.add_argument("--progress-root", default=os.environ.get("PROGRESS_ROOT", "data/progress"))
    parser.add_argument("--container", default="cdc-warehouse-mysql")
    parser.add_argument("--mysql-mode", choices=["auto", "direct", "docker"], default=os.environ.get("SOURCE_MYSQL_MODE", "auto"))
    parser.add_argument("--host", default=os.environ.get("SOURCE_MYSQL_HOST"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("SOURCE_MYSQL_PORT", "3306")))
    parser.add_argument("--user", default=os.environ.get("SOURCE_MYSQL_USER", os.environ.get("MYSQL_USER", "root")))
    parser.add_argument("--password", default=os.environ.get("SOURCE_MYSQL_PASSWORD", os.environ.get("MYSQL_ROOT_PASSWORD", os.environ.get("MYSQL_PASSWORD", "root"))))
    parser.add_argument("--with-position", action="store_true",
                        default=os.getenv("MYSQL_SNAPSHOT_WITH_POSITION") == "1",
                        help="Briefly read-lock the source table to capture a MySQL 8.0 InnoDB snapshot boundary.")
    parser.add_argument("--merge", action="store_true", help="Run ODS merge after bootstrap sink.")
    parser.add_argument("--replace-binlog", action="store_true", help="Refresh only bootstrap files for the snapshot event days; retain streaming files.")
    snapshot = parser.add_mutually_exclusive_group()
    snapshot.add_argument("--initialize-ods", action="store_true", help="Create a new snapshot only.")
    snapshot.add_argument("--replace-ods", action="store_true", help="Replace ODS snapshot from current MySQL full data.")
    parser.add_argument("--max-delay-seconds", type=int, default=None)
    args = parser.parse_args()

    metadata_path = Path(args.metadata_path)
    metadata = load_table_metadata(metadata_path)
    lake, target = snapshot_target(args.lake_root, metadata["source_database"], metadata["source_table"])
    exists = lake.exists if isinstance(lake, WebHdfsLake) else Path.exists
    if args.initialize_ods or args.replace_ods:
        if not args.with_position and exists(target / MARKER):
            parser.error("positioned snapshot requires --with-position")
        if args.initialize_ods and exists(target):
            parser.error(f"ODS already exists: {target}; use explicit replay")
    output = Path(args.output) if args.output else Path("data/kafka") / f"bootstrap.{metadata_path.stem}.jsonl"
    position = None
    if args.with_position:
        if args.merge or not (args.initialize_ods or args.replace_ods):
            parser.error("--with-position requires --initialize-ods or --replace-ods and PySpark merge")
        if args.mysql_mode == "docker" or not args.host:
            parser.error("--with-position requires a direct MySQL primary --host")
        rows, position = consistent_snapshot(metadata, args.host, args.port, args.user, args.password)
        event_file = write_events(build_bootstrap_events(rows, metadata), output)
        print(f"snapshot_position: {position}")
    else:
        event_file = bootstrap_table(metadata_path, output, args.container, args.user, args.password,
                                     args.mysql_mode, args.host, args.port)
    print(f"bootstrap_events: {event_file}")

    if args.replace_binlog:
        written = replace_ods_binlog(metadata_path, args.lake_root, event_file)
    else:
        written = append_ods_binlog(metadata_path, args.lake_root, event_file, Path(args.progress_root))
    for path in written:
        print(f"ods_binlog: {path}")

    if args.replace_ods or args.initialize_ods:
        for output_path in replace_ods_snapshot(metadata_path, args.lake_root, event_file, initialize=args.initialize_ods, position=position):
            print(f"ods_replaced: {output_path}")

    if args.merge:
        if is_hdfs_root(args.lake_root):
            raise SystemExit("bootstrap --merge local fallback does not support HDFS. Run scripts/spark_sql_ods_merge_daily.py with --engine pyspark.")
        for path in written:
            partition_name = path.parent.name
            process_dt = partition_name[3:] if partition_name.startswith("dt=") else partition_name
            for output_path in run_merge(metadata_path, Path(args.lake_root), process_dt, Path(args.progress_root), args.max_delay_seconds):
                print(f"ods: {output_path}")


if __name__ == "__main__":
    main()
