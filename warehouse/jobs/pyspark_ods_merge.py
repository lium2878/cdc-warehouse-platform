from __future__ import annotations

import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from warehouse.binlog_position import MARKER
from warehouse.spark_runtime.cdc import column_types_for, invalid_keys_for, latest_by_key, prepare_changes
from warehouse.spark_runtime.session import create_spark
from warehouse.metadata_loader import data_columns, load_table_metadata

DEFAULT_HDFS_ROOT = "hdfs://localhost:8020/warehouse"


def _write_audit(audit_root: str | None, payload: dict) -> None:
    if not audit_root:
        return
    audit_dir = Path(audit_root)
    audit_dir.mkdir(parents=True, exist_ok=True)
    name = "{database}.{table}.{process_dt}.{run_id}.json".format(**payload)
    (audit_dir / name).write_text(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")


def _publish(fs, entries):
    # Same-filesystem renames. Keep the previous directories until all swaps succeed.
    swapped = []
    try:
        for target, stage, previous in entries:
            existed = fs.exists(target)
            if existed and not fs.rename(target, previous):
                raise IOError(f"cannot back up {target}")
            swapped.append((target, previous, existed))
            if not fs.rename(stage, target):
                raise IOError(f"cannot publish {target}")
    except Exception:
        for target, previous, existed in reversed(swapped):
            if fs.exists(target) and not fs.delete(target, True):
                raise IOError(f"rollback failed for {target}; check {previous}")
            if existed and not fs.rename(previous, target):
                raise IOError(f"restore {previous} manually")
        raise
    for _, previous, existed in swapped:
        if existed:
            fs.delete(previous, True)


def run_pyspark_merge(
    metadata_path: str,
    lake_root: str,
    process_dt: str,
    master: str = "local[2]",
    audit_root: str | None = "data/ops/merge_audit",
    backup_root: str | None = None,
    spark=None,
) -> str:
    from contextlib import ExitStack
    from datetime import date

    date.fromisoformat(process_dt)
    with ExitStack() as resources:
        if spark is None:
            spark = create_spark("cdc-ods-merge", master)
            resources.callback(spark.stop)
        return _merge(spark, resources, str(metadata_path), str(lake_root), process_dt, audit_root, backup_root)


def read_events(spark, lake_root, database, table, process_dt):
    from pyspark.sql.functions import col

    base = f"{lake_root}/ods_binlog"
    path = spark._jvm.org.apache.hadoop.fs.Path
    fs = path(base).getFileSystem(spark._jsc.hadoopConfiguration())
    reader = spark.read.option("ignoreCorruptFiles", "false").option("ignoreMissingFiles", "false")
    partition = f"{base}/db={database}/table={table}/dt={process_dt}"
    if not fs.exists(path(base + "/_spark_metadata")):
        return reader.parquet(partition).select("raw_json")

    # Only a root read honours Spark's file sink log. Bootstrap is outside this log.
    bootstrap = partition + "/part-00000.parquet"
    raw = (reader.schema("raw_json STRING, db STRING, table STRING, dt STRING").parquet(base)
           .where((col("db") == database) & (col("table") == table) & (col("dt") == process_dt))
           .select("raw_json"))
    if fs.exists(path(bootstrap)):
        raw = raw.unionByName(spark.read.parquet(bootstrap).select("raw_json"))
    return raw


def _merge(spark, resources, metadata_path, lake_root, process_dt, audit_root, backup_root):
    from pyspark.sql.functions import col, lit

    metadata = load_table_metadata(metadata_path)
    database = metadata["source_database"]
    table = metadata["source_table"]
    version_column = metadata["version_column"]
    columns = data_columns(metadata)
    column_types = column_types_for(metadata)
    run_id = str(time.time_ns())
    audit = {
        "database": database,
        "table": table,
        "process_dt": process_dt,
        "run_id": run_id,
        "lake_root": lake_root,
        "metadata_path": metadata_path,
        "partitions": [],
    }

    raw = read_events(spark, lake_root, database, table, process_dt)
    position = None
    base = f"{lake_root}/ods/db={database}/table={table}"
    path = spark._jvm.org.apache.hadoop.fs.Path
    fs = path(base).getFileSystem(spark._jsc.hadoopConfiguration())
    marker = path(f"{base}/{MARKER}")
    if fs.exists(marker):
        stream = fs.open(marker)
        try:
            position = stream.readLine()
            if not position or stream.readLine() is not None:
                raise ValueError("invalid snapshot marker")
        finally:
            stream.close()
        audit["snapshot_position"] = position
    binlog_rows = prepare_changes(raw, metadata, resources, position)
    keys = metadata["primary_keys"]
    invalid_keys = invalid_keys_for(metadata)
    affected_dt = sorted(row.dt for row in binlog_rows.select("dt").distinct().collect())
    if not affected_dt:
        audit.update(status="skipped", reason="empty_binlog")
        _write_audit(audit_root, audit)
        return base + ":empty"

    if str(fs.getScheme()) not in ("file", "hdfs"):
        raise ValueError("directory swap requires a local or HDFS filesystem")
    reader = spark.read.option("ignoreCorruptFiles", "false").option("ignoreMissingFiles", "false")
    entries = []
    for dt in affected_dt:
        target = path(f"{base}/dt={dt}")
        stage = path(f"{base}/_stage_{dt}_{run_id}")
        previous = path(f"{base}/_previous_{dt}_{run_id}")
        resources.callback(fs.delete, stage, True)
        changes = binlog_rows.where(col("dt") == dt)
        candidates = changes
        old_count = 0
        if fs.exists(target):
            # Only a genuinely absent partition is new. Any read error aborts publication.
            old = reader.parquet(str(target)).select(
                *[col(name).cast(column_types[name]).alias(name) for name in columns],
                lit(dt).alias("dt"))
            if old.where(invalid_keys).take(1):
                raise ValueError(f"invalid primary key or version in {target}")
            old_count = old.count()
            candidates = candidates.unionByName(old.withColumn("binlog_type", lit(1)))
            deleted = path(str(target) + "/_deleted")
            if fs.exists(deleted):
                markers = reader.parquet(str(deleted) + "/part-*.parquet").withColumn("binlog_type", lit(3))
                candidates = candidates.unionByName(markers, allowMissingColumns=True)
            if backup_root and old_count:
                backup = f"{backup_root.rstrip('/')}/db={database}/table={table}/dt={dt}/run_id={run_id}"
                old.coalesce(1).write.option("header", True).csv(backup)

        latest = latest_by_key(candidates, metadata).cache()
        try:
            live = latest.where("binlog_type != 3").select(*columns, "dt")
            markers = latest.where("binlog_type = 3").select(*keys, version_column, "dt")
            live.coalesce(1).write.parquet(str(stage))
            if markers.take(1):
                markers.coalesce(1).write.parquet(str(stage) + "/_deleted")
            # Keep the local file name used by the existing lake readers.
            if str(fs.getScheme()) == "file":
                parts = fs.globStatus(path(str(stage) + "/part-*.parquet"))
                if len(parts) != 1 or not fs.rename(parts[0].getPath(), path(str(stage) + "/part-00000.parquet")):
                    raise IOError(f"invalid local output: {stage}")
            entries.append((target, stage, previous))
            audit["partitions"].append({
                "dt": dt, "binlog_rows": changes.count(), "old_rows": old_count,
                "output_rows": live.count(), "target_dir": str(target),
            })
        finally:
            latest.unpersist()

    _publish(fs, entries)
    audit["status"] = "success"
    _write_audit(audit_root, audit)
    return base


def main() -> None:
    metadata_path = sys.argv[1] if len(sys.argv) > 1 else "metadata/tables/basiccomment.avatar_commentbatchsource.json"
    lake_root = sys.argv[2] if len(sys.argv) > 2 else DEFAULT_HDFS_ROOT
    process_dt = sys.argv[3] if len(sys.argv) > 3 else "2026-07-06"
    print(run_pyspark_merge(metadata_path, lake_root, process_dt))


if __name__ == "__main__":
    main()
