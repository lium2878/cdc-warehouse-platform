"""Spark IO adapters. Only the Parquet adapter needs Hadoop filesystem access."""
from __future__ import annotations

import re
from contextlib import ExitStack
from dataclasses import dataclass
from uuid import uuid4

from warehouse.metadata_loader import load_table_metadata
from warehouse.spark_runtime.cdc import latest_by_key, prepare_changes


@dataclass(frozen=True)
class ParquetLake:
    spark: object
    root: object
    audit_root: object = None
    backup_root: object = None

    def merge_day(self, plan, day):
        from warehouse.jobs.pyspark_ods_merge import run_pyspark_merge

        return run_pyspark_merge(plan.metadata, self.root, day, spark=self.spark,
                                 audit_root=self.audit_root, backup_root=self.backup_root)


def _identifier(name):
    parts = name.split(".")
    if len(parts) > 3 or not all(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", p) for p in parts):
        raise ValueError(f"invalid catalog identifier: {name!r}")
    return ".".join(f"`{p}`" for p in parts)


@dataclass(frozen=True)
class DeltaTables:
    """One dedicated state table per source. Keep tombstones for late events."""
    spark: object
    source: str
    state: str

    def __post_init__(self):
        _identifier(self.source)
        _identifier(self.state)
        if self.source.lower() == self.state.lower():
            raise ValueError("source and state must be different tables")

    def merge_day(self, plan, day):
        from pyspark.sql.functions import col

        metadata = load_table_metadata(plan.metadata)
        raw = (self.spark.table(_identifier(self.source))
               .where((col("db") == plan.database) & (col("table") == plan.table) & (col("dt") == day))
               .select("raw_json"))
        with ExitStack() as resources:
            changes = prepare_changes(raw, metadata, resources)
            latest = latest_by_key(changes, metadata)
            target = _identifier(self.state)
            if not self.spark.catalog.tableExists(self.state):
                latest.write.format("delta").mode("errorifexists").saveAsTable(target)
                return
            state = self.spark.table(target)
            if dict(state.dtypes) != dict(latest.dtypes):
                raise ValueError(f"unexpected state schema: {self.state}")
            if not changes.take(1):
                return
            view = "cdc_" + uuid4().hex
            latest.createTempView(view)
            resources.callback(self.spark.catalog.dropTempView, view)
            keys = " AND ".join(f"t.`{k}` = s.`{k}`" for k in plan.primary_keys)
            version = _identifier(plan.version_column)
            self.spark.sql(f"""
                MERGE INTO {target} t USING {view} s ON {keys}
                WHEN MATCHED AND (
                    CAST(s.{version} AS BIGINT) > CAST(t.{version} AS BIGINT)
                    OR (CAST(s.{version} AS BIGINT) = CAST(t.{version} AS BIGINT)
                        AND s.binlog_type > t.binlog_type)
                ) THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *
            """)

    def live(self):
        return self.spark.table(_identifier(self.state)).where("binlog_type != 3").drop("binlog_type")
