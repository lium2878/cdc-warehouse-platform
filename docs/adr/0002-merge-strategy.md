# ADR 0002: Merge strategy

中文摘要：Hadoop 继续用本仓库的墓碑合并；Databricks 用 Lakeflow AUTO CDC，按 STRUCT(ver, binlog_type) 排序，删除标记保留期必须覆盖允许的迟到和重放窗口。

- Status: accepted
- Date: 2026-12-31
- Phases: 第一期 / 第二期 / 第三期
- Backend: both
- Related modules / 关联模块: `warehouse/jobs/pyspark_ods_merge.py`, `warehouse/spark_runtime/cdc.py`, `warehouse/storage/partition_publish.py`, `warehouse/storage/spark_backends.py`, `scripts/spark_sql_ods_merge_daily.py`, `deploy/run_job.sh`

## Context

CDC must turn inserts, updates, and deletes into a current-state table. Late or replayed events must not resurrect a deleted row or overwrite a newer version. Databricks already provides AUTO CDC sequenced by a version column. Hadoop does not.

The Python fallback merge and the Hive SQL merge that read a `content` column have already been removed. The supported Hadoop merge is the PySpark job. Interrupted Parquet directory swaps are recovered by `warehouse/storage/partition_publish.py`. That recovery is an interim safeguard. Phase 3 replaces the directory swap with Iceberg `MERGE INTO` and atomic commits.

Ordering by the version column alone is not enough. An update and a delete can share the same primary key and the same version. The project rule is delete > update > insert.

## Decision

Both backends use the same priority: insert and bootstrap-insert = 1, update = 2, delete = 3. A higher version wins. At the same version, the higher operation priority wins.

- **Hadoop:** keep this repository's tombstone merge. Rank by version, then `binlog_type`. Persist delete winners in `_deleted` so a later older update cannot restore the row. Those tombstones stay with the ODS snapshot. They are not expired on a timer. They remain until a newer version replaces them, or until an explicit snapshot replace removes them. Replay and late-event handling must keep the markers for the whole allowed late-arrival and replay window. A snapshot replace that drops `_deleted` ends that protection. Until Iceberg lands, publication recovery stays in `partition_publish`.
- **Databricks:** do not port the Hadoop merge engine. Generate Lakeflow pipelines that use native AUTO CDC. Do not sequence by `ver` alone. Use `SEQUENCE BY STRUCT(ver, binlog_type)`, or `sequence_by=struct("ver", "binlog_type")` in Python. Databricks orders by the first struct field, then the second on a tie. Mark deletes with `APPLY AS DELETE WHEN` / `apply_as_deletes`. Quality rules become expectations. Tables live in Unity Catalog. Deployment uses Asset Bundles / Jobs.

Databricks keeps a deleted row as a tombstone in the underlying Delta table and exposes a view that hides those tombstones. The retention property is `pipelines.cdc.tombstoneGCThresholdInSeconds` on the target streaming table. The documented default is two days. Set the property above the maximum allowed delay between the delete and a later replay or late update. A replay that arrives after the tombstone is collected is outside the supported window. The SQL AUTO CDC reference describes this tombstone retention for SCD type 2. The Python `create_auto_cdc_flow` reference describes the same property for out-of-order deletes. Phase 2 acceptance must prove the case below on the SCD type the pipeline actually stores. Current-state warehouse tables are SCD type 1 unless a later decision says otherwise.

This follows `AGENTS.md`: prefer the platform-native capability when it already meets the requirement.

## Acceptance case

For one primary key, apply a version 10 update, then a version 10 delete, then in later batches replay the version 10 update and a version 9 update. Every backend must keep that row invisible to business queries.

## Consequences

Hadoop daily merge stays on the PySpark path. Databricks phase 2 work is pipeline generation, not a second copy of `pyspark_ods_merge.py`. Iceberg changes the Hadoop publish mechanism in phase 3; it does not change the ranking and tombstone rules.
