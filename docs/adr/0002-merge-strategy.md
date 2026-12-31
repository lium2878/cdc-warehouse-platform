# ADR 0002: Merge strategy

中文摘要：Hadoop 继续用本仓库的墓碑合并；Databricks 用 Lakeflow AUTO CDC，按版本列排序。

- Status: accepted
- Date: 2026-12-31

## Context

CDC must turn inserts, updates, and deletes into a current-state table. Late or replayed events must not resurrect a deleted row or overwrite a newer version. Databricks already provides AUTO CDC sequenced by a version column. Hadoop does not.

The Python fallback merge and the Hive SQL merge that read a `content` column have already been removed. The supported Hadoop merge is the PySpark job. Interrupted Parquet directory swaps are recovered by `warehouse/storage/partition_publish.py`. That recovery is an interim safeguard. Phase 3 replaces the directory swap with Iceberg `MERGE INTO` and atomic commits.

## Decision

- **Hadoop:** keep this repository's tombstone merge. Rank by version, then delete > update > insert. Persist delete winners so a later older update cannot restore the row. Until Iceberg lands, publication recovery stays in `partition_publish`.
- **Databricks:** do not port the Hadoop merge engine. Generate Lakeflow pipelines that use native AUTO CDC, sequenced by the metadata version column. Quality rules become expectations. Tables live in Unity Catalog. Deployment uses Asset Bundles / Jobs.

This follows `AGENTS.md`: prefer the platform-native capability when it already meets the requirement.

## Consequences

Hadoop daily merge stays on the PySpark path. Databricks phase 2 work is pipeline generation, not a second copy of `pyspark_ods_merge.py`. Iceberg changes the Hadoop publish mechanism in phase 3; it does not change the ranking and tombstone rules.
