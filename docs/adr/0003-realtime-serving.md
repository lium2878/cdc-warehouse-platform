# ADR 0003: Realtime serving

中文摘要：Databricks 实时查询不另外部署引擎；Hadoop 第三期用 Doris，Kudu/Impala 弃用且不修复旧事件覆盖问题。

- Status: accepted
- Date: 2026-12-31

## Context

The repository currently has two realtime experiments: a Kudu/Impala writer, and an Apache Doris lab. The Kudu writer can apply stale events across batches. Databricks already provides streaming ingest, AUTO CDC, and SQL serving. Hadoop needs a realtime query store that can apply CDC updates by primary key.

## Decision

- **Databricks:** add no extra realtime engine. Use Lakeflow streaming tables consuming Kafka or Auto Loader, AUTO CDC into silver, and Databricks SQL plus materialized views for serving.
- **Hadoop:** Apache Doris is the supported realtime serving layer in phase 3. Use the primary-key / Unique Key model for upserts. Iceberg serves the batch layers; Doris serves realtime queries.
- **Kudu/Impala:** deprecated and scheduled for removal. Do not fix the stale-write bug.
- **ClickHouse:** not planned now. It may be considered later as an optional sink, with an ADR comparing how ClickHouse and Doris handle CDC updates.

## Consequences

Phase 2 Databricks work stays inside Lakeflow and Unity Catalog. Phase 3 Hadoop work adds Doris rather than repairing Kudu. Until phase 3 lands, the Doris lab remains experimental and Kudu remains deprecated code in the tree.
