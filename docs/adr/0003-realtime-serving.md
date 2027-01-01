# ADR 0003: Realtime serving

中文摘要：Databricks 实时查询不另外部署引擎；Hadoop 第三期用 Doris 的 Sequence Column 和删除墓碑，业务查询走过滤已删除行的视图。

- Status: accepted
- Date: 2026-12-31
- Phases: 第二期 / 第三期
- Backend: both
- Related modules / 关联模块: `realtime/doris/`, `realtime/doris/adapter.py`, `realtime/doris/orders.sql`, `realtime/doris/README.md`, `scripts/smoke_doris.py`, `docker/docker-compose.doris.yml`, `realtime/kudu/`, `realtime/kudu/kudu_client.py`, `realtime/impala/`, `streaming/realtime_sink/`, `streaming/realtime_sink/pyspark_kafka_to_kudu.py`, `docker/docker-compose.kudu.yml`

## Context

The repository currently has two realtime experiments: a Kudu/Impala writer, and an Apache Doris lab. The Kudu writer can apply stale events across batches. Databricks already provides streaming ingest, AUTO CDC, and SQL serving. Hadoop needs a realtime query store that can apply CDC updates by primary key.

A Doris Unique Key only identifies the row. It does not stop an older event from overwriting newer state. The existing Doris experiment already handles that with a sequence column and delete tombstones. See `realtime/doris/README.md` and `realtime/doris/orders.sql`.

## Decision

- **Databricks:** add no extra realtime engine. Use Lakeflow streaming tables consuming Kafka or Auto Loader, AUTO CDC into silver, and Databricks SQL plus materialized views for serving. Same-version ordering and tombstone retention follow [ADR 0002](0002-merge-strategy.md): `SEQUENCE BY STRUCT(ver, binlog_type)` and `pipelines.cdc.tombstoneGCThresholdInSeconds`.
- **Hadoop:** Apache Doris is the supported realtime serving layer in phase 3. Use the primary-key / Unique Key model for upserts. Iceberg serves the batch layers; Doris serves realtime queries. Out-of-order protection reuses the experiment:
  - Unique Key on the primary key.
  - Sequence column `event_seq = ver * 4 + operation priority`, with insert and bootstrap-insert = 1, update = 2, delete = 3. The table property is `function_column.sequence_col`.
  - Keep delete rows in the state table as tombstones. Do not physically delete them on the CDC path.
  - Business queries read a view that filters deleted rows. Do not grant business users the state table.
- **Kudu/Impala:** deprecated and scheduled for removal. Do not fix the stale-write bug.
- **ClickHouse:** not planned now. It may be considered later as an optional sink, with an ADR comparing how ClickHouse and Doris handle CDC updates.

## Acceptance case

For one primary key, apply a version 10 update, then a version 10 delete, then in later batches replay the version 10 update and a version 9 update. Doris and the Databricks serving view must keep that row invisible.

## Consequences

Phase 2 Databricks work stays inside Lakeflow and Unity Catalog. Phase 3 Hadoop work adds Doris rather than repairing Kudu. Until phase 3 lands, the Doris lab remains experimental and Kudu remains deprecated code in the tree.
