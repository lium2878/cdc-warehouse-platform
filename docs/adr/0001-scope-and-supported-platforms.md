# ADR 0001: Scope and supported platforms

中文摘要：只支持 Databricks 与 Hadoop 两条路径；Kudu/Impala 弃用，Doris 在第三期成为 Hadoop 实时查询层。

- Status: accepted
- Date: 2026-12-31
- Phases: 第一期 / 第二期 / 第三期
- Backend: both
- Related modules / 关联模块: `metadata/`, `warehouse/metadata_loader.py`, `warehouse/model.py`, `warehouse/sdk.py`, `ingestion/`, `streaming/offline_sink/`, `warehouse/jobs/pyspark_ods_merge.py`, `warehouse/sql/`, `warehouse/storage/`, `warehouse/scheduler/dolphinscheduler/`, `docker/`, `platform/springboot-admin/`, `realtime/doris/`, `realtime/kudu/`, `realtime/impala/`, `streaming/realtime_sink/`, `docs/finebi_mapping.md`, `monitors/notifier.py`

## Context

The repository grew as a Hadoop CDC demo: Maxwell, Kafka, Spark, Hive, DolphinScheduler, Kudu, Doris, a Spring Boot admin, and several alert channels. The intended use is narrower. A company already has Databricks or a Hadoop estate. This project should supply source metadata, CDC rules, layered models, lineage, and quality rules on top of that estate.

`AGENTS.md` says not to reinvent the wheel: reuse existing code, platform-native capabilities, and mature tools first.

## Decision

Support two paths:

- **Databricks:** Unity Catalog, Lakeflow declarative pipelines, native AUTO CDC, expectations, Asset Bundles / Jobs. Realtime serving stays on Lakeflow streaming tables and Databricks SQL.
- **Hadoop:** Parquet/Hive now; Iceberg in phase 3 for batch layers; this repository's PySpark tombstone merge; DolphinScheduler. Doris becomes the supported realtime serving layer in phase 3.

The local Hadoop/Docker stack is the current test bed. Databricks Free Edition is the phase 2 workspace acceptance environment.

Spring Boot, FineBI, and DingTalk stay experimental or legacy. Kudu/Impala is deprecated and will be removed. Doris is experimental until phase 3. ClickHouse is not planned. AI modeling remains deferred.

## Consequences

New work should land in core metadata and models, the Hadoop adapter, or the Databricks adapter. Phase 3 is where Iceberg and Doris become Hadoop deliverables. See [ADR 0002](0002-merge-strategy.md) and [ADR 0003](0003-realtime-serving.md).
