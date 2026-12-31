# Roadmap

This project is a metadata-driven warehouse layer. It complements Databricks and self-hosted Hadoop; it does not replace Lakeflow, Unity Catalog, Jobs, Hive, or DolphinScheduler.

The Hadoop path keeps this repository's tombstone merge engine. The Databricks path generates native Lakeflow pipelines: AUTO CDC sequenced by version, expectations for quality rules, Unity Catalog tables, and Asset Bundles / Jobs.

Realtime serving follows the same split. Databricks uses Lakeflow streaming tables, AUTO CDC, and Databricks SQL with materialized views. Hadoop uses Apache Doris in Phase 3. Kudu/Impala is deprecated and will be removed. ClickHouse is not planned now.

**中文摘要：** 本仓库定位为元数据驱动层，用来补齐平台能力，而不是再造一套平台。Databricks 路径由元数据生成 Lakeflow 声明式管道（AUTO CDC、期望规则、Unity Catalog、Asset Bundles / Jobs），实时查询不另外部署引擎。Hadoop 路径保留本仓库自己的墓碑合并引擎；Phase 3 用 Iceberg 承担批处理层，用 Doris 承担实时查询。Kudu/Impala 已弃用并将移除，不修复其跨批旧事件覆盖问题。ClickHouse 暂不纳入计划。

## Supported paths

| Path | Runtime | Merge | Realtime serving | Orchestration |
| --- | --- | --- | --- | --- |
| Databricks | Unity Catalog tables | Native AUTO CDC, sequenced by version | Lakeflow streaming tables, AUTO CDC silver, Databricks SQL and materialized views | Asset Bundles, Jobs, or Lakeflow |
| Hadoop | Parquet/Hive today; Iceberg in Phase 3 | This repo's PySpark tombstone merge | Apache Doris Unique Key tables in Phase 3 | DolphinScheduler |

Local Hadoop/Docker is the Phase 1 test bed. Databricks Free Edition is the Phase 2 acceptance workspace.

## Out of scope for the supported product

These remain in the tree for reference or experiments. They are not supported paths:

- Kudu/Impala writer, deprecated and scheduled for removal. The stale-write bug will not be fixed.
- Apache Doris, until the Phase 3 Hadoop realtime work lands. The current lab is experimental.
- FineBI mapping
- DingTalk, WeChat, and Feishu alerts
- Local Python ODS merge (`warehouse/jobs/merge_ods_snapshot.py`)
- Spring Boot admin
- ClickHouse. It may be considered later as an optional sink, after an ADR comparing ClickHouse and Doris CDC updates.

## Phase 0 — Narrow the scope

This phase is documentation and removal of a broken merge path.

- Rewrite this roadmap and the README around the two supported paths.
- Record the first ADRs: supported platforms, Hadoop tombstone merge versus Databricks AUTO CDC, and the realtime serving choice.
- Remove the Hive SQL merge that reads a `content` column the lake tables do not have.
- Stop onboarding from generating DolphinScheduler tasks that call that SQL.
- Point replay SQL at `raw_json`.
- Keep the PySpark merge path working.

## Phase 1 — Credible core

Use the existing local Hadoop/Docker stack as the test bed.

- Extract `core/` with no platform imports.
- Keep a single tombstone merge semantics, including a delete-then-late-older-update resurrection test.
- Add a minimal crash guard: refuse to merge and alert if `_previous_*` leftovers exist.
- Kafka first start must not default to `latest`; fail closed.
- Make the warehouse time zone configurable.
- Store money as decimal.
- Run the Spark order acceptance test in CI.
- Add an SCD2 customer dimension with an explicit fact grain.
- Fix metric-definition bugs: DWS counting unpaid orders, and DWT `last_order_date`.
- Compile JSON models to published tables.

## Phase 2 — Databricks adapter

- Generate Lakeflow pipelines from metadata: Auto Loader or Kafka bronze, AUTO CDC silver, expectations.
- Use Lakeflow streaming tables for realtime ingest. Do not add a separate realtime engine.
- Serve realtime queries with Databricks SQL and materialized views.
- Publish gold tables from JSON models into Unity Catalog.
- Add a `databricks.yml` Asset Bundle.
- Do performance work: partitioning or liquid clustering, file sizes, before/after numbers.
- Deploy through CI/CD.
- Run the order example on Databricks Free Edition.

## Phase 3 — Hadoop adapter

- Move HDFS, Hive, and DolphinScheduler into `backends/hadoop`.
- Replace the directory swap with Iceberg tables and `MERGE INTO` for the batch layers.
- Add Apache Doris as the supported realtime serving layer, using primary-key / Unique Key upserts.
- Make reruns and backfills idempotent.
- Schedule both merge and model publish.
- Run the same order model on both platforms and produce an automated reconciliation report.
- Remove the deprecated Kudu/Impala writer after Doris serving is in place.

Iceberg belongs here, after the core merge semantics and crash guard exist. It is not the next immediate step. Doris lands in the same phase: Iceberg for batch layers, Doris for realtime queries.

## Phase 4 — Operability

- Model versions, dry-run diffs, and rollback.
- Table- and date-scoped backfill with downstream recompute.
- Schema evolution.
- Optional admin UI that calls the CLI, with authentication.
- Later, possibly a PostgreSQL source.
- Later, possibly ClickHouse as an optional sink, with an ADR comparing how ClickHouse and Doris handle CDC updates.

## Acceptance

- [Order example](examples/uk_orders/README.md)
- [Architecture decisions](docs/adr/)
- Phase 2 is not done until the order model runs on a Databricks workspace.
- Phase 3 is not done until Hadoop and Databricks outputs reconcile, and Hadoop realtime queries are served from Doris.
