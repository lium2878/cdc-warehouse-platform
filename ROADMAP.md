# Roadmap

This project is a metadata-driven warehouse layer. It complements Databricks and self-hosted Hadoop; it does not replace Lakeflow, Unity Catalog, Jobs, Hive, or DolphinScheduler.

The Hadoop path keeps this repository's tombstone merge engine. The Databricks path generates native Lakeflow pipelines: AUTO CDC sequenced by version, expectations for quality rules, Unity Catalog tables, and Asset Bundles / Jobs.

**中文摘要：** 本仓库定位为元数据驱动层，用来补齐平台能力，而不是再造一套平台。Databricks 路径由元数据生成 Lakeflow 声明式管道（AUTO CDC、期望规则、Unity Catalog、Asset Bundles / Jobs）。Hadoop 路径保留本仓库自己的墓碑合并引擎。当前只承诺两条支持路径；Kudu、Doris、FineBI、即时通讯告警、本地 Python merge 和 Spring Boot 管理台不在支持范围内。

## Supported paths

| Path | Runtime | Merge | Orchestration |
| --- | --- | --- | --- |
| Databricks | Unity Catalog tables | Native AUTO CDC, sequenced by version | Asset Bundles, Jobs, or Lakeflow |
| Hadoop | Parquet/Hive today; Iceberg in Phase 3 | This repo's PySpark tombstone merge | DolphinScheduler |

Local Hadoop/Docker is the Phase 1 test bed. Databricks Free Edition is the Phase 2 acceptance workspace.

## Out of scope for the supported product

These remain in the tree for reference or experiments. They are not supported paths:

- Kudu/Impala writer
- Apache Doris
- FineBI mapping
- DingTalk, WeChat, and Feishu alerts
- Local Python ODS merge (`warehouse/jobs/merge_ods_snapshot.py`)
- Spring Boot admin

## Phase 0 — Narrow the scope

This phase is documentation and removal of a broken merge path.

- Rewrite this roadmap and the README around the two supported paths.
- Record the first ADRs: supported platforms, and Hadoop tombstone merge versus Databricks AUTO CDC.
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
- Publish gold tables from JSON models into Unity Catalog.
- Add a `databricks.yml` Asset Bundle.
- Do performance work: partitioning or liquid clustering, file sizes, before/after numbers.
- Deploy through CI/CD.
- Run the order example on Databricks Free Edition.

## Phase 3 — Hadoop adapter

- Move HDFS, Hive, and DolphinScheduler into `backends/hadoop`.
- Replace the directory swap with Iceberg tables and `MERGE INTO`.
- Make reruns and backfills idempotent.
- Schedule both merge and model publish.
- Run the same order model on both platforms and produce an automated reconciliation report.

Iceberg belongs here, after the core merge semantics and crash guard exist. It is not the next immediate step.

## Phase 4 — Operability

- Model versions, dry-run diffs, and rollback.
- Table- and date-scoped backfill with downstream recompute.
- Schema evolution.
- Optional admin UI that calls the CLI, with authentication.
- Later, possibly a PostgreSQL source and Doris.

## Acceptance

- [Order example](examples/uk_orders/README.md)
- [Architecture decisions](docs/adr/)
- Phase 2 is not done until the order model runs on a Databricks workspace.
- Phase 3 is not done until Hadoop and Databricks outputs reconcile.
