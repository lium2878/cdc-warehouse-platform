# CDC Warehouse Platform

A metadata-driven warehouse layer for teams that already have a compute platform. It turns MySQL change events into current-state tables, applies quality rules, and builds metrics from JSON models.

It complements Databricks and Hadoop. It does not replace Lakeflow, Unity Catalog, Jobs, Hive, or DolphinScheduler.

[Supported paths](#supported-paths) · [Quick start](#quick-start) · [Roadmap](ROADMAP.md) · [ADRs](docs/adr/) · [Deployment guide](docs/deployment_guide.md)

**中文简介：** 元数据驱动的数仓层。支持方向是 Databricks 与自建 Hadoop。订单样例可在本机运行；Databricks 工作区验收属于后续阶段。

## Supported paths

| Path | What this repo owns | What the platform owns | Status |
| --- | --- | --- | --- |
| Databricks | Source metadata, CDC rules, JSON models, lineage, quality rules | AUTO CDC, expectations, Unity Catalog, Lakeflow, Jobs, Asset Bundles | Target path. Pipeline generation is Phase 2. Realtime uses Lakeflow streaming tables, AUTO CDC, and Databricks SQL with materialized views. No extra realtime engine. A local Delta merge helper exists and is not a workspace deployment. |
| Hadoop | Same metadata and models, plus this repo's PySpark tombstone merge | Kafka, Spark, Hive/Parquet, DolphinScheduler | Current runnable path. Local Docker is the test bed. Phase 3 adds Iceberg for batch layers and Doris for realtime queries. |

On Databricks the project should generate native pipelines rather than ship a second merge engine. On Hadoop the PySpark merge in `warehouse/jobs/pyspark_ods_merge.py` is the supported ODS path.

## Realtime serving

| Path | Choice | Status |
| --- | --- | --- |
| Databricks | Lakeflow streaming tables from Kafka or Auto Loader, AUTO CDC into silver, Databricks SQL and materialized views | Planned with the Phase 2 adapter. No separate realtime engine. |
| Hadoop | Apache Doris Unique Key upserts | Planned and supported in Phase 3. The current Doris lab is experimental. |
| Kudu/Impala | Retired | Deprecated, to be removed. The stale-write bug will not be fixed. |
| ClickHouse | Not planned now | Possible later as an optional sink, after an ADR comparing ClickHouse and Doris CDC updates. |

See [ADR 0003](docs/adr/0003-realtime-serving.md).

## Not supported

These components are still in the tree. They are experimental, deprecated, or unsupported:

| Component | Label | Notes |
| --- | --- | --- |
| Kudu/Impala writer | Deprecated | To be removed. Cross-batch writes can apply stale events. That bug will not be fixed. See [Doris comparison notes](realtime/doris/README.md). |
| Apache Doris | Experimental now; planned and supported in Phase 3 | Isolated lab only until the Hadoop realtime adapter lands. |
| FineBI mapping | Unsupported | Documentation only. |
| DingTalk, WeChat, Feishu alerts | Experimental | Optional webhook channels. File and email remain the simple alert path. |
| Local Python merge | Unsupported | `warehouse/jobs/merge_ods_snapshot.py` drops deletes without tombstones. |
| Spring Boot admin | Experimental | Useful for local Hadoop demos. The `dev` profile allows unauthenticated actions. |

## Quick start

Run commands from the repository root.

| Goal | Requirements | Start here |
| --- | --- | --- |
| Inspect models and field dependencies | Python only | [Preview a model](#preview-a-model) |
| Calculate and reconcile sales | Python, Java, PySpark | [Run the order example](#run-the-order-example) |
| Exercise the Hadoop test bed | Docker Compose v2, Hadoop, Hive | [Local Docker stack](#local-docker-stack) |

### Preview a model

```bash
python3 -m warehouse.sdk metadata/tables/trade.order_info.json \
  --model metadata/models/uk_order_cohorts.json
```

`lineage.dependencies` lists upstream tasks. `lineage.fields` records column origins, join keys, filters, and aggregations. Preview validates references. It does not run Spark or publish a schedule.

### Run the order example

Use Python 3.8–3.11 and a JDK compatible with Spark 3.5.

```bash
./scripts/setup_python.sh
source .venv/bin/activate
python -m warehouse.order_demo examples/uk_orders/project.json \
  --output "data/acceptance/orders-$(date +%s)"
```

The [synthetic UK orders](examples/uk_orders/events.jsonl) include a refund, a deletion, and late updates. Each run needs a new output directory. `validation.json` must contain `"passed": true`.

| Order date | Paid orders | Paid sales | Customer signup month |
| --- | ---: | ---: | --- |
| 2026-07-01 | 1 | £40.00 | 2026-02 |
| 2026-07-02 | 1 | £50.00 | 2026-03 |

## Architecture

```mermaid
flowchart LR
    Metadata[JSON metadata and models] --> Core[CDC rules, quality, lineage]
    Core --> Hadoop[Hadoop: PySpark tombstone merge]
    Core --> Databricks[Databricks: Lakeflow AUTO CDC]
    Hadoop --> HadoopTables[Hive / Parquet tables]
    Databricks --> UC[Unity Catalog tables]
```

| Layer | Hadoop today | Databricks target |
| --- | --- | --- |
| Ingest | Maxwell, Kafka, Spark Structured Streaming to Parquet | Auto Loader or Kafka bronze |
| ODS / silver | PySpark merge with delete tombstones | AUTO CDC sequenced by version |
| Models | JSON models; daily SQL layers still exist and are not yet the published path | JSON models compiled to Unity Catalog gold tables |
| Schedule | DolphinScheduler or `deploy/run_job.sh` | Asset Bundles / Jobs |
| Realtime serving | Doris Unique Key tables in Phase 3 | Lakeflow streaming tables, Databricks SQL, materialized views |

Details: [architecture](docs/architecture.md), [merge ADR](docs/adr/0002-merge-strategy.md), [realtime ADR](docs/adr/0003-realtime-serving.md), [order example](examples/uk_orders/README.md).

## Core merge rule

Supported Hadoop merge:

1. Read the requested event day from `ods_binlog`.
2. Rank by primary key, then version, then operation priority: delete > update > insert.
3. Publish live rows. Keep deletion versions so a late older update cannot resurrect a deleted record.

The Parquet publisher still swaps directories, assumes a single writer, and has no cross-partition transaction. Phase 1 adds a crash guard for leftover `_previous_*` directories. Phase 3 replaces the swap with Iceberg `MERGE INTO`.

The local Python merge and the old Hive SQL merge are not supported. Onboarding no longer generates Spark SQL merge jobs.

## Hadoop jobs

```bash
bash deploy/run_job.sh spark-streaming
bash deploy/run_job.sh daily-merge 2026-07-06
bash deploy/run_job.sh layers 2026-07-06
bash deploy/run_job.sh monitors 2026-07-06
```

Onboarding writes table metadata and Hive DDL. It does not generate a DolphinScheduler task that runs Hive SQL merge.

```bash
python3 scripts/onboard_table.py metadata/dba/trade.order_info.json id ver ctime
python3 scripts/publish_dolphinscheduler.py
```

## Local Docker stack

Use a trusted development machine. The `dev` profile allows unauthenticated actions. Keep local credentials out of Git.

```bash
cp -n .env.example .env
./scripts/download_hadoop_hive.sh
./scripts/check_dependencies.sh --mode local
./scripts/dev_up.sh
./scripts/dev_check.sh
```

The standard stack uses HDFS and Hive. Kudu and Impala are deprecated. The Doris lab is experimental until Phase 3.

```bash
./scripts/verify_end_to_end.sh
./scripts/dev_down.sh
```

## Server deployment

Linux Hadoop services can run under systemd. Start with a dry run, then follow the [server installation guide](deploy/server/README.md).

```bash
deploy/server/install.sh --dry-run
sudo /opt/cdc-warehouse-platform/deploy/server/control.sh preflight
```

Clean-server production validation is still pending. The Spring Boot admin is experimental.

## Tests

```bash
./scripts/test.sh
mvn -f platform/springboot-admin/pom.xml test
python3 scripts/validate_deployment_config.py
```

Spark and Delta acceptance suites are opt-in. Default CI does not start Docker. Phase 1 adds the Spark order acceptance test to CI.

- [Roadmap](ROADMAP.md)
- [ADR 0001: scope and supported platforms](docs/adr/0001-scope-and-supported-platforms.md)
- [ADR 0002: merge strategy](docs/adr/0002-merge-strategy.md)
- [ADR 0003: realtime serving](docs/adr/0003-realtime-serving.md)
- [Deployment guide](docs/deployment_guide.md) · [中文部署指南](docs/deployment_guide_zh.md)
- [Binlog merge](docs/binlog_merge.md) · [Order example](examples/uk_orders/README.md)
