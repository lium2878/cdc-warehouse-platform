# CDC Warehouse Platform

A metadata-driven warehouse framework for teams building on existing Spark infrastructure. It turns MySQL change events into current-state tables, checks data quality, and builds business metrics from JSON models.

[Quick start](#quick-start) · [Architecture](#architecture) · [Glossary / 术语表](docs/glossary.md) · [Deployment guide](docs/deployment_guide.md) · [中文部署指南](docs/deployment_guide_zh.md) · [排查手册](docs/troubleshooting_zh.md) · [Roadmap / 开发路线图](ROADMAP.md)

**中文简介：** 项目提供 MySQL 全量与增量接入、ODS 快照合并、维度关联、指标建模、质量检查和任务管理。可在本机独立运行订单样例，也可复用企业已有的 Spark 环境。[订单与血缘示例](examples/uk_orders/README.md) · [项目进度](docs/project_progress_zh.md) · [排查手册](docs/troubleshooting_zh.md)

## Quick Start

Choose the smallest setup that answers your question. Run commands from the repository root.

| Goal | Requirements | Start here |
| --- | --- | --- |
| Inspect models and field dependencies | Python only | [Preview a model](#preview-a-model) |
| Calculate and reconcile sales | Python, Java and PySpark | [Run the order example](#run-the-order-example) |
| Test concurrent writes during a snapshot | Docker Compose v2, Hadoop distribution and Python dependencies | [Snapshot integration test](#snapshot-integration-test) |
| Run the admin console and warehouse services | Docker Compose v2, Hadoop and Hive | [Local Docker stack](#local-docker-stack) |
| Use an existing Spark session | Classic PySpark, Delta support for catalog tables | [Python SDK](#python-sdk) |

### Preview a Model

No running services or third-party Python packages are required for this preview.

```bash
python3 -m warehouse.sdk metadata/tables/trade.order_info.json \
  --model metadata/models/uk_order_cohorts.json
```

Inspect `lineage.dependencies` for upstream tasks and `lineage.fields` for column origins, join keys, filters and aggregations. For example, daily paid sales trace back to order amounts filtered by payment status. The preview validates references; it does not execute Spark or publish a schedule.

### Run the Order Example

Use Python 3.8–3.11 and a JDK compatible with Spark 3.5. The setup script creates a virtual environment and installs [the project dependencies](requirements.txt).

```bash
./scripts/setup_python.sh
source .venv/bin/activate
python -m warehouse.order_demo examples/uk_orders/project.json \
  --output "data/acceptance/orders-$(date +%s)"
```

The [synthetic UK orders](examples/uk_orders/events.jsonl) include a refund, a deletion and late updates. Each run needs a new output directory. Open its `validation.json` and check `"passed": true`. A mismatch exits with an error.

| Order date | Paid orders | Paid sales | Customer signup month |
| --- | ---: | ---: | --- |
| 2026-07-01 | 1 | £40.00 | 2026-02 |
| 2026-07-02 | 1 | £50.00 | 2026-03 |

The [daily sales model](metadata/models/uk_orders.json) and [cohort model](metadata/models/uk_order_cohorts.json) use the same order snapshot. The cohort model rejects duplicate user keys before joining, so a duplicated dimension row cannot inflate revenue. See the [example guide](examples/uk_orders/README.md) for output paths, time zones and test commands.

## Support Scope

The supported core is metadata, Spark CDC merge, declarative models, quality checks, lineage and order reconciliation. Spring Boot remains experimental. Doris is experimental until phase 3, then the supported Hadoop realtime serving layer. Kudu/Impala is deprecated and will be removed; its stale-write bug will not be fixed. Iceberg is the phase 3 Hadoop table format. On Databricks, phase 2 uses Lakeflow AUTO CDC sequenced by `STRUCT(ver, binlog_type)`, Unity Catalog, and Asset Bundles or Jobs; realtime uses Lakeflow streaming tables plus Databricks SQL and materialized views, with no extra engine. Hadoop Doris serving uses the experiment's sequence column and delete tombstones. ClickHouse is not planned. FineBI and DingTalk stay outside core support. AI modeling remains deferred. See the [three-phase roadmap](ROADMAP.md) and [ADRs](docs/adr/).

## Architecture

```mermaid
flowchart LR
    MySQL --> Maxwell --> Kafka
    MySQL -->|Snapshot| Bootstrap
    Bootstrap --> Raw
    Kafka --> Streaming[Spark Structured Streaming]
    Streaming --> Raw[Parquet event partitions]
    Raw --> Merge[PySpark merge] --> ODS[ODS snapshot]
    ODS --> Layers[Hive / Spark SQL layers] --> ADS[ADS]
    ODS --> Models[JSON models]
    Events[Catalog event table] --> Delta[Delta merge] --> Models
    Models --> Metrics[Validated metrics]
    Streaming --> Kudu --> Impala
    Kafka -->|Optional Routine Load| Doris
```

| Component | What runs today | Boundary |
| --- | --- | --- |
| CDC and snapshots | Maxwell, Kafka, Spark Structured Streaming, Parquet on HDFS or local disk | MySQL 8.0 InnoDB snapshot positioning is opt-in |
| Batch warehouse | Existing DIM, DWD, DWS, DWT and ADS SQL jobs | The model SDK does not replace the daily SQL pipeline |
| Model SDK | Dimension joins, DWD checks, DWS and ADS aggregation, field lineage | Current-snapshot joins; generated dependencies are not automatically deployed |
| Delta Lake | Catalog-backed merge with a caller-owned Spark session | Tested on local open-source Delta, not a Databricks workspace. Phase 2 Databricks CDC uses Lakeflow AUTO CDC, not this helper as the product path |
| Realtime | Kudu/Impala today; Doris lab | Kudu/Impala is deprecated and will be removed. Doris is experimental until phase 3, then the Hadoop realtime serving layer. Databricks realtime uses Lakeflow and Databricks SQL. See [ADR 0003](docs/adr/0003-realtime-serving.md) |
| Operations | Spring Boot, FreeMarker, MySQL, DolphinScheduler workflows and Linux systemd scripts | Clean-server production validation is pending |


## Python SDK

With an existing Delta-enabled Spark session, supply a catalog event table containing `db`, `table`, `dt` and `raw_json`. Use a **dedicated state table** per source. This example writes to the catalog; replace the example identifiers and dates before running.

```python
from warehouse.model import build_layers
from warehouse.sdk import TablePlan
from warehouse.storage.spark_backends import DeltaTables

plan = TablePlan.load("metadata/tables/trade.order_info.json")
backend = DeltaTables(spark, source="main.bronze.cdc_events", state="main.silver.order_state")
plan.run(backend, ["2026-07-01", "2026-07-02", "2026-07-03"])

layers = build_layers(backend.live(), "metadata/models/uk_orders.json")
layers["ads"].orderBy("dt").show()
```

Use `live()` for reporting. The state table retains deleted records to reject stale updates. The caller supplies complete inputs, manages the session and publishes the resulting DataFrames. See [Delta setup and limitations](examples/uk_orders/README.md#delta-lake).

## Core Merge Rule

1. Read the requested **event day** from `ods_binlog`. Identify affected **business dates** using the configured partition column.
2. Combine changes with the corresponding snapshot rows and deletion markers. Rank by primary key, then descending version and operation priority: delete > update > insert.
3. Publish the latest live rows. Retain deletion versions so late events cannot resurrect deleted records.

The Parquet path assumes stable keys and business dates, full-row events and a single writer. Directory swaps do not provide cross-partition transactions. Interrupted swaps are recovered by `warehouse/storage/partition_publish.py`; that recovery stays the interim safeguard until phase 3 replaces the swap with Iceberg `MERGE INTO`. Back up snapshots, hidden markers and checkpoints before changing partition conventions.

The daily gate allows a business day only when every Kafka partition's Spark checkpoint offset equals that partition's current end offset, and the business day has ended in `BUSINESS_TIMEZONE` (default `Europe/London`) plus the configured close delay. A quiet partition does not block the day once it is caught up. A partition that is behind blocks the day even if another partition has newer events. If a committed offset is below the partition's earliest retained offset, the gate fails closed and the recovery path is to re-bootstrap and reset the sink checkpoint. The sink keeps `failOnDataLoss=true`. Read the [cutover notes](examples/uk_orders/README.md#上线前注意) and [snapshot position guide](examples/uk_orders/README.md#mysql-位点模式) before enabling `--with-position`.

## Snapshot Integration Test

From the repo root, with local Docker Compose v2, PyMySQL, PyArrow and the Hadoop distribution
under `docker/hadoop/dist/hadoop` installed:

```bash
docker compose -f docker/docker-compose.yml build spark-streaming
python3 scripts/smoke_position.py
```

This creates a disposable Compose project with private volumes and random loopback ports.
It uses the default Maxwell topic, a fresh MySQL seed, Kafka, Spark Structured Streaming and HDFS.
The test commits an update and a new order between opening the snapshot and scanning rows.
A pre-snapshot delete at a higher version must not hide the new order. Expect two
`ODS matches MySQL` lines comparing ID, version and amount. It calls PySpark merge directly,
without the daily delay gate, Hive registration or scheduling. The script removes its own
containers and volumes on exit.

### Upgrading existing jobs

Local and server Parquet merges now require PySpark. Replace existing generated Hive or Spark SQL merge commands in MySQL and external schedulers with `MERGE_SOURCE=trade.order_info bash deploy/run_job.sh daily-merge` (substitute the actual source). For initial snapshots use `--initialize-ods` instead of the old bootstrap `--merge` flag. Kafka starts at `earliest` for new checkpoints; update old environment files explicitly. Never delete an existing checkpoint to change the default.

Read the [interrupted publication recovery procedure](docs/binlog_merge.md#recovery) before upgrading. The systemd daily service now runs layers after merge; avoid scheduling those same jobs twice.

## Local Docker Stack

Set up Python as above. Use a trusted development machine: the dev profile allows unauthenticated actions. Keep local credentials out of Git.

```bash
cp -n .env.example .env
./scripts/download_hadoop_hive.sh
./scripts/check_dependencies.sh --mode local
./scripts/dev_up.sh
./scripts/dev_check.sh
```

Open [Spring Boot Admin](http://localhost:8080/). The standard stack uses [HDFS](http://localhost:9870/) and HiveServer2 at `jdbc:hive2://localhost:10000/default`. Realtime clusters are separate.

| Admin route | Operations |
| --- | --- |
| `/onboarding`, `/replay` | Register source tables, initialize and replay snapshots |
| `/tasks`, `/table-ops` | Inspect executions, backfill partitions and reconcile tables |
| `/monitors`, `/rules` | Check freshness, schema changes, special values and sensitive fields |
| `/logs` | Inspect service logs, Kafka and container status |
| `/realtime`, `/realtime/doris` | Inspect Kudu/Impala or preview, publish and monitor configured Doris loads |

```bash
# Writes test data and checks the local warehouse chain.
./scripts/verify_end_to_end.sh

# Stop the standard stack when finished.
./scripts/dev_down.sh
```

### Optional Realtime Services

- [Doris lab and admin integration](realtime/doris/README.md): isolated Kafka, Routine Load, replay checks and DBeaver connection details. Set `DORIS_TABLES` and `DORIS_TOPIC` to enable configured sources in the admin console.
- [Kudu and Impala](docs/realtime_kudu_impala.md): local cluster, bootstrap and query instructions. Verify cross-batch behavior before using this writer for mutable records.

## Operations

The following examples use sample dates. Choose dates with available input partitions.

```bash
# local/production use the same job entrypoints; only env values differ
bash deploy/run_job.sh spark-streaming
bash deploy/run_job.sh realtime-streaming
bash deploy/run_job.sh daily-merge 2026-07-06
bash deploy/run_job.sh layers 2026-07-06
bash deploy/run_job.sh monitors 2026-07-06

# production env file
bash deploy/run_job.sh --env-file deploy/prod/jobs.env daily-merge 2026-07-06
```

<details>
<summary>Onboarding, scheduling, monitoring and table maintenance</summary>

Generate onboarding artifacts (add `--bootstrap --merge-bootstrap` for first-time snapshot initialization):

```bash
python3 scripts/onboard_table.py metadata/dba/basiccomment.avatar_commentbatchsource.json id ver ctime
```

Production onboarding uses `SOURCE_MYSQL_MODE=direct` plus
`SOURCE_MYSQL_HOST/PORT/USER/PASSWORD`. Local development can leave the host
empty and use the Docker MySQL container.

Publish DolphinScheduler workflow in local audit mode:

```bash
python3 scripts/publish_dolphinscheduler.py
```

Run monitor suite:

```bash
python3 monitors/run_monitor_suite.py --biz-dt YYYY-MM-DD --lake-root hdfs://localhost:8020/warehouse
```

Alert channel smoke:

```bash
ALERT_CHANNELS=file,stdout python3 scripts/send_test_alert.py
```

Admin auth and alert config:

```text
AUTH_USERS=admin:<pass>:ADMIN,ops:<pass>:OPERATOR,viewer:<pass>:VIEWER
COOKIE_SECURE=true
ALERT_CHANNELS=file,email,dingtalk
```

Table-level operations are also available from CLI:

```bash
scripts/table_ops.sh --dry-run backfill basiccomment avatar_commentbatchsource 2026-07-06 2026-07-07
scripts/table_ops.sh check-lineage basiccomment avatar_commentbatchsource 2026-07-07 ods_basiccomment_avatar_commentbatchsource_dic
scripts/table_ops.sh consistency basiccomment avatar_commentbatchsource 2026-07-07 ods_basiccomment_avatar_commentbatchsource_dic ctime
scripts/table_ops.sh backfill basiccomment avatar_commentbatchsource 2026-07-06 2026-07-07
scripts/table_ops.sh onboarding-verify basiccomment avatar_commentbatchsource 2026-07-07 ods_basiccomment_avatar_commentbatchsource_dic
```

</details>

## Server Deployment

Linux services run under systemd without Kubernetes. Supply existing MySQL, Kafka, HDFS and Hive endpoints. Start with a dry run, then follow the [server installation guide](deploy/server/README.md) and [production checklist](docs/production_checklist.md).

```bash
deploy/server/install.sh --dry-run

# After installation and configuration on the target server:
sudo /opt/cdc-warehouse-platform/deploy/server/control.sh preflight
sudo /opt/cdc-warehouse-platform/deploy/server/control.sh start
sudo /opt/cdc-warehouse-platform/deploy/server/control.sh health
```

## Tests and Documentation

```bash
./scripts/test.sh
mvn -f platform/springboot-admin/pom.xml test
python3 scripts/validate_deployment_config.py
```

Spark and Delta acceptance suites are opt-in locally. CI runs Spark order acceptance on Python 3.11. The default unit tests do not start Docker or validate a production cluster. HDFS SIGKILL recovery is a separate opt-in script: [Binlog merge](docs/binlog_merge.md#hdfs-sigkill-acceptance).

- [Docker runbook](docs/docker_runbook.md) · [Deployment profiles](docs/deployment_profiles.md) · [Spring Boot and MySQL](docs/springboot_mysql.md) · [排查手册](docs/troubleshooting_zh.md)
- [Architecture](docs/architecture.md) · [Binlog merge](docs/binlog_merge.md) · [Warehouse layers](docs/warehouse_layers.md) · [Glossary / 术语表](docs/glossary.md) · [ADRs](docs/adr/)
- [Metric definitions](docs/metrics.md) · [FineBI mapping](docs/finebi_mapping.md) · [代码导读](docs/code_walkthrough_zh.md)
