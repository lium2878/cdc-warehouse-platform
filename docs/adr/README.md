# Architecture decisions

Keep this set small: three to five ADRs in total.

中文摘要：这里只保留少量架构决定，并标明每项决定适用的路线图阶段、后端和关联模块。

Phases match [ROADMAP.md](../../ROADMAP.md): 第一期 / 第二期 / 第三期. Related modules are repository paths verified on `main`.

| Number | Title | Status | Summary | Phases | Backend | Related modules / 关联模块 |
| --- | --- | --- | --- | --- | --- | --- |
| [0001](0001-scope-and-supported-platforms.md) | Scope and supported platforms | accepted | Support Databricks and Hadoop only. Kudu/Impala is deprecated. Doris becomes the Hadoop realtime layer in phase 3. | 第一期 / 第二期 / 第三期 | both | `metadata/`, `warehouse/metadata_loader.py`, `warehouse/model.py`, `warehouse/sdk.py`, `ingestion/`, `streaming/offline_sink/`, `warehouse/jobs/pyspark_ods_merge.py`, `warehouse/sql/`, `warehouse/storage/`, `warehouse/scheduler/dolphinscheduler/`, `docker/`, `platform/springboot-admin/`, `realtime/doris/`, `realtime/kudu/`, `realtime/impala/`, `streaming/realtime_sink/`, `docs/finebi_mapping.md`, `monitors/notifier.py` |
| [0002](0002-merge-strategy.md) | Hadoop tombstone merge vs Databricks AUTO CDC | accepted | Hadoop keeps this repository's tombstone merge. Databricks uses Lakeflow AUTO CDC sequenced by `STRUCT(ver, binlog_type)`. Tombstone retention must cover the allowed late-arrival and replay window. | 第一期 / 第二期 / 第三期 | both | `warehouse/jobs/pyspark_ods_merge.py`, `warehouse/spark_runtime/cdc.py`, `warehouse/storage/partition_publish.py`, `warehouse/storage/spark_backends.py`, `scripts/spark_sql_ods_merge_daily.py`, `deploy/run_job.sh` |
| [0003](0003-realtime-serving.md) | Realtime serving: Lakeflow on Databricks, Doris on Hadoop | accepted | Databricks realtime queries add no extra engine. Hadoop phase 3 uses Doris sequence columns and delete tombstones. Business queries read a view that hides deleted rows. | 第二期 / 第三期 | both | `realtime/doris/`, `realtime/doris/adapter.py`, `realtime/doris/orders.sql`, `realtime/doris/README.md`, `scripts/smoke_doris.py`, `docker/docker-compose.doris.yml`, `realtime/kudu/`, `realtime/kudu/kudu_client.py`, `realtime/impala/`, `streaming/realtime_sink/`, `streaming/realtime_sink/pyspark_kafka_to_kudu.py`, `docker/docker-compose.kudu.yml` |

中文对照：

- 0001：只支持 Databricks 与 Hadoop 两条路径；Kudu/Impala 弃用，Doris 在第三期成为 Hadoop 实时查询层。当前仓库没有 Databricks 适配目录。
- 0002：Hadoop 继续用本仓库的墓碑合并；Databricks 用 Lakeflow AUTO CDC，按 STRUCT(ver, binlog_type) 排序，删除标记保留期必须覆盖允许的迟到和重放窗口。当前仓库没有 Lakeflow 管道生成器。
- 0003：Databricks 实时查询不另外部署引擎；Hadoop 第三期用 Doris 的 Sequence Column 和删除墓碑，业务查询走过滤已删除行的视图。当前仓库没有 Databricks 实时查询模块。

Copy [template.md](template.md) for a new decision.
