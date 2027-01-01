# Configuration reference / 配置参数参考

This document lists configuration that **current `main` actually reads**. Values come from code, deploy scripts, Compose files, Spring YAML, and user-edited metadata JSON. Example files are listed only when something loads them.

本文只记录 **当前 `main` 分支代码实际读取** 的配置。取值以代码、部署脚本、Compose、Spring YAML 和用户可改的元数据 JSON 为准。示例文件仅在确有读取方时列出。

**Pending change / 即将变更：** [PR #4](https://github.com/lium2878/cdc-warehouse-platform/pull/4) is still open. Kafka gating and business-timezone parameters on this page follow the version already merged to `main`. After PR #4 merges, those parameters will change, including `BUSINESS_TIMEZONE`, Kafka bootstrap/topic/checkpoint wiring, and `DELAY_GATE_WAIT_SECONDS`. This page will be updated to the final merged values at that time.

**待合并说明：** [PR #4](https://github.com/lium2878/cdc-warehouse-platform/pull/4) 尚未合并。本页的 Kafka 门禁和时区参数按已经合入 `main` 的版本编写。PR #4 合并后，这些参数会变化，包括 `BUSINESS_TIMEZONE`、Kafka bootstrap/topic/checkpoint 传递，以及 `DELAY_GATE_WAIT_SECONDS`。届时再按最终合入值更新本页。

**Order amounts / 订单金额：** current `main` records `trade.order_info.pay_amount` as `decimal(18,2)` in [`metadata/tables/trade.order_info.json`](../metadata/tables/trade.order_info.json) and [`metadata/dba/trade.order_info.json`](../metadata/dba/trade.order_info.json). Existing DOUBLE partitions must be rebuilt from the source MySQL snapshot and CDC replay. Do not mix old DOUBLE files with new DECIMAL writes in the same lake. Follow [order decimal migration](order_decimal_migration.md).

**订单金额：** 当前 `main` 在表元数据和 DBA 元数据中把 `trade.order_info.pay_amount` 记为 `decimal(18,2)`。已有 DOUBLE 分区必须回源，用 MySQL 快照和后续 CDC 重建。不要在同一湖目录里把旧 DOUBLE 文件和新 DECIMAL 写入混在一起。步骤见 [订单金额升级与回退](order_decimal_migration.md)。

Secrets must never be committed. Example files use placeholders such as `<change-me>`. This page never records real secret values.

密钥不得入库。示例文件使用 `<change-me>` 这类占位符。本文不记录任何真实密钥。

## How to read this page / 阅读说明

| Column / 列 | Meaning / 含义 |
| --- | --- |
| Defined / 定义位置 | Example env files, Compose, YAML, or JSON that declare the name |
| Read / 读取位置 | Code or scripts that load the value |
| Default / 默认值 | Fallback used when the name is unset. `none` means the reader requires a value or treats empty as empty |
| Format / 格式 | Allowed values or shape |
| Required / 必填 | `yes` if a production preflight or job entrypoint fails without it; otherwise `no` |
| Sensitive / 敏感 | `yes` for passwords, tokens, webhook URLs, and similar secrets |

Local Docker copies [`.env.example`](../.env.example) to `.env`. Server installs copy [`deploy/server/admin.env.example`](../deploy/server/admin.env.example) and [`deploy/server/jobs.env.example`](../deploy/server/jobs.env.example). Manual production helpers use [`deploy/prod/admin.env.example`](../deploy/prod/admin.env.example) and [`deploy/prod/jobs.env.example`](../deploy/prod/jobs.env.example). Jobs load an env file through [`deploy/run_job.sh`](../deploy/run_job.sh).

本地 Docker 将 `.env.example` 复制为 `.env`。服务器安装复制 `deploy/server/*.env.example`。手工生产辅助脚本使用 `deploy/prod/*.env.example`。作业通过 `deploy/run_job.sh` 加载 env 文件。

`configs/loader.py` selects `configs/app-{ENVIRONMENT}.yaml` and substitutes `${VAR}` / `${VAR:-default}`. Only `delay_gate`, `dolphinscheduler`, and `alerts` from those YAML files are consumed. See [Inconsistencies](#inconsistencies--不一致项).

---

## CDC ingestion / CDC 接入

Maxwell itself is configured by [`docker/maxwell/config.properties`](../docker/maxwell/config.properties), not by `.env`. Bootstrap and onboarding read the source MySQL variables below.

Maxwell 本身由 `docker/maxwell/config.properties` 配置，不读取 `.env`。全量引导和接入读取下列源库变量。

| Name | Defined | Read | Default | Format | Required | Sensitive | 中文 | English |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `SOURCE_MYSQL_MODE` | `.env.example`, `deploy/server/jobs.env.example`, `deploy/prod/jobs.env.example`, Compose admin `direct` | `scripts/bootstrap_mysql_table.py`, `ingestion/bootstrap/mysql_bootstrap.py`, `deploy/server/preflight.sh` | `auto` in bootstrap CLI; preflight treats unset as `direct` | `auto`, `direct`, `docker` | Production: must be `direct` | No | 源库连接方式。`auto` 在设置了 host 时走直连，否则走本地 Docker MySQL。 | How bootstrap reaches source MySQL. `auto` uses direct mode when a host is set, otherwise the local Docker MySQL container. |
| `SOURCE_MYSQL_HOST` | same env examples; Compose admin `mysql` | `mysql_bootstrap.py`, `bootstrap_mysql_table.py`, preflight | empty; direct mode then uses `127.0.0.1` | hostname | Production preflight: yes | No | 源 MySQL 主机。本地 Docker 可留空。 | Source MySQL host. Leave empty for local Docker mode. |
| `SOURCE_MYSQL_PORT` | same env examples; Compose admin `3306` | same bootstrap readers | `3306` | TCP port | No | No | 源 MySQL 端口。 | Source MySQL port. |
| `SOURCE_MYSQL_USER` | same env examples; Compose admin `root` | same bootstrap readers, preflight | `MYSQL_USER`, then `root` | MySQL user name | Production preflight: yes | No | 源库读取账号。 | Source MySQL user used for snapshots. |
| `SOURCE_MYSQL_PASSWORD` | same env examples | same bootstrap readers, preflight | `MYSQL_ROOT_PASSWORD`, then `MYSQL_PASSWORD`, then `root` | secret string | Production preflight: yes | Yes | 源库密码。 | Source MySQL password. |
| `SOURCE_MYSQL_CONNECT_TIMEOUT` | not in example files | `ingestion/bootstrap/mysql_bootstrap.py` | `10` | integer seconds | No | No | 直连源库的连接超时秒数。 | Direct-connect timeout in seconds. |
| `SOURCE_MYSQL_READ_TIMEOUT` | not in example files | `ingestion/bootstrap/mysql_bootstrap.py` | `300` | integer seconds | No | No | 直连源库的读超时秒数。 | Direct-connect read timeout in seconds. |
| `MYSQL_SNAPSHOT_WITH_POSITION` | not in example files | `scripts/bootstrap_mysql_table.py` | unset, equivalent to off | `1` enables `--with-position` | No | No | 设为 `1` 时，全量快照短暂锁表并记录 MySQL 8.0 InnoDB 位点。 | Set to `1` to take a brief table lock and record a MySQL 8.0 InnoDB snapshot position. |
| `MYSQL_ROOT_PASSWORD` | `.env.example`; Compose mysql/admin | Compose MySQL, Compose admin datasource and `SOURCE_MYSQL_PASSWORD`, bootstrap password fallback | Compose: `root` | secret string | Local Docker: yes for MySQL container | Yes | 本地 MySQL root 密码，同时作为管理库和源库引导的回退密码。 | Local MySQL root password; also the Compose admin datasource password and a bootstrap fallback. |
| `MYSQL_USER` | `.env.example`; Compose admin datasource | Compose `SPRING_DATASOURCE_USERNAME`, bootstrap user fallback, `platform/springboot-admin/init_mysql.sh` | `root` | MySQL user name | No | No | 本地管理库用户名，也是源库用户的回退值。Compose 的 MySQL 服务本身不读取该变量。 | Local admin DB user and bootstrap user fallback. The Compose MySQL service itself does not read this name. |
| `MYSQL_PASSWORD` | `.env.example` | bootstrap password fallback, `init_mysql.sh` | bootstrap: `root`; init script: `root` | secret string | No | Yes | 管理库初始化脚本密码，以及源库引导的最后回退密码。Compose 管理端实际使用 `MYSQL_ROOT_PASSWORD`。 | Password for `init_mysql.sh` and the last bootstrap fallback. Compose admin uses `MYSQL_ROOT_PASSWORD` instead. |
| `MYSQL_DATABASE` | `.env.example`; Compose mysql/admin | Compose MySQL init database and admin JDBC URL | `cdc_warehouse_admin` | database name | No | No | 本地管理库名。 | Local admin database name. |
| `MYSQL_HOST` | not in example files | `platform/springboot-admin/init_mysql.sh` | `127.0.0.1` | hostname | No | No | 管理库初始化脚本使用的主机。 | Host used by the admin schema init script. |
| `MYSQL_PORT` | not in example files | `init_mysql.sh` | `3306` | TCP port | No | No | 管理库初始化脚本使用的端口。 | Port used by the admin schema init script. |
| `DLQ_ROOT` | not in example files | `streaming/common/binlog_parser.py` | `data/dead_letter` | local directory | No | No | 无法解析的 Maxwell 行写入的本地死信目录。 | Local dead-letter directory for unparseable Maxwell lines. |

Maxwell file keys that the container reads from `docker/maxwell/config.properties`:

| Key | Value in repo | 中文 | English |
| --- | --- | --- | --- |
| `host` / `port` | `mysql` / `3306` | Maxwell 连接的 MySQL。 | MySQL endpoint Maxwell connects to. |
| `user` / `password` | `maxwell` / local lab password | Maxwell 复制账号。这是本地实验配置，不是 `.env` 中的 `MAXWELL_*`。 | Maxwell replication account. This is lab config, not the unused `.env` `MAXWELL_*` names. |
| `kafka.bootstrap.servers` | `kafka:9092` | Maxwell 写入的 Kafka。 | Kafka bootstrap used by Maxwell. |
| `kafka_topic` | `cdc.incremental.binlog` | Maxwell 输出 topic。 | Maxwell output topic. |
| `filter` | include the three sample tables | 只采集已接入的样例表。 | Captures only the sample tables. |

---

## Kafka

| Name | Defined | Read | Default | Format | Required | Sensitive | 中文 | English |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | `.env.example`, both jobs examples, both admin examples; Compose spark-streaming hardcodes `kafka:9092` | `deploy/run_job.sh` spark-streaming and realtime-streaming, `deploy/server/healthcheck.sh`, `deploy/server/refresh_ops_snapshot_server.sh`, preflight | none in `run_job.sh` | `host:port` or comma-separated list | Spark streaming jobs and production preflight: yes | No | Spark 消费和运维探测使用的 Kafka 地址。Compose 流任务写死为 `kafka:9092`，不读取宿主机该变量。 | Kafka bootstrap for Spark consumers and ops probes. The Compose streaming service hardcodes `kafka:9092` and does not read the host variable. |
| `KAFKA_TOPIC` | `.env.example`, jobs/admin examples, Compose kafka-init and spark-streaming | `deploy/run_job.sh`, Compose topic create, preflight | `cdc.incremental.binlog` | topic name | Production preflight: yes | No | CDC 增量 topic。 | CDC incremental topic. |

Compose also sets broker/runtime variables that the Kafka, ZooKeeper, and Doris-lab Kafka images read. These are fixed in the Compose files; they are not loaded from `.env`.

Compose 还为 Kafka、ZooKeeper 和 Doris 实验 Kafka 镜像设置了固定运行参数，这些值不从 `.env` 读取。

| Name | File | Value | 中文 | English |
| --- | --- | --- | --- | --- |
| `KAFKA_BROKER_ID` | `docker/docker-compose.yml` | `1` | 本地单 broker ID。 | Local single-broker ID. |
| `KAFKA_ZOOKEEPER_CONNECT` | `docker/docker-compose.yml` | `zookeeper:2181` | 本地 Kafka 使用的 ZooKeeper。 | ZooKeeper address for local Kafka. |
| `KAFKA_LISTENERS` / `KAFKA_ADVERTISED_LISTENERS` / `KAFKA_LISTENER_SECURITY_PROTOCOL_MAP` / `KAFKA_INTER_BROKER_LISTENER_NAME` | `docker/docker-compose.yml` | PLAINTEXT `9092` in-network, `19092` on host | 本地监听与广播地址。 | Local listeners and advertised addresses. |
| `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR` / `KAFKA_TRANSACTION_STATE_LOG_*` / `KAFKA_AUTO_CREATE_TOPICS_ENABLE` | `docker/docker-compose.yml` | `1` / `true` | 单节点副本与自动建 topic。 | Single-node replication and auto topic creation. |
| `ZOOKEEPER_CLIENT_PORT` / `ZOOKEEPER_TICK_TIME` | `docker/docker-compose.yml` | `2181` / `2000` | ZooKeeper 客户端端口与 tick。 | ZooKeeper client port and tick time. |
| `CLUSTER_ID`, `KAFKA_NODE_ID`, `KAFKA_PROCESS_ROLES`, `KAFKA_CONTROLLER_*`, `KAFKA_LISTENERS`, `KAFKA_ADVERTISED_LISTENERS`, `KAFKA_HEAP_OPTS` | `docker/docker-compose.doris.yml` | KRaft lab values; host listener `127.0.0.1:29092` | Doris 实验用的独立 KRaft Kafka。 | Isolated KRaft Kafka for the Doris lab. |

On current `main`, the daily merge gate does **not** read Kafka offsets. It uses Parquet progress timestamps. PR #4 will change that.

当前 `main` 的日合并门禁 **不读取** Kafka offset，只看 Parquet 进度时间戳。PR #4 会改变这一点。

---

## Spark

| Name | Defined | Read | Default | Format | Required | Sensitive | 中文 | English |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `SPARK_MASTER` | `.env.example`, both jobs examples | `deploy/run_job.sh`, `monitors/run_monitor_suite.py`, preflight | `local[2]` | Spark master URL | Production preflight: yes | No | Spark 运行模式。 | Spark master URL. |
| `SPARK_KAFKA_PACKAGE` | `.env.example`, both jobs examples, Compose spark-streaming | `deploy/run_job.sh` | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1` | Maven coordinate | No | No | Structured Streaming 使用的 Kafka 包。 | Kafka package for Structured Streaming. |
| `SPARK_STREAMING_CHECKPOINT` | `.env.example`, both jobs examples, Compose spark-streaming | `deploy/run_job.sh` | `${LAKE_ROOT}/checkpoints/offline_sink` | HDFS or local path | No | No | 离线 Kafka→HDFS 作业的 checkpoint。已有 checkpoint 时不要靠改默认值来“重置”消费位置。 | Checkpoint for the offline Kafka-to-HDFS job. Do not delete an existing checkpoint to change starting offsets. |
| `SPARK_STARTING_OFFSETS` | `.env.example`, both jobs examples, Compose spark-streaming | `deploy/run_job.sh`; streaming CLIs accept `earliest` or `latest` | `earliest` | `earliest`, `latest` | No | No | 新 checkpoint 的起始 offset。 | Starting offsets for a new checkpoint. |
| `SPARK_MAX_OFFSETS_PER_TRIGGER` | `.env.example`, both jobs examples, Compose spark-streaming | `deploy/run_job.sh` | `1000` | positive integer | No | No | 离线流每批最大 offset 数。 | Max offsets per offline trigger. |
| `SPARK_STREAMING_INTERVAL_SECONDS` | `.env.example`, both jobs examples, Compose spark-streaming | `deploy/run_job.sh` | `5` | integer seconds | Jobs examples require the key to exist | No | 流作业触发间隔秒数。 | Streaming trigger interval in seconds. |
| `SPARK_BAD_RECORDS_PATH` | `.env.example`, both jobs examples, Compose spark-streaming | `deploy/run_job.sh` only if non-empty | empty | path | No | No | 坏记录输出路径。空值表示不传该参数。 | Bad-record output path. Empty means the flag is omitted. |
| `SPARK_SENSITIVE_RULES` | `.env.example`, both jobs examples | `deploy/run_job.sh` only if non-empty; streaming CLI default `metadata/rules/sensitive_columns.json` | job script: omit flag; Python CLI: that JSON path | file path | No | No | 敏感字段脱敏规则文件。Compose 流任务未传入该变量。 | Sensitive-column rule file. The Compose streaming service does not pass this variable. |
| `SPARK_SENSITIVE_ALERT_PATH` | `.env.example`, both jobs examples | `deploy/run_job.sh` only if non-empty | empty | path | No | No | 命中敏感字段时的告警输出路径。 | Output path for sensitive-field hits. |
| `SPARK_DFS_CLIENT_USE_DATANODE_HOSTNAME` | not in example files | `warehouse/spark_runtime/session.py` | `false` | Hadoop boolean string | No | No | Spark 访问 DataNode 时是否使用主机名。 | Whether Spark uses DataNode hostnames. |
| `PYSPARK_PYTHON` | CI sets it; not in env examples | `deploy/run_job.sh`, `scripts/run_e2e_hdfs_pipeline.sh`, `scripts/table_ops.sh` | first interpreter that can `import pyspark` | executable path | Daily merge/layers need some PySpark Python | No | 指定带 PySpark 的 Python。 | Python interpreter that provides PySpark. |
| `REALTIME_STREAMING_CHECKPOINT` | `.env.example`, both jobs examples | `deploy/run_job.sh` realtime-streaming, preflight when realtime is enabled | `${LAKE_ROOT}/checkpoints/realtime_kudu` | path | Required only if `REALTIME_STREAMING_ENABLED=true` | No | 实时 Kudu 流 checkpoint。 | Checkpoint for the realtime Kudu sink. |
| `REALTIME_MAX_OFFSETS_PER_TRIGGER` | `.env.example`, both jobs examples | `deploy/run_job.sh` realtime-streaming | `5000` | positive integer | No | No | 实时流每批最大 offset 数。 | Max offsets per realtime trigger. |
| `REALTIME_STREAMING_ENABLED` | `.env.example`, both jobs examples | `deploy/server/control.sh`, `healthcheck.sh`, `preflight.sh` | `false` | `true` / `false` | No | No | 是否启停并检查实时 Kudu 流服务。 | Whether server scripts start and check the realtime Kudu service. |
| `MERGE_SOURCE` | generated DS task JSON; not in env examples | `deploy/run_job.sh` daily-merge | empty, meaning all metadata tables | `database.table` | No | No | 只合并一张源表。DolphinScheduler 任务会设置该值。 | Merge only one source table. DolphinScheduler tasks set this. |
| `BIZ_DT` | `deploy/prod/jobs.env.example`; `configs/app-*.yaml` interpolates it | `deploy/run_job.sh`, merge/layers/monitor scripts, `monitors/run_monitor_suite.py` | daily merge/monitors: yesterday; layers: required argument if unset | `YYYY-MM-DD` | layers: yes if no CLI date | No | 业务日期。`run_job.sh` 的默认“昨天”按 `Asia/Shanghai` 计算。监控脚本未传日期时用本地 `date.today()`。 | Business date. `run_job.sh` computes yesterday in `Asia/Shanghai`. The monitor suite uses local `date.today()` when unset. |
| `DELAY_GATE_MAX_SECONDS` | `.env.example`, both jobs examples; `configs/app-prod.yaml` | `deploy/run_job.sh` daily-merge, `monitors/run_monitor_suite.py`; prod YAML for `check_delay_gate.py` | jobs/monitors: `1800`; `check_delay_gate.py` code fallback: `900`; `app-dev.yaml`: `900` | integer seconds | Jobs examples require the key | No | 进度时间戳允许落后的最大秒数。当前门禁比较的是进度文件时间，不是 Kafka offset。 | Maximum allowed progress age in seconds. The current gate uses progress timestamps, not Kafka offsets. |
| `PROGRESS_ROOT` | `.env.example`, jobs examples, Compose admin/spark | `deploy/run_job.sh`, bootstrap, monitors, prod YAML | jobs: `data/progress`; Compose: HDFS progress path | local or `hdfs://` path | Production preflight: yes | No | 各表增量进度文件目录。 | Directory of per-table incremental progress files. |
| `MERGE_AUDIT_ROOT` | `.env.example`, jobs examples; `application.yml` | `deploy/run_job.sh`, `MergeTaskStatusService` | `data/ops/merge_audit` | local directory | Jobs examples require the key | No | 合并审计 JSON 目录。 | Directory of merge audit JSON files. |
| `MERGE_BACKUP_ROOT` | `.env.example`, jobs examples | `deploy/run_job.sh` | `${LAKE_ROOT}/ods_backup` | path | Jobs examples require the key | No | 分区切换前的 ODS 备份目录。 | ODS backup root used before partition swaps. |
| `PROJECT_ROOT` | both jobs examples | `deploy/run_job.sh`, server job wrappers, ops refresh | repo root, or `/opt/cdc-warehouse-platform` in server scripts | directory | No | No | 作业工作目录。 | Working directory for jobs. |
| `ENVIRONMENT` | `.env.example`, both jobs examples, Compose spark-streaming | `configs/loader.py` | `dev` | `dev`, `prod`; `staging` only if `configs/app-staging.yaml` exists | Jobs examples require `prod` | No | 选择 `configs/app-{env}.yaml`。当前仓库只有 `dev` 和 `prod`。 | Selects `configs/app-{env}.yaml`. Only `dev` and `prod` files exist. |

Spark session timezone on `main` is hardcoded to `Asia/Shanghai` in `warehouse/spark_runtime/session.py`. Daily timers also use `Asia/Shanghai`. PR #4 will introduce `BUSINESS_TIMEZONE`.

当前 `main` 的 Spark 会话时区在 `session.py` 中写死为 `Asia/Shanghai`，日调度定时器也使用该时区。PR #4 将引入 `BUSINESS_TIMEZONE`。

### Sensitive-column JSON / 敏感字段 JSON

[`metadata/rules/sensitive_columns.json`](../metadata/rules/sensitive_columns.json) is loaded by the offline sink and by `realtime/doris/adapter.py`.

| Field | Format | Required | 中文 | English |
| --- | --- | --- | --- | --- |
| `default_action` | `md5` or `default` | No; masker falls back to `md5` | 列规则未写 action 时的默认动作。 | Default action when a column rule omits `action`. |
| `columns.<name>.action` | `md5`, `default` | No | 对该列的脱敏方式。 | Masking action for that column. |
| `columns.<name>.default_value` | string | Required when action is `default` | 替换后的默认值。 | Replacement value for the `default` action. |

Doris publication drops any column listed in `columns`.

Doris 发布会去掉 `columns` 中列出的字段。

---

## HDFS / Hive

| Name | Defined | Read | Default | Format | Required | Sensitive | 中文 | English |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `LAKE_ROOT` | `.env.example`, jobs/admin examples, Compose admin/spark | `deploy/run_job.sh`, bootstrap, monitors, preflight | jobs: `hdfs://localhost:8020/warehouse`; monitors: `data/lake`; bootstrap: `hdfs://localhost:8020/warehouse` | `hdfs://` URI or local path | Spark streaming and production preflight: yes | No | 湖仓根路径，其下有 `ods_binlog`、`ods` 等层。 | Lake root that holds `ods_binlog`, `ods`, and later layers. |
| `WAREHOUSE_HDFS_ROOT` | `.env.example`, jobs/admin examples; `configs/app-prod.yaml` | `deploy/server/healthcheck.sh`, `deploy/server/prod_smoke.sh`, prod YAML `storage.warehouse_root` | smoke fallback: `LAKE_ROOT` | `hdfs://` URI | No for jobs; healthcheck uses it when `hdfs` exists | No | 健康检查列出的 HDFS 仓库路径。作业主路径仍是 `LAKE_ROOT`。 | HDFS path listed by health checks. Jobs still use `LAKE_ROOT` as the lake root. |
| `WEBHDFS_ENDPOINT` | `.env.example`, jobs/admin examples, Compose | `warehouse/storage/hdfs_web.py`, preflight, prod YAML | `http://{namenode-host}:9870` | HTTP URL | Production preflight: yes | No | WebHDFS 入口，供 Python 读写 HDFS。 | WebHDFS endpoint used by the Python HDFS client. |
| `WEBHDFS_USER` | `.env.example`, jobs/admin examples, Compose admin `root` | `hdfs_web.py`, preflight, prod YAML | `root` | HDFS user name | Production preflight: yes | No | WebHDFS 用户名。`.env.example` 写的是 `hdfs`，代码默认是 `root`。 | WebHDFS user name. `.env.example` sets `hdfs`; the code default is `root`. |
| `WEBHDFS_DATANODE_PORT` | not in example files | `warehouse/storage/hdfs_web.py` | DataNode URL port, else `9864` | TCP port | No | No | WebHDFS 重定向到 DataNode 时使用的端口。 | Port used when WebHDFS redirects to a DataNode. |
| `HIVE_JDBC_URL` | `.env.example`, admin examples, Compose admin | `application.yml`, `HiveQueryService`, healthcheck, table ops, prod smoke | `jdbc:hive2://localhost:10000/default` | Hive JDBC URL | Production preflight: yes | No | 管理端和巡检使用的 HiveServer2 地址。 | HiveServer2 JDBC URL for admin and probes. |
| `HIVE_USER` | `application.yml`, Compose admin | `HiveQueryService` | `root` | Hive user | No | No | Hive JDBC 用户。 | Hive JDBC user. |
| `HIVE_PASSWORD` | `application.yml`, Compose admin empty | `HiveQueryService` | empty | secret string | No | Yes | Hive JDBC 密码。 | Hive JDBC password. |
| `HDFS_WAREHOUSE_PATH` | not in example files | `deploy/server/refresh_ops_snapshot_server.sh` | `/warehouse` | HDFS path | No | No | 服务器运维快照列出的 HDFS 路径。 | HDFS path listed by the server ops snapshot. |

Compose HDFS/Hive services in [`docker/docker-compose.hive.yml`](../docker/docker-compose.hive.yml) set image runtime variables `TZ`, `JAVA_TOOL_OPTIONS`, `JAVA_HOME`, `HADOOP_HOME`, `HADOOP_CONF_DIR`, `HIVE_HOME`, `HIVE_CONF_DIR`, and `PATH`. Those values are fixed for the local lab.

`docker/docker-compose.hive.yml` 为本地 HDFS/Hive 容器设置了固定的 `TZ`、`JAVA_TOOL_OPTIONS`、`HADOOP_*`、`HIVE_*` 和 `PATH`。

### Table metadata JSON / 表元数据 JSON

User-configured files: [`metadata/tables/*.json`](../metadata/tables/). Loader: [`warehouse/metadata_loader.py`](../warehouse/metadata_loader.py). Identifiers must match `[a-zA-Z_][a-zA-Z_0-9]*`.

用户配置文件为 `metadata/tables/*.json`，由 `warehouse/metadata_loader.py` 校验。

| Field | Required | Format | 中文 | English |
| --- | --- | --- | --- | --- |
| `source_database` | Yes | identifier | 源库名。 | Source database name. |
| `source_table` | Yes | identifier | 源表名。 | Source table name. |
| `primary_keys` | Yes | non-empty list of column names; distinct from each other and from `version_column` | 合并主键。 | Merge primary keys. |
| `version_column` | Yes | column name; Doris requires integer type | 版本列，用于保留最新行并拒绝过期更新。 | Version column used to keep the latest row and reject stale updates. |
| `partition_column` | Yes | column name; first 10 characters become `dt` | 业务日期列。 | Business-date column. |
| `columns` | Yes | non-empty list of `{name, type}` | 列定义。`name` 不可重复，且不能是 `dt`、`rn`、`binlog_type`。 | Column list. Names must be unique and must not be `dt`, `rn`, or `binlog_type`. |
| `columns[].name` | Yes | identifier | 列名。 | Column name. |
| `columns[].type` | Yes | non-empty string; Doris maps `int`, `bigint`, `string`, `double`, `float`, `boolean`, `decimal(18,2)`, `date`, `timestamp`, `datetime`. Sample order metadata uses `pay_amount` = `decimal(18,2)` | 列类型。仓内合并按该类型转换。样例订单表的 `pay_amount` 为 `decimal(18,2)`。旧 DOUBLE 分区须按 [迁移说明](order_decimal_migration.md) 回源重建，不能混写。 | Column type. Warehouse merge casts with this type. The sample order table stores `pay_amount` as `decimal(18,2)`. Rebuild old DOUBLE partitions from source as described in the [migration notes](order_decimal_migration.md); do not mix the two layouts. |
| `ods_binlog_table` | Generated by onboarding; used by DDL/replay | identifier | ODS binlog 表名。校验器不把它列为必填，但 DDL 生成会读取。 | ODS binlog table name. The validator does not require it, but DDL generation reads it. |
| `ods_table` | Generated by onboarding; used by DDL | identifier | ODS 快照表名。 | ODS snapshot table name. |

DBA input files [`metadata/dba/*.json`](../metadata/dba/) supply `source_database`, `source_table`, and `columns`. [`scripts/onboard_table.py`](../scripts/onboard_table.py) adds keys, version, partition, and ODS names.

`metadata/dba/*.json` 提供库、表和列。`scripts/onboard_table.py` 再补主键、版本列、分区列和 ODS 表名。

---

## Doris

Doris is experimental. Admin enables sources only when `DORIS_TABLES` is set. The adapter reads the remaining `DORIS_*` variables.

Doris 仍是实验能力。只有设置了 `DORIS_TABLES` 时，管理端才会启用对应源表。适配器读取其余 `DORIS_*` 变量。

| Name | Defined | Read | Default | Format | Required | Sensitive | 中文 | English |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `DORIS_TABLES` | `.env.example`, Compose admin | `DorisService` | empty | comma-separated `database.table` | No; empty disables admin Doris actions | No | 管理端允许操作的源表名单。 | Allowlist of sources the admin console may operate. |
| `DORIS_TOPIC` | `.env.example`, Compose admin | `realtime/doris/adapter.py` | empty | Kafka topic; adapter requires a non-empty valid topic | Yes to publish/load | No | Routine Load 使用的 Maxwell topic。 | Maxwell topic used by Routine Load. |
| `DORIS_BROKERS` | `.env.example`, Compose admin | adapter | `kafka:9092` | comma-separated `host:port` | No | No | Doris 访问的 Kafka broker。 | Kafka brokers reached by Doris. |
| `DORIS_HOST` | `.env.example`, Compose admin | adapter | adapter: `127.0.0.1`; Compose: `host.docker.internal` | hostname | No | No | Doris FE MySQL 协议主机。 | Doris FE host for the MySQL protocol. |
| `DORIS_PORT` | `.env.example`, Compose admin | adapter | `19030` | TCP port | No | No | Doris FE 查询端口。Compose 实验把容器 `9030` 映射到宿主机 `19030`。 | Doris FE query port. The lab maps container `9030` to host `19030`. |
| `DORIS_DATABASE` | `.env.example`, Compose admin | adapter | `cdc_realtime` | identifier | No | No | Doris 目标库。 | Target Doris database. |
| `DORIS_REPLICAS` | `.env.example`, Compose admin | adapter | `1` | integer `1`–`32767` | No | No | 建表副本数。 | Table replication factor. |
| `DORIS_USER` | `.env.example`, Compose admin | adapter | `root` | user name | No | No | Doris 用户。 | Doris user. |
| `DORIS_PASSWORD` | `.env.example`, Compose admin | adapter | empty | secret string | No | Yes | Doris 密码。本地实验默认为空。 | Doris password. The local lab default is empty. |

[`docker/docker-compose.doris.yml`](../docker/docker-compose.doris.yml) starts Kafka and `apache/doris:all-in-one-4.1.3`. The Doris service block has no extra application environment variables.

---

## Scheduler / 调度

| Name | Defined | Read | Default | Format | Required | Sensitive | 中文 | English |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `DS_ENDPOINT` | `.env.example`, jobs/admin examples; interpolated only in `configs/app-prod.yaml` | `scripts/publish_dolphinscheduler.py` through `load_config()` when `ENVIRONMENT=prod` | publisher fallback `http://localhost:12345/dolphinscheduler`; `app-dev.yaml` hardcodes the local URL | URL | No | No | DolphinScheduler API 地址。开发 YAML 不读取该环境变量。 | DolphinScheduler API URL. The development YAML ignores this environment variable. |
| `DS_TOKEN` | same examples; prod YAML only | same publisher path | empty | secret token; client sends it as `sessionId` cookie | Live publish needs a session | Yes | DS 会话令牌。开发配置把 token 留空，live 模式改用 YAML 用户名密码登录。 | DS session token. Dev config leaves the token empty and live mode logs in with YAML username/password. |
| `BIZ_DT` | see Spark | daily merge, layers, monitors, DS global param `biz_dt` | see Spark | `YYYY-MM-DD` | layers: yes | No | 调度传入的业务日期。 | Business date passed by the scheduler. |
| `JOBS_ENV_FILE` | not in example files | `deploy/server/control.sh` | `/etc/cdc-warehouse/jobs.env` | file path | No | No | `control.sh` 加载的 jobs env 路径。 | Jobs env file loaded by `control.sh`. |
| `OPS_REFRESH_INTERVAL_SECONDS` | not in example files | `deploy/server/run_ops_refresh_loop.sh` | `5` | integer seconds | No | No | 服务器运维快照刷新间隔。Compose 的 ops-refresh 循环写死 `sleep 5`。 | Server ops snapshot interval. The Compose loop hardcodes `sleep 5`. |

`configs/app-dev.yaml` and `configs/app-prod.yaml` also define DolphinScheduler `audit_mode`, `audit_dir`, and, in dev only, `username` / `password`. The publisher reads those YAML keys. They are not environment variables. Dev live login uses the YAML account; do not reuse lab defaults in production.

开发/生产 YAML 还定义了 DS 的 `audit_mode`、`audit_dir`，以及仅开发文件中的用户名和密码。发布脚本读取这些 YAML 键，它们不是环境变量。生产环境不要沿用实验默认账号。

Compose DolphinScheduler sets `MASTER_MAX_SYSTEM_MEMORY_USAGE_PERCENTAGE=1.0`, `MASTER_MAX_CPU_LOAD_AVG=-1`, and `MASTER_MAX_RESCUED_MEMORY=-1` for the standalone image.

仓库内工作流 JSON [`warehouse/scheduler/dolphinscheduler/warehouse_daily_process.json`](../warehouse/scheduler/dolphinscheduler/warehouse_daily_process.json) 的 `schedule` 为 `0 30 2 * * ?`。systemd 日合并定时器 [`deploy/server/cdc-daily-merge.timer`](../deploy/server/cdc-daily-merge.timer) 使用 `OnCalendar=*-*-* 02:30:00 Asia/Shanghai`。

---

## Admin / 管理端

Spring Boot binds `application.yml` placeholders and relaxed names such as `WAREHOUSE_PROJECT_ROOT` → `warehouse.project-root`.

| Name | Defined | Read | Default | Format | Required | Sensitive | 中文 | English |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `SPRING_PROFILES_ACTIVE` | `.env.example`, admin examples, Compose admin, `application.yml` | Spring Boot, preflight | `dev` | `dev`, `prod` | Production: must be `prod` | No | 选择 `application-dev.yml` 或 `application-prod.yml`。 | Selects `application-dev.yml` or `application-prod.yml`. |
| `SERVER_PORT` | `deploy/server/admin.env.example`; Spring `server.port` | healthcheck; Spring Boot relaxed binding | `8080` | TCP port | No | No | 管理端 HTTP 端口。`application.yml` 写死 `8080`，环境变量 `SERVER_PORT` 可覆盖。 | Admin HTTP port. `application.yml` sets `8080`; `SERVER_PORT` overrides it. |
| `WAREHOUSE_PROJECT_ROOT` | admin examples, Compose admin `/workspace` | preflight directory check; Spring `warehouse.project-root` | YAML: `../..` | directory | Production preflight: yes | No | 管理端执行脚本时的项目根目录。 | Project root used when admin runs scripts. |
| `WAREHOUSE_ACTIONS_PUBLIC_ENABLED` | admin examples | preflight; Spring `warehouse.actions.public-enabled` | YAML `false`; `application-dev.yml` sets `true` | `true` / `false` | Production: must be `false` | No | 是否允许未登录调用 `/api/actions/**`。 | Whether unauthenticated `/api/actions/**` is allowed. |
| `DB_HOST` | `.env.example`, admin examples, `application.yml` | Spring datasource, healthcheck, monitor store fallback | `127.0.0.1` | hostname | Production preflight: yes | No | 管理库主机。 | Admin MySQL host. |
| `DB_PORT` | `.env.example`, admin examples | Spring datasource, healthcheck, monitor store | `3306` | TCP port | No | No | 管理库端口。 | Admin MySQL port. |
| `DB_NAME` | `.env.example`, admin examples | Spring datasource, healthcheck, monitor store | `cdc_warehouse_admin` | database name | Production preflight: yes | No | 管理库名。 | Admin database name. |
| `DB_USER` | `.env.example`, admin examples | Spring datasource, healthcheck, monitor store | `root` | user name | Production preflight: yes | No | 管理库用户。 | Admin database user. |
| `DB_PASSWORD` | `.env.example`, admin examples | Spring datasource, healthcheck, monitor store | YAML `root`; monitor store fallback empty | secret string | Production preflight: yes | Yes | 管理库密码。 | Admin database password. |
| `MONITOR_DB_HOST` / `MONITOR_DB_PORT` / `MONITOR_DB_NAME` / `MONITOR_DB_USER` / `MONITOR_DB_PASSWORD` | not in example files | `monitors/result_store.py` | corresponding `DB_*` values | same as `DB_*` | Host must be set, or `DB_HOST`, to write MySQL | Password: yes | 监控结果写入库。未设置 host 时只写本地文件。 | Optional monitor-result database. If no host is set, results stay in local files. |
| `ADMIN_USER` | `.env.example`, admin examples | `application.yml` `warehouse.auth.admin-user`, preflight | `admin` | user name | Production preflight: yes | No | 未配置 `AUTH_USERS` 时的管理员用户名。 | Admin user name when `AUTH_USERS` is empty. |
| `ADMIN_PASS` | `.env.example`, admin examples | `application.yml`, preflight | YAML default `admin123` | secret string | Production: required and must not be `admin123` | Yes | 单用户管理员密码。 | Single-user admin password. |
| `AUTH_USERS` | `.env.example`, admin examples | `application.yml` `warehouse.auth.users` | empty | `user:password:ROLE,...` with roles `ADMIN`, `OPERATOR`, `VIEWER` | No | Yes | 多用户 RBAC。空值时回退到 `ADMIN_USER`/`ADMIN_PASS`。 | Multi-user RBAC. Empty falls back to `ADMIN_USER` / `ADMIN_PASS`. |
| `JWT_SECRET` | `.env.example`, admin examples | `application.yml`, preflight | YAML development default | string, production length ≥ 32 | Production preflight: yes | Yes | JWT 签名密钥。 | JWT signing secret. |
| `COOKIE_SECURE` | `.env.example`, admin examples | `application.yml`, login cookie | `false` | `true` / `false` | Production examples set `true` | No | 是否给登录 Cookie 加 `Secure`。 | Whether the login cookie is marked `Secure`. |
| `COOKIE_SAME_SITE` | `.env.example`, admin examples | `application.yml`, login cookie | `Lax` | `Lax`, `Strict`, `None` | No | No | 登录 Cookie 的 SameSite。 | SameSite attribute of the login cookie. |
| `SPRING_DATASOURCE_URL` / `USERNAME` / `PASSWORD` | Compose admin | Spring Boot relaxed binding, overrides YAML datasource | Compose builds URL from `MYSQL_DATABASE` and password from `MYSQL_ROOT_PASSWORD` | JDBC URL / user / secret | Compose admin: yes | Password: yes | Compose 管理端数据源，覆盖 `DB_*`。 | Compose admin datasource; overrides `DB_*`. |
| `ALERT_CHANNELS` | `.env.example`, jobs/admin examples, app YAML | `monitors/notifier.py` | `file` | comma-separated `file`, `stdout`, `email`, `dingtalk`, `wechat`, `feishu` | No | No | 告警通道。`file` 总会被加入。 | Alert channels. `file` is always added. |
| `ALERT_TARGET` | same | notifier | `dba` | free text | No | No | 默认告警对象。 | Default alert target. |
| `ALERT_OUTBOX` | same | notifier | `data/alerts/outbox.jsonl` | file path | No | No | 告警落盘文件。 | Alert outbox file. |
| `DINGTALK_WEBHOOK_URL` / `WECHAT_WORK_WEBHOOK_URL` / `FEISHU_WEBHOOK_URL` | same | notifier | empty | webhook URL | Required only if that channel is enabled | Yes | 对应通道的 webhook。 | Webhook URL for that channel. |
| `SMTP_HOST` / `SMTP_PORT` / `SMTP_USER` / `SMTP_PASS` / `SMTP_FROM` / `SMTP_TO` | same | notifier | port `587`; from falls back to user or `cdc-warehouse@example.com` | SMTP settings | Email channel needs host and a recipient | `SMTP_PASS`: yes | 邮件告警 SMTP 配置。 | SMTP settings for email alerts. |
| `LOG_LEVEL` | not in example files | `streaming/common/logging_config.py` | `INFO` | logging level name | No | No | Python 日志级别。YAML 里的 `logging.level` 当前不会被加载器以外的代码读取。 | Python log level. The YAML `logging.level` key is not read by current consumers. |
| `LOG_FORMAT` | not in example files | `logging_config.py` | `text` | `text`, `json` | No | No | Python 日志格式。 | Python log format. |
| `INSTALL_ROOT` / `ENV_ROOT` / `SERVICE_USER` | not in example files | `deploy/server/install.sh`, uninstall, healthcheck | `/opt/cdc-warehouse-platform`, `/etc/cdc-warehouse`, `cdc` | path / user | No | No | 服务器安装路径、env 目录和运行用户。 | Server install path, env directory, and service user. |
| `REMOVE_DATA` | not in example files | `deploy/server/uninstall.sh` | `false` | `true` deletes install and env dirs | No | No | 卸载时是否删除安装目录和 env。 | Whether uninstall removes install and env directories. |

`application.yml` also contains non-env keys: `warehouse.mysql.fallback-demo-data`, `warehouse.validation.*`, `warehouse.auth.jwt-expiration-ms` (`86400000`), Freemarker, and springdoc paths. Profile files override fallback and validation flags. `jwt-expiration-ms` is also read by `JwtTokenProvider`.

### Kudu / Impala (deprecated realtime) / 已弃用实时链路

These names are still read. Kudu/Impala is deprecated and scheduled for removal.

这些名称仍被读取。Kudu/Impala 已弃用，后续会移除。

| Name | Defined | Read | Default | Format | Required | Sensitive | 中文 | English |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `IMPALA_HOST` | `.env.example`, prod jobs, admin examples, Compose admin | `realtime/kudu/kudu_client.py`, `realtime/impala/query.py`, preflight if realtime enabled | `localhost` | hostname | Only if realtime enabled | No | Impala 主机。 | Impala host. |
| `IMPALA_PORT` | same | same readers | `21050` | TCP port | Only if realtime enabled | No | Impala 端口。 | Impala port. |
| `KUDU_MASTERS` | same; Compose kudu Impala service | `kudu_client.py`, preflight if realtime enabled | empty in client; smoke script `kudu-master:7051` | `host:port` | Only if realtime enabled | No | Kudu master 地址。 | Kudu master addresses. |
| `IMPALA_JDBC_URL` | `.env.example`, prod jobs, admin examples, Compose, `application.yml` | `RealtimeService` | localhost Impala JDBC URL | JDBC URL | No | No | 管理端 Impala JDBC。 | Admin Impala JDBC URL. |
| `IMPALA_USER` / `IMPALA_PASSWORD` | `application.yml`, Compose empty; client also reads them | `RealtimeService`, `kudu_client.py` | empty | user / secret | No | Password: yes | Impala 认证。 | Impala credentials. |
| `IMPALA_AUTH_MECHANISM` / `IMPALA_USE_SSL` | not in example files | `kudu_client.py` | unset / false | Impala auth name; SSL truthy `1`/`true`/`yes` | No | No | Impyla 认证机制和 SSL 开关。 | Impyla auth mechanism and SSL flag. |
| `KUDU_MASTER_URL` / `IMPALA_UI_URL` | `.env.example`, prod jobs, admin examples, Compose, `application.yml` | `RealtimeService` | `http://localhost:8051`, `http://localhost:25000` | HTTP URL | No | No | 管理端展示的 Kudu/Impala Web 地址。 | Kudu/Impala UI URLs shown by admin. |

Compose [`docker/docker-compose.kudu.yml`](../docker/docker-compose.kudu.yml) sets Impala `KUDU_MASTERS=kudu-master:7051` and `TZ=Asia/Shanghai`.

---

## Local script overrides / 本地脚本覆盖项

These names are read by helper scripts. They are optional developer overrides, not production job settings.

这些名称由辅助脚本读取，属于可选的本地覆盖项，不是生产作业配置。

| Name | Read | Default | 中文 | English |
| --- | --- | --- | --- | --- |
| `PYTHON_BIN` | `scripts/setup_python.sh`, `check_dependencies.sh`, `test.sh`, `table_ops.sh` | auto-detected interpreter | 指定 Python。 | Python interpreter override. |
| `VENV_DIR` | `scripts/setup_python.sh` | `.venv` | 虚拟环境目录。 | Virtualenv directory. |
| `COMPOSE_FILE` / `HIVE_COMPOSE_FILE` | `scripts/check_local_stack.sh` | `docker/docker-compose.yml`, `docker/docker-compose.hive.yml` | 本地栈检查使用的 Compose 文件。 | Compose files used by the local stack check. |
| `MYSQL_CONTAINER`, `KAFKA_CONTAINER`, `MAXWELL_CONTAINER`, `HDFS_CONTAINER`, `HDFS_DATANODE_CONTAINER`, `HIVE_CONTAINER`, `SPARK_STREAMING_CONTAINER`, `ADMIN_CONTAINER` | local check, e2e, table ops | `cdc-warehouse-*` names | 覆盖本地容器名。 | Override local container names. |
| `ADMIN_URL` | `check_local_stack.sh`, `verify_end_to_end.sh` | `http://localhost:8080/api/dashboard` | 管理端探测 URL。 | Admin probe URL. |
| `HADOOP_VERSION` / `HIVE_VERSION` / `APACHE_MIRRORS` | `scripts/download_hadoop_hive.sh` | `3.3.6` / `3.1.3` / public Apache mirrors | 下载本地 Hadoop/Hive 发行包。 | Download local Hadoop/Hive distributions. |
| `TEST_ID` | `scripts/run_e2e_hdfs_pipeline.sh` | time-based integer | 端到端测试行 ID。 | End-to-end test row ID. |
| `CONTROL_SH` | `scripts/verify_end_to_end.sh` | `deploy/server/control.sh` | 端到端脚本调用的 control 脚本。 | Control script used by the end-to-end verifier. |
| `RUN_SPARK_ACCEPTANCE` | `tests/test_orders_acceptance.py`, CI | unset | 设为 `1` 才跑 Spark 订单验收。 | Set to `1` to run Spark order acceptance. |
| `RUN_DELTA_ACCEPTANCE` | `tests/test_delta_backend.py` | unset | 设为 `1` 才跑 Delta 验收。 | Set to `1` to run Delta acceptance. |
| `RUN_HDFS_RECOVERY` | recovery test/script | unset | 设为 `1` 才跑 HDFS 发布恢复验收。 | Set to `1` to run HDFS publish-recovery acceptance. |
| `HDFS_RECOVERY_LAKE` / `HDFS_RECOVERY_TOKEN` / `HDFS_RECOVERY_KILL` | `scripts/smoke_hdfs_publish_recovery.py` | empty | 恢复验收内部传递的湖路径、令牌和杀进程点。 | Internal lake path, token, and kill point for the recovery smoke test. |

`SPARK_LOCAL_IP` is set by CI for Spark acceptance. Spark itself reads it; this repository does not.

---

## Inconsistencies / 不一致项

Defined in example or YAML files, but nothing in current `main` reads them:

示例或 YAML 中有定义，但当前 `main` 没有读取方：

| Name | Where defined | Notes / 说明 |
| --- | --- | --- |
| `MAXWELL_USER`, `MAXWELL_PASSWORD` | `.env.example` | Maxwell reads `docker/maxwell/config.properties` instead. / Maxwell 实际读取 properties 文件。 |
| `USE_REAL_KUDU` | `.env.example` | No reader. / 无读取方。 |
| `configs/kafka.yaml` | `topics`, `consumer_groups` | No loader imports this file. Topic defaults live in Maxwell config and `KAFKA_TOPIC`. / 没有代码加载该文件。 |
| `configs/app-*.yaml` `storage.local_debug_root`, `timezone.*`, `pipeline.lookback_days`, `logging.*` | app YAML | `load_config()` loads the files, but current consumers only use `delay_gate`, `dolphinscheduler`, and `alerts`. Dev `storage.warehouse_root` is also unused; prod interpolates `WAREHOUSE_HDFS_ROOT` into that unused key. / 当前消费者只用其中三块。 |
| `configs/app-dev.yaml` `dolphinscheduler.endpoint` / `token` | hardcoded | Changing `DS_ENDPOINT` or `DS_TOKEN` has no effect while `ENVIRONMENT=dev`. / `ENVIRONMENT=dev` 时改这两个环境变量无效。 |
| `MYSQL_PASSWORD` vs Compose admin | `.env.example` | Compose admin password is `MYSQL_ROOT_PASSWORD`, not `MYSQL_PASSWORD`. / Compose 管理端密码来自 `MYSQL_ROOT_PASSWORD`。 |

Read by code or scripts, but missing from the listed example env files:

代码或脚本会读取，但未出现在任务所列示例 env 中：

| Name | Reader |
| --- | --- |
| `SOURCE_MYSQL_CONNECT_TIMEOUT`, `SOURCE_MYSQL_READ_TIMEOUT`, `MYSQL_SNAPSHOT_WITH_POSITION` | bootstrap |
| `MYSQL_HOST`, `MYSQL_PORT` | `init_mysql.sh` |
| `HIVE_USER`, `HIVE_PASSWORD` | `application.yml`, Compose admin, `HiveQueryService` |
| `WEBHDFS_DATANODE_PORT` | `hdfs_web.py` |
| `SPARK_DFS_CLIENT_USE_DATANODE_HOSTNAME` | `session.py` |
| `DLQ_ROOT`, `LOG_LEVEL`, `LOG_FORMAT` | streaming helpers |
| `MERGE_SOURCE` | `deploy/run_job.sh` |
| `MONITOR_DB_*` | `monitors/result_store.py` |
| `IMPALA_AUTH_MECHANISM`, `IMPALA_USE_SSL` | `kudu_client.py` |
| `HDFS_WAREHOUSE_PATH` | server ops snapshot |
| `SERVER_PORT` | present in `deploy/server/admin.env.example` and healthcheck; absent from `.env.example` and `deploy/prod/admin.env.example` |
| `WAREHOUSE_PROJECT_ROOT`, `WAREHOUSE_ACTIONS_PUBLIC_ENABLED` | admin examples and preflight; absent from `.env.example` |
| `PROJECT_ROOT` | jobs examples; absent from `.env.example` |
| `BIZ_DT` | prod jobs example; absent from `.env.example` and server jobs example |
| `DORIS_*` | `.env.example` and Compose; absent from server/prod env examples |
| `IMPALA_*`, `KUDU_*` | absent from `deploy/server/jobs.env.example` |
| `PYSPARK_PYTHON`, container-name overrides, test flags | helper scripts and CI |

Other mismatches / 其他不一致：

- Daily merge default delay is `1800` seconds; `check_delay_gate.py` falls back to `900`, matching `app-dev.yaml` rather than the job scripts. / 日合并默认 `1800` 秒，延迟检查脚本回退值是 `900`。
- `run_job.sh` default yesterday uses `Asia/Shanghai`; `monitors/run_monitor_suite.py` uses local `date.today()`. / 默认业务日的时区算法不一致。
- Compose spark-streaming does not pass `SPARK_SENSITIVE_RULES` or `SPARK_SENSITIVE_ALERT_PATH`. / Compose 流任务未传递敏感字段相关变量。
- Compose spark-streaming hardcodes `KAFKA_BOOTSTRAP_SERVERS=kafka:9092`. / Compose 流任务写死 Kafka 地址。
- `WEBHDFS_USER` default in code is `root`; `.env.example` sets `hdfs`. / 代码默认用户与示例文件不同。
- Admin env examples include `DS_*`, `KAFKA_*`, `LAKE_ROOT`, and alert variables. The Java admin process does not read most of them; child scripts inherit the process environment when the unit loads both env files. / 管理端 env 示例含有 Java 进程本身不读的变量，子进程可能继承。
- `docs/code_walkthrough_zh.md` describes `configs/kafka.yaml` as runtime Kafka config, but nothing loads it. / 代码导读把它写成运行时配置，但没有加载方。

When PR #4 merges, refresh the Kafka, Spark gate, and timezone rows on this page.

PR #4 合并后，需要更新本页的 Kafka、Spark 门禁和时区相关条目。
