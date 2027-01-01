# 常见部署错误及排查手册

本文按当前 `main` 的真实失败路径整理本地 Docker 与服务器 `systemd` 部署问题。每条包含现象、可能原因、确认命令、处理和预防。

命令、环境变量、路径和本仓库代码打印的字符串保持原文。Hadoop、Kafka、Spark、Hive、Docker、systemd 自身的报错以现场日志为准；文中若写出这类句子，会标明是**典型现象**，不要把它当成仓库保证输出的固定文案。

相关文档：[中文部署指南](deployment_guide_zh.md) · [Binlog merge 与恢复](binlog_merge.md#recovery) · [生产检查清单](production_checklist.md)

## 0. 当前 main 与未合并变更

本手册描述 **当前 `main`**：

- 每日合并的 delay gate 读取 `PROGRESS_ROOT` 里已提交的 Parquet 进度，**不**按 Kafka 分区 offset 判断是否追平。
- 采集会话 `spark.sql.session.timeZone`、MySQL bootstrap 事件日、`deploy/run_job.sh` 默认业务日、`cdc-daily-merge.timer` 使用 **Asia/Shanghai**。
- 缺少某日 `ods_binlog` 分区时，每日任务打印 `skipped:no_binlog_partition` 并继续，不会因此失败。

[PR #4](https://github.com/lium2878/cdc-warehouse-platform/pull/4)（Kafka gating and time zone）仍未合并。合并后，Kafka 分区位点门禁和业务时区行为会变，包括按分区冻结 end offset、保留缺口失败、业务时区默认值，以及湖目录上的 `_business_timezone` 标记。在该 PR 合并前，不要按 PR 分支上的新报错或新环境变量排查生产。下文凡涉及 delay gate、缺分区跳过、上海时区的条目，都以当前 `main` 为准，并在条目内注明 PR #4 合并后的变化。

## 1. 先收集现场

本地：

```bash
docker compose -f docker/docker-compose.yml -f docker/docker-compose.hive.yml ps
./scripts/check_local_stack.sh
docker logs --tail 200 cdc-warehouse-maxwell
docker logs --tail 200 cdc-warehouse-kafka
docker logs --tail 200 cdc-warehouse-spark-streaming
docker logs --tail 200 cdc-warehouse-hdfs-namenode
docker logs --tail 200 cdc-warehouse-hive-server
docker logs --tail 200 cdc-warehouse-admin
```

服务器：

```bash
sudo /opt/cdc-warehouse-platform/deploy/server/control.sh preflight
sudo /opt/cdc-warehouse-platform/deploy/server/control.sh health
sudo /opt/cdc-warehouse-platform/deploy/server/control.sh status
journalctl -u cdc-admin.service -n 200 --no-pager
journalctl -u cdc-spark-streaming.service -n 200 --no-pager
journalctl -u cdc-daily-merge.service -n 200 --no-pager
```

`healthcheck.sh` 失败时会打印例如：

```text
[FAIL] Kafka topic list failed
[FAIL] HDFS ls hdfs://nameservice1/warehouse failed
[FAIL] Hive show databases failed
[FAIL] MySQL select 1 failed
```

`preflight.sh` 失败时会打印例如：

```text
FAIL missing env file: /etc/cdc-warehouse/jobs.env
FAIL KAFKA_BOOTSTRAP_SERVERS is empty or placeholder
FAIL SPRING_PROFILES_ACTIVE must be prod
preflight failed: N
```

---

## 2. 本地依赖与启动

### 2.1 Hadoop / Hive 二进制缺失

**现象**（容器启动命令原文）：

```text
missing Hadoop. run ./scripts/download_hadoop_hive.sh
missing Hive. run ./scripts/download_hadoop_hive.sh
```

下载失败时脚本打印：

```text
download failed: hadoop-3.3.6
download failed: apache-hive-3.1.3-bin
```

**可能原因**：未执行下载脚本；镜像或工作区里没有 `docker/hadoop/dist/hadoop/bin/hdfs` 或 `docker/hive/dist/hive/bin/hiveserver2`；镜像源不可达。

**如何确认**：

```bash
test -x docker/hadoop/dist/hadoop/bin/hdfs && echo HADOOP_OK
test -x docker/hive/dist/hive/bin/hiveserver2 && echo HIVE_OK
docker logs --tail 50 cdc-warehouse-hdfs-namenode
docker logs --tail 50 cdc-warehouse-hive-server
```

**处理**：

```bash
./scripts/download_hadoop_hive.sh
./scripts/init_hdfs_hive.sh
```

**预防**：本地首次部署先跑 `./scripts/download_hadoop_hive.sh`，再 `./scripts/dev_up.sh`。

### 2.2 端口占用

**现象**：Docker 启动失败。部署指南记录的典型现象：

```text
Bind for 0.0.0.0:8080 failed: port is already allocated.
```

同类占用也可能出现在 `13306`、`19092`、`8020`、`9870`、`10000`、`12345`。

**可能原因**：本机已有 MySQL、Kafka、Admin 或其他 Compose 项目占用映射端口。

**如何确认**：

```bash
lsof -i :8080
lsof -i :13306
lsof -i :19092
docker compose -f docker/docker-compose.yml -f docker/docker-compose.hive.yml ps
```

**处理**：停掉占用进程，或修改 `docker/docker-compose.yml` / `docker/docker-compose.hive.yml` 的端口映射后重新 `up`。

**预防**：部署前按 [中文部署指南 3.2](deployment_guide_zh.md) 检查端口。

### 2.3 Python 版本或虚拟环境

**现象**（`scripts/setup_python.sh` 原文）：

```text
no supported Python found
required: Python 3.8-3.11 for PySpark compatibility
or pass: scripts/setup_python.sh --python /path/to/python
```

依赖检查：

```text
[FAIL] missing python module pyspark; run scripts/setup_python.sh
[FAIL] missing python module pyarrow; run scripts/setup_python.sh
[FAIL] missing python module pymysql; run scripts/setup_python.sh
```

测试脚本：

```text
python with pyarrow not found
install dependencies: scripts/setup_python.sh
```

**可能原因**：系统 `python3` 不在 3.8–3.11；未创建 `.venv`；用了另一套解释器。

**如何确认**：

```bash
python3 --version
./scripts/setup_python.sh
./scripts/check_dependencies.sh --mode local
.venv/bin/python -c 'import pyspark, pyarrow, pymysql, yaml; print("ok")'
```

**处理**：安装 Python 3.8–3.11，然后：

```bash
./scripts/setup_python.sh
source .venv/bin/activate
```

**预防**：不要直接依赖系统 `python3`。任务入口会优先找能 `import pyspark` 的 `.venv/bin/python`。

### 2.4 每日合并找不到 PySpark

**现象**（`deploy/run_job.sh` 原文）：

```text
pyspark python not found
```

E2E 脚本会记：

```text
FAIL pyspark python not found
```

**可能原因**：`.venv` 未装 `pyspark`；`PYSPARK_PYTHON` 指向不能 import pyspark 的解释器；服务器 `cdc` 用户没有项目 `.venv`。

**如何确认**：

```bash
./scripts/check_dependencies.sh --mode local
# 服务器
sudo -u cdc /opt/cdc-warehouse-platform/scripts/check_dependencies.sh --mode prod
sudo -u cdc /opt/cdc-warehouse-platform/.venv/bin/python -c 'import pyspark; print(pyspark.__version__)'
```

**处理**：用项目脚本重建虚拟环境并安装 `requirements.txt`。需要时设置 `PYSPARK_PYTHON` 为该解释器。

**预防**：安装后执行 `scripts/setup_python.sh` 和 `scripts/check_dependencies.sh`。当前每日合并只走 PySpark，没有旧的 Python fallback。

---

## 3. Kafka、Maxwell 与 Spark 采集

### 3.1 Kafka 不可达

**现象**：

- `healthcheck.sh`：`[FAIL] Kafka topic list failed`
- `check_local_stack.sh`：`[FAIL] Kafka topic list`
- `deploy/run_job.sh spark-streaming` 在变量缺失时由 shell 报：`KAFKA_BOOTSTRAP_SERVERS is required`
- Spark 作业随后退出。Kafka 客户端或 Spark 日志里会出现连接失败；具体句子以现场日志为准（典型现象：broker 连不上、topic 列表失败）。

**可能原因**：`KAFKA_BOOTSTRAP_SERVERS` 写错；容器内应使用 `kafka:9092`，宿主机映射是 `localhost:19092`；Kafka/ZooKeeper 未就绪；防火墙或 advertised listener 不匹配。

**如何确认**：

```bash
# 本地容器网络
docker exec cdc-warehouse-kafka kafka-topics --bootstrap-server kafka:9092 --list
docker inspect -f '{{.State.Health.Status}}' cdc-warehouse-kafka

# 服务器，先 source jobs.env
kafka-topics --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" --list
```

Compose 中 Kafka 健康检查是：

```text
kafka-topics --bootstrap-server localhost:9092 --list
```

宿主机访问映射端口用 `localhost:19092`。容器内 Spark 使用 `KAFKA_BOOTSTRAP_SERVERS: kafka:9092`。

**处理**：按运行位置改正 bootstrap 地址，等 Kafka healthy 后再启 Spark。服务器先保证 `control.sh health` 的 `Kafka topic list` 为 OK。

**预防**：容器内不要写 `localhost:19092`；宿主机脚本不要写 `kafka:9092`，除非本机 hosts/网络能解析该名字。

### 3.2 Topic 尚未创建或没有 CDC 数据

**现象**：

```text
[WARN] Kafka topic cdc.incremental.binlog not found yet
```

或 `kafka-console-consumer` 读不到 JSON。MySQL 已插入，HDFS `ods_binlog` 仍无新分区。

**可能原因**：`kafka-init` 未成功；Maxwell 未连上 MySQL/Kafka；表不在 Maxwell `filter` 内；消费者 bootstrap 或 topic 名不一致。

本地 Maxwell 配置只包含：

```text
include: basiccomment.avatar_commentbatchsource, include: trade.order_info, include: user.user_info
```

**如何确认**：

```bash
docker exec cdc-warehouse-kafka kafka-topics --bootstrap-server kafka:9092 --list
docker logs --tail 200 cdc-warehouse-maxwell
docker exec cdc-warehouse-kafka kafka-console-consumer \
  --bootstrap-server kafka:9092 \
  --topic cdc.incremental.binlog \
  --from-beginning \
  --max-messages 5
```

位点验收脚本在 Maxwell 未连接时会抛出：

```text
Maxwell did not connect
```

**处理**：确认 MySQL 已开 binlog（Compose 使用 `--log-bin=mysql-bin --binlog-format=ROW --binlog-row-image=FULL`），Maxwell 用户具备复制权限，目标表在 filter 中，topic 为 `cdc.incremental.binlog`。

**预防**：新表接入时同步更新 Maxwell filter；用上面的 consumer 命令确认 topic 有数据后再查 HDFS。

### 3.3 Spark 镜像缺少 Kafka 连接器或构建期拉包失败

**现象**：构建 `cdc-warehouse-spark-streaming:dev` 失败，或运行时 Spark 找不到 Kafka source。日志以 Spark/Ivy 现场输出为准。典型现象包括无法解析 `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1`，或 `Failed to find data source: kafka`。

`docker/spark-streaming/Dockerfile` 基于 `apache/spark:3.5.1`，构建时执行：

```text
/opt/spark/bin/spark-submit --master local[1] --packages ${SPARK_KAFKA_PACKAGE} --class org.apache.spark.examples.SparkPi /opt/spark/examples/jars/spark-examples_2.12-3.5.1.jar 1
```

运行时 `deploy/run_job.sh` 仍会带：

```text
--packages "${SPARK_KAFKA_PACKAGE:-org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1}"
```

**可能原因**：构建机访问不了 Maven 仓库；`SPARK_KAFKA_PACKAGE` 与 Spark 3.5.1 / Scala 2.12 不匹配；运行环境既没有预热 ivy 缓存，也不能下载 packages。当前 `main` 的 Spark 镜像**没有**安装 `requirements.txt` 里的 Python 包；采集作业走的是 Spark 自带的 PySpark 与 JVM 包。

**如何确认**：

```bash
docker compose -f docker/docker-compose.yml build spark-streaming
docker logs --tail 200 cdc-warehouse-spark-streaming
echo "${SPARK_KAFKA_PACKAGE:-org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1}"
```

服务器：

```bash
command -v spark-submit
spark-submit --version
```

`preflight.sh` 在缺少命令时打印：`FAIL missing command spark-submit`。

**处理**：保证构建/运行机能下载该 Maven 坐标，或把同等 jar 放到 Spark 的 classpath。版本保持 `spark-sql-kafka-0-10_2.12` 与 3.5.x 对齐。

**预防**：本地先 `docker compose -f docker/docker-compose.yml build spark-streaming`。服务器把 `spark-submit` 和 Kafka 连接器准备好，再 `control.sh preflight`。

PR #4 计划在 Spark 镜像中安装 `kafka-python`、`backports.zoneinfo` 和 PyYAML。当前 `main` 不要按“镜像里必须能 `import kafka`”来判断采集是否健康。

### 3.4 Checkpoint、offset 与 Kafka 保留缺口

**现象**：`cdc-spark-streaming.service` 或本地 `spark-streaming` 容器反复退出。采集代码把 Kafka 源设为：

```text
failOnDataLoss=true
startingOffsets 默认 earliest
```

当 checkpoint 里记录的 offset 已小于 topic 当前仍保留的最早 offset 时，Spark 会因 data loss 失败。具体异常类名和句子以 Spark 日志为准（典型现象：checkpoint offset 已不在 Kafka 保留范围内）。实时链路 `streaming/realtime_sink/pyspark_kafka_to_kudu.py` 同样设置 `failOnDataLoss=true`。

进度跟踪使用独立 checkpoint：

```text
${SPARK_STREAMING_CHECKPOINT}/committed-progress-v2
```

文件 sink 提交日志目录：

```text
${LAKE_ROOT}/ods_binlog/_spark_metadata
```

初始化失败时本仓库抛出：

```text
cannot initialize file sink commit log: ...
```

**可能原因**：

- Kafka `retention.ms` / `retention.bytes` 删掉了尚未消费或 checkpoint 仍指向的数据。
- 手工删了 checkpoint，但 `ods_binlog` 与 `_spark_metadata` 还在，或反过来。
- 把已有 checkpoint 的 `SPARK_STARTING_OFFSETS` 从 `earliest` 改成 `latest`（或相反）。该选项只对**新** checkpoint 生效。
- 两个消费者共用同一个 `SPARK_STREAMING_CHECKPOINT`。

**如何确认**：

```bash
# 本地
docker logs --tail 200 cdc-warehouse-spark-streaming
docker exec cdc-warehouse-hdfs-namenode hdfs dfs -ls /warehouse/checkpoints/offline_sink
docker exec cdc-warehouse-hdfs-namenode hdfs dfs -ls /warehouse/ods_binlog/_spark_metadata

# 查看 topic 保留与最早 offset（命令按集群客户端调整）
kafka-topics --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" --describe --topic cdc.incremental.binlog
```

对照 `jobs.env` 中的 `SPARK_STREAMING_CHECKPOINT`、`SPARK_STARTING_OFFSETS`、`KAFKA_TOPIC`。

**处理**：

1. 先停采集，备份 checkpoint、`ods_binlog`、`_spark_metadata` 和 `PROGRESS_ROOT`。
2. 若只是进程崩溃且 checkpoint 仍完整，修复 Kafka 后重启服务，让它从 checkpoint 继续。
3. 若保留策略已经删掉 checkpoint 所需数据，不能假装从断点续跑。需要按业务决定：延长保留、从仍保留的最早数据重建，或在隔离目录重新 bootstrap + 采集。不要只删 checkpoint 却留下半套 `ods_binlog`。
4. README 要求：已有 checkpoint 时不要为了改默认 `startingOffsets` 而删除它。

本地 E2E 会主动清理后重建，这只适用于可丢弃的演示数据：

```bash
docker exec cdc-warehouse-hdfs-namenode hdfs dfs -rm -r -f \
  "${SPARK_STREAMING_CHECKPOINT}" /warehouse/ods_binlog/_spark_metadata
```

**预防**：Kafka 保留时间要覆盖最长停机和追数窗口；checkpoint 与湖目录一起备份；生产停机窗口内监控消费滞后。当前 `main` 的 delay gate **不能**证明所有 Kafka 分区已追平。PR #4 合并后，每日任务会按分区比较 checkpoint offset 与冻结的 end offset，保留缺口会直接失败。

### 3.5 敏感规则文件缺失

**现象**（采集代码原文）：

```text
sensitive rules not found: metadata/rules/sensitive_columns.json
```

**可能原因**：工作目录不是仓库根；`SPARK_SENSITIVE_RULES` 指到不存在的路径；服务器 `WorkingDirectory` 或 `PROJECT_ROOT` 不对。

**如何确认**：

```bash
ls -l metadata/rules/sensitive_columns.json
grep SPARK_SENSITIVE_RULES /etc/cdc-warehouse/jobs.env
```

**处理**：把规则文件放到进程能读到的路径，或改正 `SPARK_SENSITIVE_RULES`。

**预防**：systemd 单元的 `WorkingDirectory=/opt/cdc-warehouse-platform`，不要从其他目录手工启动 `run_job.sh`。

### 3.6 Maxwell / MySQL bootstrap 失败

**现象**（代码原文）：

```text
PyMySQL is required for direct MySQL bootstrap
unsupported MySQL bootstrap mode: ...
positioned snapshots require InnoDB
MySQL binary logging is disabled
invalid MySQL binlog position: ...
cannot replace a positioned snapshot without --with-position
refusing to replace an existing snapshot with empty input
ODS already exists: ...; use explicit replay
--with-position requires a direct MySQL primary --host
positioned snapshot requires --with-position
```

Docker 模式查询失败时，会把 `mysql` 客户端的 stderr/stdout 原样放进 `RuntimeError`。

**可能原因**：生产未设 `SOURCE_MYSQL_MODE=direct`；缺 PyMySQL；源表不是 InnoDB；未开 binlog；对已有位点快照做了不带 `--with-position` 的替换；初始化时 ODS 目录已存在。

**如何确认**：

```bash
echo "$SOURCE_MYSQL_MODE $SOURCE_MYSQL_HOST"
python3 -c 'import pymysql; print("pymysql ok")'
mysql -h "$SOURCE_MYSQL_HOST" -P "${SOURCE_MYSQL_PORT:-3306}" -u "$SOURCE_MYSQL_USER" -p -e 'select 1'
```

位点模式还需要 Maxwell `output_binlog_position=true`（本地 `docker/maxwell/config.properties` 已打开）。

**处理**：生产使用直连主库；安装项目依赖；仅对 InnoDB 表开 `--with-position`；已有 ODS 时用显式 replay，不要再次 `--initialize-ods`。

**预防**：首次接入用 `scripts/onboard_table.py ... --bootstrap --merge-bootstrap`。重放前暂停同表合并并备份快照与 `_snapshot_position`。

---

## 4. Delay gate、缺分区与每日合并

当前 `main` 的每日合并在真正 merge 之前调用 `can_merge(..., require_committed=True, after_day=biz_dt)`。失败时抛出：

```text
delay gate blocked <database>.<table>: <reason>
```

`<reason>` 只可能是下面这些仓库原文之一：

```text
missing progress: <progress path>
waiting for committed Parquet progress
waiting for incremental data after <biz_dt>
event timestamp is in the future
delay <N>s > threshold <DELAY_GATE_MAX_SECONDS>s
```

通过时 reason 为：

```text
delay <N>s <= threshold <DELAY_GATE_MAX_SECONDS>s
```

独立检查脚本 `warehouse/jobs/check_delay_gate.py` 会把 reason 打印到标准输出，未通过则退出码 1。它默认阈值来自配置，且**不**设置 `require_committed` / `after_day`，与每日任务并不完全相同。

### 4.1 缺少 progress 文件

**现象**：

```text
delay gate blocked basiccomment.avatar_commentbatchsource: missing progress: ...
```

**可能原因**：采集未写出已提交进度；`PROGRESS_ROOT` 在流任务与每日任务之间不一致；WebHDFS 读不到进度文件；只做了 bootstrap，没有增量 insert/update/delete。

进度文件名：

```text
${PROGRESS_ROOT}/<database>.<table>.json
```

只有已提交的 `insert`/`update`/`delete` 会更新 `latest_event_ts`。bootstrap 不会推进每日 gate。

**如何确认**：

```bash
# 本地 HDFS
docker exec cdc-warehouse-hdfs-namenode hdfs dfs -ls /warehouse/progress
docker exec cdc-warehouse-hdfs-namenode hdfs dfs -cat /warehouse/progress/basiccomment.avatar_commentbatchsource.json

# 服务器
hdfs dfs -ls "${PROGRESS_ROOT}"
hdfs dfs -cat "${PROGRESS_ROOT}/basiccomment.avatar_commentbatchsource.json"
```

确认 JSON 含 `"source": "parquet"`，且流任务与 `daily-merge` 使用同一 `PROGRESS_ROOT`。

**处理**：先让 Spark 采集跑起来并提交至少一批增量，再重跑当日 merge。分机部署把 `PROGRESS_ROOT` 放到共享 HDFS。

**预防**：`jobs.env` 里流任务和每日任务共用 `PROGRESS_ROOT`。不要用 bootstrap 时间戳充当增量进度。

### 4.2 仍在等待提交进度或业务日之后的增量

**现象**：

```text
waiting for committed Parquet progress
waiting for incremental data after 2026-07-07
```

**可能原因**：进度文件还是旧格式，`source` 不是 `parquet`；表在业务日当天或之前没有更新的 `partition_dt`；低频表在 T-1 之后没有新事件。

**如何确认**：读取 progress JSON 的 `source`、`partition_dt`、`latest_event_ts`、`updated_at`。对照 HDFS：

```bash
hdfs dfs -ls /warehouse/ods_binlog/db=basiccomment/table=avatar_commentbatchsource
```

**处理**：等到该表出现晚于业务日的已提交增量。若业务确认当天无变更，当前 `main` **不会**仅凭“Kafka 已消费完”放行；低频表可能一直等待。这是现有 gate 的行为，不是 Hive 故障。

**预防**：上线前阅读 README 中 delay gate 的限制：表级最大时间戳不能证明所有 Kafka 分区已追平。PR #4 合并后，放行条件会改为分区 offset，缺日分区的判定也会改变。

### 4.3 延迟超过阈值或事件时间在未来

**现象**：

```text
delay 3600s > threshold 1800s
event timestamp is in the future
```

**可能原因**：采集落后超过 `DELAY_GATE_MAX_SECONDS`（默认 1800）；Maxwell/Kafka/Spark 停过；机器时钟或时区导致 `latest_event_ts` 比当前时间超前 60 秒以上。

**如何确认**：

```bash
date -u
TZ=Asia/Shanghai date
hdfs dfs -cat "${PROGRESS_ROOT}/basiccomment.avatar_commentbatchsource.json"
journalctl -u cdc-spark-streaming.service -n 100 --no-pager
```

**处理**：先恢复采集并等待进度追上，再跑 merge。时钟超前时先校正 NTP 和时区，不要靠调大阈值掩盖未来时间戳。

**预防**：监控 progress 的 `updated_at` 与 `latest_event_ts`；采集服务保持 `Restart=always`。

### 4.4 缺少 ods_binlog 分区时任务跳过

**现象**（每日合并打印原文）：

```text
spark-sql-daily-merge metadata/tables/basiccomment.avatar_commentbatchsource.json dt=2026-07-07 skipped:no_binlog_partition
```

进程仍可能以 0 退出。随后 layers 若读不到 ODS 分区，会建空视图，Hive 查询可能没有当天数据。

**可能原因**：当天确实没有该表事件；采集未写入；`biz_dt` 与事件日不一致（见时区条目）；分区目录存在但没有 `part-*.parquet`。`binlog_partitions()` 只把带 `part-*.parquet` 的 `dt=` 目录算作可用分区。

**如何确认**：

```bash
hdfs dfs -ls /warehouse/ods_binlog/db=basiccomment/table=avatar_commentbatchsource/dt=2026-07-07
journalctl -u cdc-daily-merge.service -n 200 --no-pager
```

本地 smoke 在分区缺失时只警告：

```text
[WARN] ODS binlog partition 2026-07-07 missing
```

**处理**：先确认事件日目录和 parquet 是否存在。缺数据时先修采集，再重跑该 `biz_dt`。不要把 skip 当成 merge 成功。

**预防**：smoke 同时检查 HDFS 分区和 Hive count。PR #4 合并后：若 progress 已经声称处理过该日，缺分区将失败；仅当 progress 未声称该日时，缺分区才可能被视为零变更日。

### 4.5 未知 merge 源

**现象**：

```text
unknown merge source: trade.order_info
```

实际字符串为 `unknown merge source: <MERGE_SOURCE>`。

**可能原因**：`MERGE_SOURCE` 与 `metadata/tables/*.json` 的文件名（不含 `.json`）不一致。

**如何确认**：

```bash
ls metadata/tables
echo "$MERGE_SOURCE"
```

**处理**：改成例如 `basiccomment.avatar_commentbatchsource` 或 `trade.order_info`。

**预防**：恢复中断发布时使用 README 中的形式：`MERGE_SOURCE=trade.order_info bash deploy/run_job.sh daily-merge 2026-07-02`。

---

## 5. 残留 `_pending` / `_committed` 与发布恢复

发布实现见 `warehouse/storage/partition_publish.py`。单表单写者。目录约定：

| 路径 | 含义 |
| --- | --- |
| `_stage_<dt>_<run_id>` | 尚未切换的新分区 |
| `_pending_<run_id>` | 切换进行中。内含 `old_<dt>`（旧分区）或 `new_<dt>`（原先不存在该分区） |
| `_committed_<run_id>` | `_pending_<run_id>` 改名成功，批次已提交，只剩清理 |
| `_previous_<table>_<32 hex>` | 全量快照替换时的旧表备份 |
| `_previous_<dt>_<run>` | 旧版单分区备份 |

恢复在 **下一次 merge 读 ODS 之前** 执行。若 delay gate 拦住，或当天 `skipped:no_binlog_partition`，merge 不会进入，**恢复也不会跑**。

### 5.1 分层任务发现未完成发布

**现象**（`warehouse/jobs/pyspark_layer_sql.py` 原文）：

```text
unresolved ODS publication; recover before running layers
```

**可能原因**：ODS 表目录下仍有 `_pending_*`，或库目录下仍有 `_previous_*`。上次 merge 被杀、HDFS 改名中断，或恢复尚未执行。

**如何确认**：

```bash
hdfs dfs -ls /warehouse/ods/db=basiccomment/table=avatar_commentbatchsource
hdfs dfs -ls /warehouse/ods/db=trade
hdfs dfs -ls /warehouse/ods
```

查找 `_pending_`、`_committed_`、`_stage_`、`_previous_`。

**处理**：按 [binlog_merge.md Recovery](binlog_merge.md#recovery)：

1. 停止同表其他写者和下游读。
2. 从调度日志确认中断的**事件日**。
3. 先重跑该日 merge：`MERGE_SOURCE=<db.table> bash deploy/run_job.sh daily-merge <event_day>`。gate 仍会检查。
4. 不要手工删除隐藏目录来“跳过”报错。
5. 对账主键、版本、删除标记和金额后，再跑 layers。

恢复规则：

- 仍存在 `_pending_<run>`：回滚。`old_<dt>` 会恢复为 `dt=<dt>`（含 `_deleted`）；`new_<dt>` 表示该分区原先不存在，回滚后该分区保持不存在。
- 已改名为 `_committed_<run>`：视为已提交，只删除 journal，不回滚。
- 表目录暂时不存在但恰好有一份 `_previous_<table>_<32 hex>`：把备份改回表目录。
- 多份 pending、pending 与旧版 `_previous_<dt>_<run>` 同时存在、或多份 snapshot backup：拒绝自动处理。

### 5.2 恢复代码主动失败

这些是仓库原文，出现即停止自动处理：

```text
cannot rename <src> to <dst>
cannot remove <path>
invalid pending entry: <entry>
ambiguous snapshot backups: <base>
ambiguous legacy backup: <entry>
multiple interrupted publications in <base>
cannot create <pending>
cannot mark new partition <target>
directory swap requires a local or HDFS filesystem
invalid snapshot marker
invalid primary key or version in <target>
invalid local output: <stage>
```

**可能原因**：HDFS 权限或 safe mode 导致 rename/delete 失败；隐藏目录被手工改名；两套发布交错；目标不是 `file` 或 `hdfs`；`_snapshot_position` 不是单行位点。

**如何确认**：列出上表路径，阅读完整异常栈，并检查 HDFS safe mode 与权限（见第 6 节）。

**处理**：保留现场。能对应到单次 `_pending_<run>` 时，排除存储故障后重跑该事件日，让 `recover()` 执行。出现 `ambiguous` 或 `multiple interrupted publications` 时人工核对哪一份是完整快照，再决定恢复哪一份。CSV 备份不含 `_deleted`，不能单独当恢复源。

**预防**：同表禁止并发 bootstrap、backfill 与 merge。升级前阅读恢复步骤。可选验收（需 Docker HDFS，不在默认 CI）：

```bash
docker compose -f docker/docker-compose.yml -f docker/docker-compose.hive.yml up -d hdfs-namenode hdfs-datanode
RUN_HDFS_RECOVERY=1 python3 scripts/smoke_hdfs_publish_recovery.py
```

未设置开关时脚本退出：

```text
set RUN_HDFS_RECOVERY=1 to run the HDFS recovery acceptance
```

---

## 6. HDFS

### 6.1 Safe mode

**现象**：写 `/warehouse` 失败。部署指南记录的典型现象：

```text
Name node is in safe mode.
```

Hadoop 完整异常通常还带 `SafeModeException` 和 `Cannot create directory` / `Cannot create file` 一类句子，以 NameNode 日志为准。

本地初始化会等到：

```text
Safe mode is OFF
```

**可能原因**：NameNode 刚启动；DataNode 未注册；磁盘或副本未达到离开 safe mode 的条件。

**如何确认**：

```bash
docker exec cdc-warehouse-hdfs-namenode hdfs dfsadmin -safemode get
hdfs dfsadmin -safemode get
hdfs dfs -ls /warehouse
```

**处理**（仅本地演示集群；生产须由 Hadoop 管理员确认）：

```bash
docker exec cdc-warehouse-hdfs-namenode hdfs dfsadmin -safemode leave
./scripts/init_hdfs_hive.sh
```

生产不要在未确认 DataNode 状态时强行 `safemode leave`。

**预防**：`init_hdfs_hive.sh` 与 E2E 会等待 `Safe mode is OFF`。启动后先 `hdfs dfs -ls /warehouse` 再写数。

### 6.2 权限不足或目录不存在

**现象**：

- `healthcheck.sh`：`[FAIL] HDFS ls <WAREHOUSE_HDFS_ROOT> failed`
- 典型现象：`Permission denied`，或 `No such file or directory`
- 发布阶段可能变成 `cannot rename ...` / `cannot create ...`

本地 Compose 将 `dfs.permissions.enabled` 设为 `false`，初始化脚本执行 `hdfs dfs -chmod -R 777 /warehouse`。生产集群通常开启权限，部署指南示例是：

```bash
hdfs dfs -ls /warehouse
hdfs dfs -mkdir -p /warehouse/ods_binlog /warehouse/ods /warehouse/ads
hdfs dfs -chmod -R 775 /warehouse
```

**可能原因**：运行用户不是目录属主；缺 `/warehouse/progress`、`/warehouse/checkpoints`；`LAKE_ROOT` 与 `WAREHOUSE_HDFS_ROOT` 不一致；WebHDFS 用户 `WEBHDFS_USER` 无写权限。

**如何确认**：

```bash
hdfs dfs -ls /warehouse
hdfs dfs -ls /warehouse/ods_binlog /warehouse/ods /warehouse/progress
echo "$LAKE_ROOT $WAREHOUSE_HDFS_ROOT $WEBHDFS_USER"
```

进度写入走 WebHDFS。`LAKE_ROOT` 不是 `hdfs://` 时会报：

```text
expected hdfs:// root, got ...
```

CREATE 未返回重定向时：

```text
WebHDFS CREATE did not redirect: ...
```

**处理**：为作业用户授予仓库根读写执行权限，建齐 `ods_binlog`、`ods`、分层目录、`progress`、`checkpoints`。改正 `WEBHDFS_ENDPOINT` 与 `WEBHDFS_USER`。

**预防**：服务器 `health` 必须看到 `HDFS ls` 为 OK。生产权限按集群规范设置，不要照搬本地 `777`。

### 6.3 DataNode 主机名导致本机 Spark 读 HDFS 失败

**现象**：宿主机上的 PySpark merge 能列出 NameNode，但读 block 失败。典型现象是连到容器内部主机名或错误地址。

**可能原因**：本地 `dfs.datanode.hostname=localhost`，容器内客户端与宿主机客户端看到的地址不同。E2E 在宿主机跑 merge 时设置了 `SPARK_DFS_CLIENT_USE_DATANODE_HOSTNAME=true`。`create_spark()` 默认该值为 `false`，除非环境变量打开。

**如何确认**：

```bash
echo "$SPARK_DFS_CLIENT_USE_DATANODE_HOSTNAME"
docker exec cdc-warehouse-hdfs-datanode hdfs dfs -ls /warehouse
```

**处理**：宿主机访问本地 Docker HDFS 时，按 E2E 设置 `SPARK_DFS_CLIENT_USE_DATANODE_HOSTNAME=true`。生产按集群 DNS 配置，不要照搬该开关。

**预防**：区分“容器内 `hdfs://hdfs-namenode:8020`”和“宿主机 `hdfs://localhost:8020`”。

---

## 7. Hive 分区未注册（MSCK）

**现象**：HDFS 上已有 `dt=YYYY-MM-DD` 目录，但 Hive 查询当天行数为 0，或 smoke 出现：

```text
[WARN] Hive ODS count query failed: ...
[WARN] Hive ADS count query failed: ...
```

`prod_smoke.sh` 把 Hive count 失败记为 WARN，不直接让 `fail` 加一。HDFS 分区缺失同样是 WARN：

```text
[WARN] ODS snapshot partition missing: ...
```

**可能原因**：外部表按 `dt` 分区，Spark 直接写 HDFS 目录后，Metastore 不会自动增加分区。必须 `MSCK REPAIR TABLE` 或 `ALTER TABLE ... ADD PARTITION`。

本地 E2E 在 merge 后执行：

```sql
msck repair table ods_binlog.ods_binlog_basiccomment_avatar_commentbatchsource_di;
msck repair table ods.ods_basiccomment_avatar_commentbatchsource_dic;
```

分层之后还会 repair `dim` / `dwd` / `dws` / `dwt` / `ads` 相关表。生产检查清单写明：`Hive partitions can be repaired with msck repair table`。

**如何确认**：

```bash
hdfs dfs -ls /warehouse/ods/db=basiccomment/table=avatar_commentbatchsource
beeline -u "$HIVE_JDBC_URL" -e "show partitions ods.ods_basiccomment_avatar_commentbatchsource_dic;"
beeline -u "$HIVE_JDBC_URL" -e "select count(1) from ods.ods_basiccomment_avatar_commentbatchsource_dic where dt='2026-07-07';"
```

**处理**：

```sql
msck repair table ods_binlog.ods_binlog_basiccomment_avatar_commentbatchsource_di;
msck repair table ods.ods_basiccomment_avatar_commentbatchsource_dic;
msck repair table ads.ads_comment_dashboard_1d;
```

其他表按 `warehouse/sql/*/ddl/*.sql` 中的表名同样 repair。

**预防**：每日 layers 写完 HDFS 后把 MSCK 纳入调度。不要只看 HDFS 目录判断 Hive 可查。

Hive 起不来时，本地还可能看到 metastore 初始化失败。`hive-server` 在 Derby 库不存在时会跑 `schematool -dbType derby -initSchema`。具体 SQLException 以容器日志为准。

---

## 8. 时区不一致

当前 `main` 的约定：

| 位置 | 时区 |
| --- | --- |
| `warehouse/spark_runtime/session.py` | `spark.sql.session.timeZone=Asia/Shanghai` |
| `streaming/offline_sink/pyspark_kafka_to_hdfs.py` 的 `from_unixtime(ts, "yyyy-MM-dd")` | 跟随上述 Spark 会话时区，得到 **事件日** `dt` |
| `scripts/bootstrap_mysql_table.py` | `timezone(timedelta(hours=8))`，与上海时间对齐 |
| `deploy/run_job.sh` 默认 `biz_dt` | `TZ=Asia/Shanghai` 的昨天 |
| `scripts/spark_sql_ods_merge_daily.py` 默认 `biz_dt` | UTC+8 的昨天 |
| `deploy/server/run_daily_merge.sh` | `export TZ=Asia/Shanghai` |
| `cdc-daily-merge.timer` | `OnCalendar=*-*-* 02:30:00 Asia/Shanghai` |
| Compose 中 MySQL/Kafka/Maxwell/Spark/Admin/HDFS/Hive | `TZ=Asia/Shanghai`，JVM 多为 `-Duser.timezone=Asia/Shanghai` |
| JDBC | `serverTimezone=Asia/Shanghai` |
| DolphinScheduler 客户端 | `"timezoneId": "Asia/Shanghai"` |
| `cdc-monitor.timer` | `OnCalendar=*-*-* 04:00:00`（**未**写时区，跟随 systemd 系统时区） |
| `prod_smoke.sh` 默认 `biz_dt` | `date -d yesterday +%F`（跟随**当前 shell** 时区） |
| `scripts/run_e2e_hdfs_pipeline.sh` 默认 `biz_dt` | 本机 `date.today()` 的昨天（未强制上海） |
| `ops-refresh` 容器 | `TZ: CST-8` |

订单样例文档写明：默认采集会话和 MySQL bootstrap 使用上海时间；伦敦时间只用于该样例。ODS 快照分区仍按业务列（如 `ctime`）的日期，不是事件日。

**现象**：

- 同一批事件落到错误的 `ods_binlog/dt=`。
- 02:30 的 timer 与手工 `daily-merge` 使用的“昨天”差一天。
- `prod_smoke.sh` 检查的 `biz_dt` 与 merge 实际处理的日期不一致。
- delay gate 出现 `event timestamp is in the future`。
- Admin 与 MySQL 时间显示偏差。典型现象是 JDBC 时区警告，以驱动日志为准。

**可能原因**：作业进程没有 `TZ=Asia/Shanghai`；Spark 会话被外部配置改掉；宿主机是 UTC 或其他时区；把样例的 Europe/London 用到了生产采集；监控 timer 与 merge timer 不在同一时区。

**如何确认**：

```bash
timedatectl
echo "TZ=$TZ"
TZ=Asia/Shanghai date
date -d yesterday +%F
.venv/bin/python - <<'PY'
from datetime import datetime, timedelta, timezone
print((datetime.now(timezone(timedelta(hours=8))).date() - timedelta(days=1)).isoformat())
PY
systemctl cat cdc-daily-merge.timer
systemctl cat cdc-monitor.timer
```

在 Spark 里确认：

```python
spark.conf.get("spark.sql.session.timeZone")
```

当前验收测试断言该值为 `Asia/Shanghai`。

**处理**：生产作业与 MySQL 会话统一到当前 `main` 的上海时间。手工补数时显式传入 `biz_dt`，不要依赖未设时区的 `date -d yesterday`。校正 NTP。

**预防**：服务器使用 `deploy/server/run_daily_merge.sh` 或带上海时区的 timer。文档和 smoke 命令里的日期与 merge 使用同一 `biz_dt`。

PR #4 合并后，采集、timer 和调度将改用业务时区（PR 说明默认 `Europe/London`），湖目录会记录 `_business_timezone`，缺失或不一致的标记会被拒绝。已有上海分区的湖不能在未迁移的情况下直接混用新时区。该行为以合并后的代码为准。

---

## 9. Spring Boot Admin 与 MySQL 元数据库

### 9.1 启动校验失败

生产 profile 打开校验。代码原文：

```text
Invalid warehouse.project-root: ...
Missing required ops dir: ...
ADMIN_PASS must be changed when public actions are disabled
JWT_SECRET must be at least 32 characters
JWT_SECRET must not use a default value
```

MySQL 不可达时，`jdbcTemplate.queryForObject("select 1", Integer.class)` 失败，异常类型和句子以 Spring/JDBC 日志为准。典型现象包括连接失败、认证失败、库不存在。

`healthcheck.sh`：

```text
[FAIL] admin jar missing, run deploy/server/install.sh
[WARN] admin HTTP not reachable on port 8080
[FAIL] MySQL select 1 failed
```

本地：

```text
[FAIL] SpringBoot dashboard http://localhost:8080/api/dashboard
```

运行期还可能看到：

```text
No table metadata from MySQL and fallback is disabled
```

**可能原因**：`WAREHOUSE_PROJECT_ROOT` 下没有 `metadata/`；未建 `data/ops`；仍使用 `admin123`；`JWT_SECRET` 太短或含 `default-secret`；`schema.sql` 未导入；`DB_HOST`/`DB_PASSWORD` 错误；8080 被占用。

**如何确认**：

```bash
journalctl -u cdc-admin.service -n 200 --no-pager
ls /opt/cdc-warehouse-platform/metadata
ls /opt/cdc-warehouse-platform/data/ops
mysql -h "$DB_HOST" -P "${DB_PORT:-3306}" -u "$DB_USER" -p -e 'select 1' "$DB_NAME"
```

**处理**：按 `deploy/server/admin.env.example` 填写；导入：

```bash
mysql -h MYSQL_HOST -P 3306 -u cdc_admin -p cdc_warehouse_admin \
  < platform/springboot-admin/src/main/resources/schema.sql
mysql -h MYSQL_HOST -P 3306 -u cdc_admin -p cdc_warehouse_admin \
  < platform/springboot-admin/src/main/resources/data.sql
```

然后重启 `cdc-admin.service`。

**预防**：先 `control.sh preflight`。生产保持 `SPRING_PROFILES_ACTIVE=prod`、`WAREHOUSE_ACTIONS_PUBLIC_ENABLED=false`。

### 9.2 任务锁与重复执行

**现象**：

```text
task already pending or running: <taskName>
```

**可能原因**：同名任务仍在 PENDING/RUNNING；上次进程被杀但锁未释放。

**如何确认**：查看 Admin `/tasks` 与 MySQL `task_execution`。

**处理**：等任务结束或按平台取消后再提交。不要并行对同一张表做 bootstrap 与 merge。

**预防**：用平台任务入口，避免脚本与页面同时写同一张 ODS 表。

---

## 10. 服务器安装与 systemd

### 10.1 非 root 安装

**现象**：

```text
run as root: sudo deploy/server/install.sh
```

缺文件时：

```text
missing required file: ...
```

**处理**：用 `sudo deploy/server/install.sh`。先 `deploy/server/install.sh --dry-run` 预演。

### 10.2 env 文件

**现象**：

```text
missing env file: /etc/cdc-warehouse/admin.env
FAIL DB_PASSWORD is empty or placeholder
FAIL SOURCE_MYSQL_MODE must be direct in production
FAIL WAREHOUSE_ACTIONS_PUBLIC_ENABLED must be false in production
FAIL ADMIN_PASS must not use default admin123
FAIL JWT_SECRET must be at least 32 characters
FAIL project root missing: ...
```

`deploy/run_job.sh --env-file`：

```text
missing env file: ...
```

**处理**：从 example 复制后改掉所有 `<change-me>` 和 `<...>` 占位符。安装脚本不会覆盖已有 `/etc/cdc-warehouse/*.env`。

**预防**：权限保持 `root:cdc` 与 `640`。

### 10.3 服务反复重启

`cdc-spark-streaming.service` 与 `cdc-admin.service` 使用 `Restart=always`、`RestartSec=10`。

**如何确认**：

```bash
systemctl status cdc-spark-streaming.service --no-pager
journalctl -u cdc-spark-streaming.service -n 200 --no-pager
```

先按第 3、6 节排除 Kafka、checkpoint、HDFS，再考虑 Spark 包和权限。

---

## 11. CI：ubuntu-latest 缺少 Python 3.8 / 3.9

**现象**：把 workflow 的 `runs-on` 改回 `ubuntu-latest` 后，`python-tests` 在 3.8 或 3.9 矩阵上失败。`actions/setup-python` 的具体报错以 Actions 日志为准。典型现象是找不到对应版本的 CPython 构建。

当前 `.github/workflows/ci.yml` 注释原文：

```text
# ubuntu-latest is Ubuntu 26.04, which has no setup-python builds for 3.8 or 3.9.
runs-on: ubuntu-24.04
```

矩阵仍是 `'3.8', '3.9', '3.10', '3.11'`。Java、lint、deploy-config 作业同样跑在 `ubuntu-24.04`。

**可能原因**：GitHub `ubuntu-latest` 已指向 Ubuntu 26.04，`setup-python` 不再提供 3.8/3.9。

**如何确认**：查看失败 job 的 `runs-on` 与 `Set up Python 3.8` / `3.9` 步骤日志。

**处理**：保持 `runs-on: ubuntu-24.04`，直到 3.8/3.9 不再需要，或矩阵去掉这两个版本。

**预防**：不要在未改矩阵的情况下把 runner 改回 `ubuntu-latest`。本手册的文档变更不应改 CI 矩阵。

`deploy-config-checks` 会跑 `python3 scripts/validate_deployment_config.py`，检查部署文档代码围栏是否成对、env example 必填项、以及文档是否包含 `control.sh preflight`。文档改坏围栏会导致：

```text
docs/deployment_guide_zh.md: unmatched markdown code fence
```

成功时打印：

```text
deployment config checks ok
```

---

## 12. 实时 Kudu / Impala（可选）

仅在 `REALTIME_STREAMING_ENABLED=true` 时启用 `cdc-realtime-streaming.service`。

**现象**（代码原文）：

```text
impyla not installed
impyla not installed. Run dry-run or install impyla thrift-sasl.
realtime table is not registered: <db.table>
missing primary key ...
```

preflight 在开关打开但缺变量时：

```text
FAIL IMPALA_HOST is empty or placeholder
FAIL KUDU_MASTERS is empty or placeholder
FAIL REALTIME_STREAMING_CHECKPOINT is empty or placeholder
```

Kudu/Impala 路径已弃用，见 README 支持范围。实时 checkpoint 的 data loss 处理与离线采集相同：`failOnDataLoss=true`。

---

## 13. 建议排查顺序

1. `preflight` / `check_dependencies` / 容器或 systemd 状态。
2. MySQL `select 1`、Kafka topic 列表、HDFS `ls`、Hive `show databases`。
3. Maxwell 日志与 Kafka 抽样，确认 `ods_binlog` 事件日分区。
4. Spark 采集日志、checkpoint、`PROGRESS_ROOT`。
5. delay gate 原文 reason；不要忽略 `skipped:no_binlog_partition`。
6. ODS 目录是否残留 `_pending_` / `_committed_`；先恢复再跑 layers。
7. `msck repair table` 后再查 Hive count。
8. 核对 `biz_dt` 与 Asia/Shanghai（当前 `main`）。

本地可丢弃环境需要推倒重来时，部署指南给出的清理命令是：

```bash
docker compose -f docker/docker-compose.yml -f docker/docker-compose.hive.yml down -v
rm -rf data/hdfs data/hive data/checkpoints data/progress data/ops
```

生产禁止用这组命令清理。
