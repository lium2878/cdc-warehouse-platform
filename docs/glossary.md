# 术语表 / Glossary

本表解释本仓库文档和代码里反复出现的术语。每条给出中文名、英文名，以及**本项目当前如何使用该词**。定义来自现有代码、文档和 ADR，不补充仓库未实现的行为。

实现尚未落地的能力标为 **计划中**，并链到 [ROADMAP](../ROADMAP.md) 对应阶段。开放中的 [PR #4](https://github.com/lium2878/cdc-warehouse-platform/pull/4) 若改变门禁或时区，以 `main` 上已合并的代码为准。

相关入口：[架构](architecture.md) · [Binlog 合并](binlog_merge.md) · [数仓分层](warehouse_layers.md) · [ADR](adr/) · [订单样例](../examples/uk_orders/README.md)

## 目录

- [接入与事件](#接入与事件)
- [位点、进度与门禁](#位点进度与门禁)
- [合并、删除与发布](#合并删除与发布)
- [日期、时区与重跑](#日期时区与重跑)
- [数仓分层与建模](#数仓分层与建模)
- [后端与平台](#后端与平台)

## 接入与事件

### 变更数据捕获 / CDC

把源库的插入、更新、删除变成可消费的变更事件，再还原成当前状态表。

本项目用 Maxwell 读取 MySQL binlog，写入 Kafka 主题 `cdc.incremental.binlog`，再由 Spark Structured Streaming 落到 `ods_binlog`。每日 PySpark 合并把这些事件和旧 ODS 快照合成当前快照。见 [README 架构](../README.md#architecture)、[docker/maxwell/config.properties](../docker/maxwell/config.properties)、[ADR 0002](adr/0002-merge-strategy.md)。

### 二进制日志 / binlog

MySQL 记录行变更的日志。CDC 采集器按该日志产生事件。

本项目不直接解析 MySQL 原始 binlog 文件。Maxwell 输出 JSON 事件；仓库把这些事件存进 Hive 库 `ods_binlog` 下的 Parquet 表，例如 [`ods_binlog_trade_order_info_di`](../warehouse/sql/ods_binlog/ddl/ods_binlog_trade_order_info_di.sql)。合并算法见 [binlog_merge.md](binlog_merge.md)。

### Maxwell 事件字段 / Maxwell event fields

Maxwell JSON 里描述一次变更的公共字段。本仓库 Spark 解析使用 [`maxwell_schema()`](../warehouse/spark_runtime/maxwell_schema.py)：`database`、`table`、`type`、`ts`、`position`、`xid`、`data`、`old`。

| 字段 | 本项目用法 |
| --- | --- |
| `database` / `table` | 源库、源表。采集按 `db`/`table` 分区写入 `ods_binlog`。 |
| `type` | 事件类型。合并识别 `insert`、`bootstrap-insert`、`update`、`delete`；其他类型会使合并失败。 |
| `ts` | Maxwell 事件时间戳（秒）。采集用它计算**事件日** `dt`；延迟门禁用已提交增量事件的最大 `ts` 作为 `latest_event_ts`。合并排序**不**使用 `ts`。 |
| `xid` | Hive DDL 注释为 MySQL transaction id。事件 Parquet 和 `raw_json` 会保存它。当前 PySpark 合并排序不读取 `xid`。MySQL 导出的 bootstrap 事件会写入从 1 递增的合成 `xid`，见 [`build_bootstrap_events`](../ingestion/bootstrap/mysql_bootstrap.py)。 |
| `position` | Maxwell 输出的 MySQL binlog 位点，格式为 `文件前缀.序号:偏移`。Docker Maxwell 配置了 `output_binlog_position=true`。位点保存在 `raw_json` 中；Hive `ods_binlog` DDL 没有单独的 `position` 列。仅在启用位点快照后，合并才用它过滤快照前事件。 |
| `data` / `old` | 变更后的完整行，以及更新前的旧值。Hadoop 合并要求完整行事件，业务列从 `data` 取出。 |

样例事件见 [examples/uk_orders/events.jsonl](../examples/uk_orders/events.jsonl)。

### 版本列 / version (`ver`)

源表上用来判断哪一行更新的整数版本。表元数据的 `version_column` 指向该列；当前三张接入表都使用 `ver`，见 [metadata/tables/trade.order_info.json](../metadata/tables/trade.order_info.json)。

合并按主键分组后，先比较版本，版本高者胜。版本为空或无法转成整数时，合并拒绝该事件。见 [`latest_by_key`](../warehouse/spark_runtime/cdc.py)。

### 操作类型排序 / `binlog_type` ordering

把 Maxwell `type` 映射成整数优先级，用来打破**同一版本**上的平局：

```text
insert / bootstrap-insert = 1
update                    = 2
delete                    = 3
```

规则是：更高版本优先；版本相同时，更高的 `binlog_type` 优先，即 delete > update > insert。只按 `ver` 排序无法区分同版本的更新和删除。见 [`prepare_changes`](../warehouse/spark_runtime/cdc.py)、[binlog_merge.md](binlog_merge.md)、[ADR 0002](adr/0002-merge-strategy.md)。

Databricks 路径计划使用同一优先级，排序表达式为 `SEQUENCE BY STRUCT(ver, binlog_type)`。见下文 [AUTO CDC / SEQUENCE BY](#auto-cdc--sequence-by)。

### 引导插入 / bootstrap-insert

全量快照写成的 Maxwell 风格事件，`type` 为 `bootstrap-insert`。优先级与 `insert` 相同，都是 1。

[`scripts/bootstrap_mysql_table.py`](../scripts/bootstrap_mysql_table.py) 把 MySQL 全量行包装成这类事件，写入对应事件日的 `ods_binlog`。启用 `_snapshot_position` 后，合并会忽略全部 `bootstrap-insert`，只保留位点及之后的增量。见 [订单样例：MySQL 位点模式](../examples/uk_orders/README.md#mysql-位点模式)。

## 位点、进度与门禁

### 位点 / offset / position

中文文档里的「位点」会同时出现在 MySQL 和 Kafka 语境中。二者不是同一个值，也不能互相替代。

**MySQL binlog position（Maxwell `position`）**  
源库二进制日志中的位置，形如 `mysql-bin.000123:456`。[`warehouse/binlog_position.py`](../warehouse/binlog_position.py) 按文件前缀、文件序号和偏移解析。启用 `--with-position` 时，一致性快照把 `SHOW MASTER STATUS` 的结果写入 ODS 表目录下的 `_snapshot_position`。合并按数字比较文件序号和偏移，保留**等于或晚于**该位点的增量，并丢弃更早事件和全部 `bootstrap-insert`。该位点**不是** Kafka offset，也不能证明 Kafka 消费没有缺口。见 [订单样例：MySQL 位点模式](../examples/uk_orders/README.md#mysql-位点模式)。

**Kafka offset**  
某个 Kafka 分区内消息的序号。Spark Structured Streaming 用 checkpoint 记录已消费 offset；新 checkpoint 默认从 `earliest` 开始。见 [`pyspark_kafka_to_hdfs.py`](../streaming/offline_sink/pyspark_kafka_to_hdfs.py)、[README 升级说明](../README.md#upgrading-existing-jobs)。Doris 实验的 Routine Load 使用 `OFFSET_BEGINNING`，见 [realtime/doris/orders.sql](../realtime/doris/orders.sql)。

当前每日合并门禁看的是表级最大事件时间和进度分区日期，**不是**各 Kafka 分区 offset。表级时间戳不能证明所有 Kafka 分区已经追平。按分区核对 Kafka offset 的门禁仍在 [PR #4](https://github.com/lium2878/cdc-warehouse-platform/pull/4)，对应 [ROADMAP 第一期](../ROADMAP.md)「验证 Kafka 各分区进度、低频表和保留期缺口」。

### 水位 / watermark

本仓库几乎不使用 Spark Structured Streaming 的事件时间 watermark（代码中没有 `withWatermark`）。

代码里唯一直接写到 watermark 的地方，是 bootstrap 写入注释：快照不得推进增量 CDC 水位。见 [`scripts/bootstrap_mysql_table.py`](../scripts/bootstrap_mysql_table.py)。实际进度由 [`delay_gate.write_progress`](../warehouse/jobs/delay_gate.py) 记录：只有已提交的 `insert`/`update`/`delete` 才更新表级 `latest_event_ts` 和 `partition_dt`。bootstrap 事件不会走这条进度更新。

因此，阅读本仓库时，「水位」应理解成**已提交增量进度**，不要把它当成 Spark watermark，也不要把它当成 MySQL `position` 或 Kafka offset。

### 检查点 / checkpoint

流任务用来记住消费进度、以便重启后续跑的状态目录或文件。

- 离线 Kafka → HDFS 作业把 Spark checkpoint 写到 `SPARK_STREAMING_CHECKPOINT`（默认湖根下 `checkpoints/offline_sink`）。已提交文件进度使用同一主 checkpoint 下的 `committed-progress-v2`。见 [`deploy/run_job.sh`](../deploy/run_job.sh)、[`track_committed_files`](../streaming/offline_sink/pyspark_kafka_to_hdfs.py)。
- 实时 Kudu 作业使用独立的 `REALTIME_STREAMING_CHECKPOINT`。Kudu/Impala 已弃用，见 [ADR 0003](adr/0003-realtime-serving.md)。
- 较简单的文件消费者使用 [`FileCheckpoint`](../streaming/common/checkpoint.py)，按 topic 保存一个 offset。

已有 checkpoint 必须保留。不要为了改默认 `startingOffsets` 而删除现有 checkpoint。见 [README](../README.md#upgrading-existing-jobs)。

### 引导加载 / bootstrap

首次把源表当前全量装进仓库，使 ODS 快照包含历史行，而不只包含接入之后的增量。

本项目有两条入口：

1. MySQL 导出：[`ingestion/bootstrap/mysql_bootstrap.py`](../ingestion/bootstrap/mysql_bootstrap.py) 与 [`scripts/bootstrap_mysql_table.py`](../scripts/bootstrap_mysql_table.py)，生成 `bootstrap-insert` 事件。
2. Maxwell bootstrap 配置：[`ingestion/bootstrap/bootstrap_maxwell.properties`](../ingestion/bootstrap/bootstrap_maxwell.properties)，主题为 `cdc.bootstrap.binlog`。

首次接入使用 `scripts/onboard_table.py --bootstrap --merge-bootstrap`。已有 ODS 目录时拒绝初始化；覆盖已有快照必须走显式重放。仅有 bootstrap、没有业务日之后的已提交增量时，每日门禁不会放行。见 [订单样例：全量与增量切换](../examples/uk_orders/README.md#全量与增量切换)、[README](../README.md#core-merge-rule)。

### 一致性快照 / consistent snapshot

在源库上取得某一时刻的全表内容和对应 binlog 位置，使随后增量可以从该位置接上。

默认关闭。启用后，[`consistent_snapshot`](../ingestion/bootstrap/mysql_bootstrap.py) 要求 MySQL 8.0、InnoDB、直连同一主库：短暂 `LOCK TABLES ... READ`，另一连接 `START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY`，记录 `SHOW MASTER STATUS`，再扫描全表。位点写入 `_snapshot_position`。限制和切换步骤见 [订单样例：MySQL 位点模式](../examples/uk_orders/README.md#mysql-位点模式)、[README 快照集成测试](../README.md#snapshot-integration-test)。

未启用位点模式时，bootstrap 仍可导出全表，但不记录该一致性位点。

### 延迟门禁 / delay gate

每日 ODS 合并开始前，检查该表同步进度是否达到阈值，避免在增量尚未落到湖里时覆盖快照。

生产每日任务调用 [`can_merge(..., require_committed=True, after_day=biz_dt)`](../warehouse/jobs/delay_gate.py)：

- 必须存在 `source=parquet` 的已提交进度；
- `partition_dt` 必须**晚于**要合并的业务日/事件日；
- `latest_event_ts` 距当前时间默认不超过 `DELAY_GATE_MAX_SECONDS`（每日任务默认 1800 秒）；
- 事件时间超前超过 60 秒也会拒绝。

低频表若没有更新的已提交事件，门禁会继续等待。bootstrap 本身不能推进该进度。命令行检查见 [`check_delay_gate.py`](../warehouse/jobs/check_delay_gate.py)。说明见 [binlog_merge.md](binlog_merge.md)、[代码导读](code_walkthrough_zh.md)。

当前门禁**不**检查每个 Kafka 分区是否追平。该完整性检查仍在 [PR #4](https://github.com/lium2878/cdc-warehouse-platform/pull/4) 和 [ROADMAP 第一期](../ROADMAP.md)。

### 完整性门禁 / completeness gate

确认某一业务日的输入和下游分区已经齐备，再继续合并或验收。

本仓库里和「完整性」直接相关、且已经存在的检查有两类：

1. 每日合并若找不到该日 `ods_binlog` 分区，会跳过该表并记录 `skipped:no_binlog_partition`，见 [`spark_sql_ods_merge_daily.py`](../scripts/spark_sql_ods_merge_daily.py)。
2. [`monitors/partition_monitor.py`](../monitors/partition_monitor.py) 按 `biz_dt` 检查 ODS 到 ADS 各层分区是否存在。

跨 Kafka 分区的消费完整性门禁尚未进入 `main`。[订单样例](../examples/uk_orders/README.md#上线前注意) 写明「Kafka 分区完整性检查尚未实现」。计划中的按分区 Kafka 门禁见 [PR #4](https://github.com/lium2878/cdc-warehouse-platform/pull/4) 与 [ROADMAP 第一期](../ROADMAP.md)。

## 合并、删除与发布

### 墓碑 / tombstone

删除获胜后留下的标记，用来阻止更旧或同版本的迟到更新把已删行重新变成可见行。

Hadoop Parquet 路径把获胜删除的主键、版本和分区写到 ODS 分区下的隐藏目录 `_deleted`。业务查询读到的是去掉删除行之后的快照；再次合并时，这些标记以 `binlog_type=3` 重新参加排序。墓碑不按时间过期，直到更高版本替换它们，或一次显式快照替换丢掉 `_deleted`。见 [`pyspark_ods_merge.py`](../warehouse/jobs/pyspark_ods_merge.py)、[ADR 0002](adr/0002-merge-strategy.md)、[订单样例](../examples/uk_orders/README.md)。

Delta 状态表保留删除行，通过 `live()` 过滤 `binlog_type != 3`。Doris 实验把删除行留在 Unique Key 状态表，业务查询走过滤 `event_type <> 'delete'` 的视图。见 [`spark_backends.py`](../warehouse/storage/spark_backends.py)、[realtime/doris/README.md](../realtime/doris/README.md)。

Databricks 计划用 AUTO CDC 墓碑，保留期由 `pipelines.cdc.tombstoneGCThresholdInSeconds` 控制，必须覆盖允许的迟到和重放窗口。该路径属于 [ROADMAP 第二期](../ROADMAP.md)，见 [ADR 0002](adr/0002-merge-strategy.md)。

### 迟到或乱序事件 / late or out-of-order event

到达顺序或事件日晚于其版本所代表的变更顺序。例如先合并了删除，后来又读到同一主键的旧更新；或 7 月 2 日的事件去改 7 月 1 日创建的订单。

本项目不按到达时间或 `ts` 决定胜负，而按主键、`ver`、`binlog_type` 排序。迟到的旧版本不能覆盖更高版本；同版本时删除优先。删除墓碑留下后，后续批次里的旧更新不能让该行重新可见。订单样例包含退款、删除和迟到更新，见 [examples/uk_orders/README.md](../examples/uk_orders/README.md)。事件时间迟到后，仍需重跑对应**事件日**。

验收用例（各后端共用）：同一主键先写入 v10 更新，再写入 v10 删除，随后在后续批次重放 v10 更新和 v9 更新；业务查询必须保持该行不可见。见 [ADR 0002](adr/0002-merge-strategy.md)、[ROADMAP](../ROADMAP.md)。

### 重放 / replay

把已经出现过的快照或事件再次写入，用于初始化、修复或验收。

本仓库里「重放」至少有三种具体操作：

1. **快照重放**：`scripts/bootstrap_mysql_table.py --replace-binlog --replace-ods`。先暂停同表合并并备份。非空快照写完后整表替换；空输入禁止覆盖。重放会移除旧 `_deleted` 标记，不能盲目补跑快照之前的历史事件。见 [订单样例](../examples/uk_orders/README.md#全量与增量切换)。
2. **事件文件重放**：[`warehouse/replay/replay_runner.py`](../warehouse/replay/replay_runner.py) 按库表和时间窗过滤 JSONL 事件，并给输出加上 `_replay: true`。管理台 `/replay` 走 Maxwell bootstrap/replay 记录，见 [springboot_mysql.md](springboot_mysql.md)。
3. **合并验收中的重放**：ADR 验收用例在后续批次再次送入旧版本事件，检查墓碑是否仍然生效。

迟到重放不得复活删除行，这是第一期退出条件之一。见 [ROADMAP](../ROADMAP.md)。

### 分区发布 / partition publish

Hadoop Parquet 路径用同文件系统目录改名，把合并结果发布成 ODS 分区。实现是 [`warehouse/storage/partition_publish.py`](../warehouse/storage/partition_publish.py)。要求每张表单写者。两次改名不提供跨分区读隔离。

发布过程使用三类隐藏目录：

| 名称 | 含义 |
| --- | --- |
| `_stage_<dt>_<run>` | 某一业务日的新分区先写到这里，尚未替换线上 `dt=<dt>`。 |
| `_pending_<run>` | 本批次的撤销日志。旧分区被移入 `old_<date>`；原先不存在的分区记为 `new_<date>`。恢复时若仍看到 `_pending_<run>`，说明批次尚未提交，需要滚回旧版本（含墓碑）。 |
| `_committed_<run>` | `_pending_<run>` 改名为 `_committed_<run>` 是提交点。提交之后只剩清理；恢复不得再滚回。 |

启动合并或跑分层前会先 `recover`。未决的 `_pending_*` 会阻止分层任务读取 ODS。详见 [binlog_merge.md 恢复](binlog_merge.md#recovery)。

该目录交换是当前机制。 [ROADMAP 第三期](../ROADMAP.md) 计划用 Iceberg `MERGE INTO` 和原子提交替换它；在那之前，`partition_publish` 恢复仍是中断发布的保障。见 [ADR 0002](adr/0002-merge-strategy.md)。

## 日期、时区与重跑

### 业务日期 / business date

按业务含义切分的日期，通常来自表元数据的 `partition_column`（当前接入表为 `ctime` 的前 10 位）。ODS 快照按这个日期分区。一次事件日合并会找出事件影响到的业务日期，只重写这些 ODS 分区。见 [README 核心合并规则](../README.md#core-merge-rule)、[`prepare_changes`](../warehouse/spark_runtime/cdc.py)。

每日任务参数也叫 `biz_dt`。对 `daily-merge` 来说，它首先是要读取的 **`ods_binlog` 事件日**；合并再根据分区列得到受影响的 ODS 业务日期。分层 SQL 则把 `${biz_dt}` 当作各层输出分区。调度示例默认处理 T-1。见 [`scripts/spark_sql_ods_merge_daily.py`](../scripts/spark_sql_ods_merge_daily.py)、[`deploy/server/run_daily_merge.sh`](../deploy/server/run_daily_merge.sh)。

### 事件日 / event day

`ods_binlog` 的 `dt` 分区。当前采集用 Spark `from_unixtime(ts, "yyyy-MM-dd")` 计算，会话时区为 `Asia/Shanghai`。见 [`event_day`](../streaming/offline_sink/pyspark_kafka_to_hdfs.py)、[`session.py`](../warehouse/spark_runtime/session.py)。bootstrap 写入使用相同的 UTC+8 日期，见 [`scripts/bootstrap_mysql_table.py`](../scripts/bootstrap_mysql_table.py)。

事件日和业务日期可以不同：7 月 2 日发生的更新，仍可能改写 7 月 1 日创建的订单分区。

### 业务时区 / business time zone

把时间戳解释成日历日时所采用的时区。

**当前 `main`：** 默认 Spark 会话和 MySQL bootstrap 使用上海时间（`Asia/Shanghai` / UTC+8）。每日合并的默认 `biz_dt` 也按 UTC+8 取昨天。订单样例单独使用 `Europe/London` 计算事件日，并注明伦敦时间只用于该样例。见 [订单样例](../examples/uk_orders/README.md)、[examples/uk_orders/project.json](../examples/uk_orders/project.json)。

**计划中：** [ROADMAP 第一期](../ROADMAP.md) 仍要求「固定业务时区并补跨日、夏令时测试」。[PR #4](https://github.com/lium2878/cdc-warehouse-platform/pull/4) 提议用 `BUSINESS_TIMEZONE`（默认 `Europe/London`）并在湖上记录 `_business_timezone`。这些改动尚未合并，不能当作当前行为。

### 幂等重跑 / idempotent rerun

同一输入再次执行，得到与上次相同的主键、版本、删除标记和业务结果。

合并按版本和 `binlog_type` 取最新行，因此在输入事件和旧快照不变时，重跑同一事件日应得到同一快照。进度文件只在更大的 `latest_event_ts` 出现时更新。HDFS 恢复验收要求：恢复后再重跑，主键、历史行、删除版本和金额与未中断基线一致。见 [binlog_merge.md](binlog_merge.md#hdfs-sigkill-acceptance)、[ROADMAP 第一期退出条件](../ROADMAP.md)。

目录交换仍要求单写者；重跑不能与 bootstrap、backfill 或分层读取并发。恢复**不会**自动重放错过的事件日，也不会自动重建下游历史。

### 回填 / backfill

按日期区间重新执行每日合并，补上漏跑或需要重算的分区。

[`scripts/table_ops.sh backfill <db> <table> <start_dt> <end_dt>`](../scripts/table_ops.sh) 对闭区间内每一天调用 `daily-merge`。管理台 `/table-ops` 提供分区回填入口。回填仍受每日延迟门禁约束；发布期间不要并发 bootstrap 或分层读取。见 [README 运维](../README.md#operations)、[binlog_merge.md](binlog_merge.md#recovery)。

[ROADMAP 第三期](../ROADMAP.md) 还计划「补跑单表及受影响下游，避免重复发布」。当前 `table_ops.sh backfill` 只重跑指定表的每日合并，不会自动重跑 DIM/DWD/DWS/DWT/ADS。

## 数仓分层与建模

### 操作数据存储事件层 / ODS binlog

原始 CDC 事件层。Parquet 路径为 `ods_binlog/db=.../table=.../dt=<事件日>`，列包括 `raw_json`、`data_json`、`old_json`。Hive 表示例：[`ods_binlog_trade_order_info_di`](../warehouse/sql/ods_binlog/ddl/ods_binlog_trade_order_info_di.sql)。见 [warehouse_layers.md](warehouse_layers.md)。

### 操作数据存储快照层 / ODS

接近 MySQL 当前行的快照。路径为 `ods/db=.../table=.../dt=<业务日期>`。删除行不出现在对外快照中，墓碑留在 `_deleted`。Hive 表示例：[`ods_trade_order_info_dic`](../warehouse/sql/ods/ddl/ods_trade_order_info_dic.sql)。

### 维度层 / DIM

共享维度。现有作业从 ODS 快照生成按日分区的维度表，例如 [`dim_user_info`](../warehouse/sql/dim/jobs/dim_user_info.sql)。JSON 模型按**当前快照**左关联维度，不做历史时点匹配。见 [订单样例](../examples/uk_orders/README.md#维表关联与血缘)。

### 明细事实层 / DWD

明细事实，含清洗和退化维度。现有 SQL 从当日 ODS 分区取数，例如 [`dwd_trade_order_detail_di`](../warehouse/sql/dwd/jobs/dwd_trade_order_detail_di.sql) 以订单为行，并左连用户名。

### 主题汇总层 / DWS

按主题做的日汇总。例如 [`dws_trade_user_1d`](../warehouse/sql/dws/jobs/dws_trade_user_1d.sql) 按 `user_id` 汇总当日订单数和金额。

### 主题宽表层 / DWT

截至当日的累计宽表。例如 [`dwt_trade_user_td`](../warehouse/sql/dwt/jobs/dwt_trade_user_td.sql) 用当日 DWS 加上一日 DWT 得到累计订单数和金额。

### 应用数据层 / ADS

面向报表的指标表。例如 [`ads_trade_dashboard_1d`](../warehouse/sql/ads/jobs/ads_trade_dashboard_1d.sql) 输出当日和累计 GMV 等指标。指标口径另见 [metrics.md](metrics.md)。

### 奖牌分层 / medallion (bronze / silver / gold)

Databricks/湖仓里常见的三层叫法：bronze 保留原始事件，silver 保存清洗后的当前状态，gold 保存面向消费的业务表。

本仓库 Hadoop 路径使用的是 ODS/DIM/DWD/DWS/DWT/ADS 名称，没有名为 gold 的库。能从现有材料直接对上的映射是：

| 奖牌层 | 本项目对应 |
| --- | --- |
| bronze | `ods_binlog` 原始 Maxwell 事件。Delta 示例的源表也叫 `main.bronze.cdc_events`。ROADMAP 第二期写「按需接入 Auto Loader 或 Kafka bronze」。 |
| silver | ODS 当前快照，或 Delta 示例中的 `main.silver.order_state`。ROADMAP/ADR 0003 写 Databricks 上 AUTO CDC 写入 silver。 |
| gold | 仓库未使用 gold 这个名字。面向业务的结果目前落在 DIM、DWD、DWS、DWT、ADS；Databricks 实时查询计划用 Databricks SQL 和 materialized views 对外提供。 |

见 [README Python SDK](../README.md#python-sdk)、[ROADMAP 第二期](../ROADMAP.md)、[ADR 0003](adr/0003-realtime-serving.md)、[warehouse_layers.md](warehouse_layers.md)。Databricks 奖牌分层落地属于第二期计划，本地开源 Delta 通过不等于工作区验收。

### 快照表命名 / snapshot table (`_dic` / `_di`)

接入代码按固定后缀生成表名，见 [`warehouse/onboarding.py`](../warehouse/onboarding.py)：

| 后缀 | 生成规则 | 本项目含义 |
| --- | --- | --- |
| `_di` | `ods_binlog_<db>_<table>_di` | 按事件日存放的增量 CDC 事件表。 |
| `_dic` | `ods_<db>_<table>_dic` | 按业务日期存放的 ODS 当前快照表。 |

下游 SQL 还使用 `_di`（DWD 日明细）、`_1d`（DWS/ADS 日表）、`_td`（DWT 截至当日累计）。这些后缀是本仓库的命名约定；代码没有另外展开英文全称。

### 缓慢变化维 / SCD1 / SCD2

SCD1 只保留当前值；SCD2 保留历史版本和有效期。

[ADR 0002](adr/0002-merge-strategy.md) 写明：当前状态数仓表是 SCD type 1，除非后续另有决定。ODS 快照和 JSON 模型的维度关联都按当前快照工作，不做历史时点匹配。Databricks AUTO CDC 文档中的墓碑保留说明涉及 SCD type 2；第二期验收必须在管道实际存储的 SCD 类型上证明删除行保持不可见。SCD2 历史表目前不是本仓库已交付能力。

### 事实粒度 / fact grain

事实表一行代表什么。

现有交易 DWD 一行是一笔订单在某个业务日分区中的明细，见 [`dwd_trade_order_detail_di.sql`](../warehouse/sql/dwd/ddl/dwd_trade_order_detail_di.sql)。订单 JSON 模型在 DWD 上声明 `unique: ["id"]`，粒度是订单，见 [metadata/models/uk_orders.json](../metadata/models/uk_orders.json)。DWS 把该明细汇总到 `dt + user_id`。评论 DWD 一行是一条评论批次，见 [`dwd_comment_batch_detail_di.sql`](../warehouse/sql/dwd/ddl/dwd_comment_batch_detail_di.sql)。

合并还假设主键和业务日期稳定：分区列变化不会自动把旧业务日分区里的行迁走。见 [README](../README.md#core-merge-rule)。

## 后端与平台

### AUTO CDC / SEQUENCE BY

**计划中，ROADMAP 第二期。** Databricks 路径不搬 Hadoop 上的自研合并引擎，而是生成 Lakeflow 管道，使用平台原生 AUTO CDC。排序必须是 `SEQUENCE BY STRUCT(ver, binlog_type)`（或 Python 的 `sequence_by=struct("ver", "binlog_type")`），不能只按 `ver`。删除用 `APPLY AS DELETE WHEN` / `apply_as_deletes` 标记。见 [ADR 0002](adr/0002-merge-strategy.md)、[ADR 0001](adr/0001-scope-and-supported-platforms.md)、[ROADMAP 第二期](../ROADMAP.md)。

当前仓库里的 Delta `MERGE INTO` 助手是本地开源 Delta 路径，README 写明它不是第二期 Databricks 产品路径。

### Doris Unique Key / 序列列

Doris 用 Unique Key 标识一行，从而支持按主键更新。Unique Key **本身不能**阻止旧事件覆盖新状态。

现有实验表 [`realtime/doris/orders.sql`](../realtime/doris/orders.sql) 使用 `UNIQUE KEY(id)`，序列列 `event_seq = ver * 4 + 操作优先级`（插入 1、更新 2、删除 3），表属性 `function_column.sequence_col`。删除行留在状态表，业务查询走视图。通用适配器见 [`realtime/doris/adapter.py`](../realtime/doris/adapter.py)。

Doris 目前仍是实验。 [ROADMAP 第三期](../ROADMAP.md) 计划把它变成 Hadoop 实时查询层，并沿用上述序列列和墓碑规则。见 [ADR 0003](adr/0003-realtime-serving.md)、[realtime/doris/README.md](../realtime/doris/README.md)。

### Iceberg MERGE INTO

**计划中，ROADMAP 第三期。** Hadoop 批处理层改用 Iceberg，以 `MERGE INTO` 和原子提交替换现在的目录交换发布。排序和墓碑规则保持不变。在此之前，中断发布仍靠 `partition_publish` 恢复。见 [ADR 0002](adr/0002-merge-strategy.md)、[ADR 0001](adr/0001-scope-and-supported-platforms.md)、[ROADMAP 第三期](../ROADMAP.md)。

当前代码里的 `MERGE INTO` 出现在 Delta 后端 [`spark_backends.py`](../warehouse/storage/spark_backends.py)，目标是 Delta 状态表，不是 Iceberg。

### Unity Catalog

**计划中，ROADMAP 第二期。** Databricks 路径把表放在 Unity Catalog。见 [ADR 0001](adr/0001-scope-and-supported-platforms.md)、[ROADMAP](../ROADMAP.md)。

当前 Delta 示例可以使用 `catalog.schema.table` 形式的名字，但 [订单样例](../examples/uk_orders/README.md#delta-lake) 写明尚未验证 Databricks 工作区和 Unity Catalog。

### Asset Bundles

**计划中，ROADMAP 第二期。** Databricks 部署使用 Asset Bundles 或 Jobs。见 [ADR 0001](adr/0001-scope-and-supported-platforms.md)、[README 支持范围](../README.md#support-scope)、[ROADMAP 第二期](../ROADMAP.md)。仓库目前没有 Asset Bundle 工程文件。
