# 英国零售订单验收

在仓库根目录使用安装了 PySpark 的 Python，要求可用的 Java 和全新的输出目录。无需 Kafka、MySQL 或 HDFS。

```bash
python3.9 -m warehouse.order_demo examples/uk_orders/project.json --output data/acceptance/orders
RUN_SPARK_ACCEPTANCE=1 python3.9 -m unittest discover -s tests -p test_orders_acceptance.py -v
```

也可在本地经典 Spark 中调用 `warehouse.order_demo.run_orders(spark, config_path, output)`。样例使用独立 SQL 会话，不停止调用方的 SparkContext。只用于小型合成数据，关闭了脱敏，验收时会将订单明细收集到 Driver。现有订单元数据使用 double，样例在清洗时转换为两位小数，真实财务接入须从源端保留定点精度。

## 数据和验收口径

- 配置引用已有 trade.order_info 表结构、输入文件和独立的预期结果。输入是模拟 Maxwell 消息，首日 bootstrap-insert 表示初始全量，后续两天为增量。
- 伦敦夏令时 00:30 的事件在 UTC 仍为前一天。ODS_BINLOG 按事件日落盘，ODS 按订单创建日写快照。主键、创建日必须稳定，事件提供完整行，相同主键和版本下同类型事件应有相同内容。
- 7 月 2 日更新 7 月 1 日的订单。同版本删除优先，7 月 3 日的旧更新不能复活删除行或覆盖退款。保留版本标记的隐藏目录 `_deleted` 必须跟随 ODS 分区备份。
- DWD 统一订单状态大小写、去空格。ADS 只统计最终状态为 PAID 的订单，按创建日汇总。预期 7 月 1 日 £40，7 月 2 日 £50。以 validation.json 对照订单键、版本、状态、金额和每日汇总，差异时非零退出。
- 故障测试故意损坏临时 Parquet，Spark 会打印读取失败日志。以 unittest 最终结果判断是否通过。

## 配置化建模

[订单模型](../../metadata/models/uk_orders.json) 只依赖一张 ODS 快照。先从仓库根目录做静态检查，无需启动 Spark：

```bash
python3 -m warehouse.sdk metadata/tables/trade.order_info.json --model metadata/models/uk_orders.json
```

- DWD：`transform` 支持 trim、upper_trim、decimal_18_2。清洗后检查 not_null、non_negative 和 unique（联合键），失败时抛出异常，不返回下游结果。非负检查不替代非空检查。
- DWS：`where` 为多个字段的等值条件，按 AND 组合。本例只保留 PAID，按 dt 和 user_id 汇总。count 只计指定字段的非空值。
- ADS：只能引用 DWS 分组字段及指标。本例按 dt 求和，7 月 1 日与 2 日各一笔实付订单。两层均支持 sum、count、count_distinct、min、max、avg。不要直接累加跨组去重数或平均值。
- CLI 检查结构和引用，字段实际类型及数据质量在 Spark 执行时检查。输入应为固定快照。build_layers 返回三个 DataFrame，不自动发布。样例分别写入 dwd/orders、dws/user_sales、ads/daily_sales，非跨层事务。现有生产每日 SQL 任务未切换到这个模型。

## 维表关联与血缘

[注册月份模型](../../metadata/models/uk_order_cohorts.json) 在订单快照上增加用户维度。运行上面的订单样例会同时读取合成数据 users.jsonl，生成 dim/users 和 ads/cohort_sales。预期 7 月 1 日来自 2 月注册用户的实付额为 £40，7 月 2 日来自 3 月注册用户的实付额为 £50，各有一名付费用户。

预览不需要 Spark，维表结构取自事实表元数据同目录下的 user.user_info.json：

```bash
python3 -m warehouse.sdk metadata/tables/trade.order_info.json --model metadata/models/uk_order_cohorts.json
```

输出的 `lineage.dependencies` 是各逻辑节点的直接上游列表，`lineage.fields` 记录字段来源、变换、关联键、分组和过滤条件。例如 ads.paid_gbp 来自 dws.user_paid_gbp，后者按 PAID 筛选并对 dwd.pay_amount 求和。这里只生成依赖，不会向 DolphinScheduler 注册任务。

接入已有 Spark DataFrame：

```python
from warehouse.model import build_layers

layers = build_layers(orders, "metadata/models/uk_order_cohorts.json",
                      dimensions={"user.user_info": users})
layers["ads"].orderBy("dt", "signup_month").show()
```

每个维度使用一个事实表外键和一个同类型的非空唯一维度键，按当前快照左关联，不做历史时点匹配。可声明多个独立维度。select 的键为输出名，值为维表字段名；month 转为 yyyy-MM。dim_users 只保留 id 和 signup_month。未匹配时保留事实行，维度字段为空；本模型通过 DWD not_null 强制 signup_month 非空。运行期间请固定各输入快照。

## 上线前注意

旧数据按创建时间分区，代码不会迁移已有数据。切换前记录源端位点、备份快照及 checkpoint，在隔离目录按事件时间重放或重新初始化，按主键和金额对账通过后再切换。不能直接混用旧分区和新分区。默认采集会话和 MySQL bootstrap 使用上海时间，伦敦时间只用于本样例。事件时间迟到仍需重跑对应事件日。

PySpark 的发布使用本地或 HDFS 同文件系统目录改名。必须保证单写者，改名失败尝试恢复原目录。下次进入合并时会恢复未提交批次，须先[重跑中断的事件日](../../docs/binlog_merge.md#recovery)。跨分区读隔离和 Kafka 分区完整性检查尚未实现。旧版 CSV 备份不含删除标记。样例未覆盖 Hive 注册、DolphinScheduler 或 Databricks。

## Python SDK

在仓库根目录运行 `python3 -m warehouse.sdk metadata/tables/trade.order_info.json` 可检查元数据并预览计划，不启动 Spark。已有经典 PySpark 会话可直接调用：

```python
from warehouse.sdk import TablePlan

plan = TablePlan.load("metadata/tables/trade.order_info.json")
plan.merge_days(spark, lake_root, ["2026-07-02", "2026-07-01"])
```

`lake_root` 指向已有 ods_binlog 的湖根目录。SDK 按事件日排序、去重后逐日发布，调用方负责设置会话时区、检查输入完整性和管理 Spark 生命周期。它不执行每日延迟检查，不跨天回滚。Parquet 后端依赖经典 Spark JVM 文件系统接口，未验证 Spark Connect 或 Databricks。

## 全量与增量切换

- 首次接入使用 `scripts/onboard_table.py` 的 `--bootstrap --merge-bootstrap`。已有 ODS 目录时拒绝初始化。显式重放使用 `scripts/bootstrap_mysql_table.py <metadata.json> --replace-binlog --replace-ods`。先暂停同表合并，备份原表和位点。非空快照在同级目录写完再替换整表；空输入禁止覆盖已有表。重放会移除旧删除标记，不能盲目补跑快照之前的历史事件。
- 全量文件名为 `part-00000.parquet`，只刷新本次涉及事件日的该文件。流式文件与 `_spark_metadata` 一起保留。存在提交日志时，Spark 合并只读取已提交文件及单独的全量文件；未登记在日志中的旧批处理文件不会自动被采纳。不要在既有批处理目录直接开启流写入。
- 流任务与每日任务必须使用同一个 `PROGRESS_ROOT`，分机部署使用共享 HDFS。新进度检查点在主 checkpoint 下的 `committed-progress-v2`，首次运行可能扫描历史提交。只有已提交的 insert、update、delete 才更新表级最大事件时间。
- 每日 PySpark 任务要求增量分区日期晚于业务日，且最大事件时间距当前默认不超过 1800 秒。低频表没有新事件会被阻止。最大时间不等于所有 Kafka 分区已追平；上线前仍需核对分区位点、补齐快照后的变更并对账。

## MySQL 位点模式

默认关闭。仅限 MySQL 8.0、InnoDB、两个连接直连同一主库、同一条连续的 binlog 文件序列。需要 SELECT、LOCK TABLES、REPLICATION CLIENT 权限。先确认 Maxwell 已包含目标表，开启 `output_binlog_position=true`，且新版 Spark 采集已持续写入带 position 的增量。不要用 latest 在快照之后才启动消费者。

```bash
# 先设置 SOURCE_MYSQL_HOST、SOURCE_MYSQL_USER、SOURCE_MYSQL_PASSWORD、LAKE_ROOT
python3 scripts/bootstrap_mysql_table.py metadata/tables/trade.order_info.json \
  --mysql-mode direct --initialize-ods --replace-binlog --with-position
```

接入脚本通过环境变量 `MYSQL_SNAPSHOT_WITH_POSITION=1` 启用同一逻辑，需配合 `--bootstrap --merge-bootstrap`。重放时把初始化参数改成 `--replace-ods`，先暂停合并、备份原表和位点，保持增量采集运行。

1. 短暂对目标表加 READ 锁，期间阻塞写入。另一连接建立一致性读视图，记录 SHOW MASTER STATUS，释放锁后扫描全表。当前全量结果需装入内存。
2. 位点随快照保存到表目录的 `_snapshot_position`，备份、恢复时必须一起保留。仅支持 PySpark 合并。忽略 bootstrap-insert 和早于位点的事件，按数字比较文件序号及偏移，保留等于位点的事件。
3. 从可能包含快照后变更的最早事件日开始补跑并对账。旧增量缺少 position、文件前缀变化时会拒绝合并，需在独立目录重新采集。主库切换或同名前缀序号重置无法可靠识别，必须人工重新建立基线。该位点不是 Kafka offset，不能证明消费无缺口。

## Delta Lake

企业已有 Spark + Delta Lake 时，可直接使用平台提供的经典 SparkSession。无需配置 HDFS、WebHDFS 或启动本项目 Docker。示例需将仓库加入 Python 模块路径，并让驱动端能读取元数据文件。目标 schema 须已存在，调用账号须具备读源表、创建和修改状态表的权限。

```python
from warehouse.sdk import TablePlan
from warehouse.storage.spark_backends import DeltaTables
from warehouse.model import build_layers

plan = TablePlan.load("metadata/tables/trade.order_info.json")
backend = DeltaTables(spark, source="main.bronze.cdc_events", state="main.silver.order_state")
plan.run(backend, ["2026-07-01", "2026-07-02", "2026-07-03"])
orders = backend.live()
layers = build_layers(orders, "metadata/models/uk_orders.json")
layers["ads"].orderBy("dt").show()
```

- 输入表或视图包含 `db`、`table`、`dt`（事件日 yyyy-MM-dd）、`raw_json`（完整 Maxwell JSON）。本例事件日按 Europe/London 计算。首次从含 bootstrap-insert 的完整事件历史开始，调用方负责保证数据完整、全量增量边界正确。Delta 后端不读取 HDFS 的 `_snapshot_position`。
- 每张源表独占一张新建 Delta 状态表，保持主键、版本定义不变，单写者执行。状态表包含删除行及其原始业务字段，禁止直接暴露给报表用户。通过 `live()` 过滤删除行。主键相同时，高版本优先，同版本 delete > update > insert。每个事件日单独提交，不跨日回滚。
- `TablePlan.run(backend, days)` 负责日期校验、排序和去重；新增后端实现 `merge_day(plan, day)`。Parquet 调用仍可使用 `plan.merge_days(spark, lake_root, days)`。现有每日调度、备份和审计仍走 Parquet 路径。
- 已验证本地 Spark 3.4.0 + Delta Lake 2.4.0，未验证 Databricks 工作区、Unity Catalog 和 Spark Connect。测试在独立 Python 进程中运行，首次需能下载 Maven 依赖：

```bash
SPARK_LOCAL_IP=127.0.0.1 RUN_DELTA_ACCEPTANCE=1 \
PYSPARK_SUBMIT_ARGS="--packages io.delta:delta-core_2.12:2.4.0 pyspark-shell" \
python3 -m unittest discover -s tests -p test_delta_backend.py -v
```
