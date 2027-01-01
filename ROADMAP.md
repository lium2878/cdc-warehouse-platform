# 企业数仓框架开发路线图

目标：复用企业已有的计算、存储和调度平台，让数据团队从接入第一张表到交付可信指标，都有可复用、可验证、可回退的流程。企业已有 Databricks 时，不要求再部署一套 Hadoop 集群。

原则：确定性步骤由代码执行。AI 负责提出候选方案、解释差异，不直接修改生产表、指标口径或任务。以下优先级代表实施顺序，不代表已承诺上线日期。

## 当前基线

本地验收不等同于生产认证。

| 范围 | 已实现或验证 | 当前边界 |
| --- | --- | --- |
| MySQL CDC | Maxwell、Kafka、Spark Structured Streaming、Parquet、HDFS；已验证一致性快照期间并发写入与重复合并 | 位点模式需启用；表级最大事件时间不能证明所有 Kafka 分区无缺口 |
| 离线数仓 | 原有 Hive 分层 SQL；SDK 支持 Parquet 和 Delta Lake | 本地开源 Delta 已验证，Databricks 工作区未验证 |
| 元数据建模 | DIM、DWD、DWS、ADS 配置、质量检查、维表关联、字段血缘、依赖预览 | 仅当前快照关联；未替换生产每日 SQL，依赖图未自动发布 |
| 实时数仓 | Kudu/Impala 原链路；Doris 订单实验、元数据建表、Routine Load 和管理页面 | Kudu/Impala 已弃用，跨批乱序回退版本的问题不修复；Doris 在第三期成为 Hadoop 实时查询层，当前实验代码未切换默认链路 |
| 管理与部署 | Spring Boot、MySQL、异步任务与审计、Docker Compose、Linux systemd 脚本 | 尚未在干净 Linux 服务器完成部署及恢复演练 |

## 第一期：核心可信

只维护一套 CDC 解析、版本排序和删除语义。存储后端负责读写和提交；本地调试也走真实 Spark。

- [x] 移除 Python fallback 和失效的 Hive 合并 SQL。新接入任务统一按表调用 PySpark。已安装系统仍需重新登记历史命令。
- [x] Parquet 单写者发布增加批次回滚和启动恢复；本地 Spark 验证跨分区中断、已提交清理和旧分区缺失时的迟到更新。
- [x] Kafka 首次消费默认 earliest，保留已有 checkpoint。将 Spark 订单和恢复验收加入 CI 配置。
- [x] 修正无新订单时的 DWT 日期；systemd 日任务按同一业务日依次运行合并、分层。
- [x] 在真实 HDFS 上强杀进程，验证恢复后主键、历史行、删除版本及金额；验证重复恢复和恢复过程再次中断。验收命令：`docker compose -f docker/docker-compose.yml -f docker/docker-compose.hive.yml up -d hdfs-namenode hdfs-datanode` 后运行 `RUN_HDFS_RECOVERY=1 python3 scripts/smoke_hdfs_publish_recovery.py`。脚本只在 `hdfs://hdfs-namenode:8020/warehouse/hdfs_recovery_test/<uuid>` 下写入，并只清理本次创建且校验归属的目录。环境：Docker Compose HDFS 3.3.6，1 个 NameNode、1 个 DataNode，宿主机 PySpark 3.5.10 与 JDK 8。结果：在 `_pending` 创建后、旧分区已移入 pending 且 stage 尚未发布、跨分区交换中途分别 SIGKILL，显式 recover 后、重跑前快照回到发布前状态，日志和暂存目录已清理；在 `_committed` 之后以及 `_committed` 内部分删除后 SIGKILL，recover 后快照保持发布后状态并完成清理。连续恢复两次，以及恢复过程中再次 SIGKILL 后再恢复，均在重跑前回到发布前快照。上述各场景重跑后，主键、历史行、删除版本和金额与未中断基线一致。每次运行在测试根目录写入带本次 UUID 的哨兵并记录内容；清理本次 UUID 目录后确认该哨兵仍在且内容未变，再删除该哨兵并确认已消失。其他运行留下的哨兵不被改动。剩余限制：单写者、单 NameNode，未覆盖 HDFS HA、并发读写和真实断电；该验收依赖 Docker，未加入默认 CI。
- [x] 验证 Kafka 各分区进度、低频表和保留期缺口。固定业务时区并补跨日、夏令时测试。验收命令：`python3 -m unittest tests.test_partition_gate -v`；真实 Kafka 验收为启动 `zookeeper` 与 `kafka` 后运行 `RUN_KAFKA_GATE=1 python3 scripts/smoke_kafka_partition_gate.py`。脚本只创建并删除本次 UUID topic。环境：Docker Compose Kafka 7.6.1，宿主机 PySpark 3.5.10、kafka-python 2.3.3 与 JDK 8。规则：每日任务开始时冻结各分区 end offset，限时等待 Spark 已提交位点大于等于该固定目标，不追逐后续写入；业务日须已在 `Europe/London` 结束。分区集合双向不一致、日志截断或保留期缺口立即阻断。全局等待完成后再读取分区和 Spark 提交文件清单。提交日志存在且该表该日没有已提交文件，才视为已证实零变更；提交日志缺失或已提交文件丢失则失败，且任何表写入前完成全部预检。空的 `ods_binlog` 初始化目录可以写入时区标记，已有 Parquet 但无标记则拒绝。湖目录用 `_business_timezone` 拒绝混用时区。已有上海分区须保持 `BUSINESS_TIMEZONE=Asia/Shanghai` 并写入标记，或重建分区后再切到伦敦。结果：重建后的 Spark 镜像 Python 3.8.10 可导入 kafka 与 backports.zoneinfo；采集启动后首批进度 committed 1 / end 1，分区日为 2026-07-01；重启后 checkpoint 从位点 1 继续到位点 2，进度更新为 committed 2 / end 2。真实 Kafka 验收：安静分区关闭日放行；冻结目标后继续写入且 live end 从 1 增至 2 仍放行；committed 2 < target 3 时拒绝；删除记录后 committed 2 < earliest 3 时失败关闭。单元测试覆盖持续写入、分区集合不一致、第二张表输入缺失时第一张表不发布，以及伦敦夏令时。剩余限制：关闭延迟不能看见尚未写入 Kafka 的 Maxwell 延迟；该 Kafka 验收未加入默认 CI。
- [ ] 从源端到 ADS 保留 decimal 精度，制定旧 double 分区迁移和逐笔核对方案。
- [ ] 用 JSON 模型替代生产硬编码分层 SQL，覆盖维表、历史更正与累计指标。并行对账后再切换。

**退出条件：** 故障和迟到重放不丢历史、不复活删除行；同一输入重跑结果一致，金额按最小货币单位对账。

## 第二期：两个后端，同一个模型

- [ ] 将 Hadoop 文件系统依赖收进 `backends/hadoop`，核心只依赖明确的读写契约。Hadoop 路径继续使用本仓库的墓碑合并引擎。
- [ ] Databricks 路径按 `AGENTS.md` 复用平台原生能力：元数据生成 Lakeflow 声明式管道，CDC 合并使用 AUTO CDC，并以 `SEQUENCE BY STRUCT(ver, binlog_type)` 排序（插入 1、更新 2、删除 3）。只按版本列排序无法区分同版本的更新和删除。删除墓碑保留期使用 `pipelines.cdc.tombstoneGCThresholdInSeconds`，必须覆盖允许的迟到和重放窗口。质量规则落成 expectations；表放在 Unity Catalog；部署使用 Asset Bundles / Jobs。按需接入 Auto Loader 或 Kafka bronze。不把 Hadoop 上的自研合并引擎搬到 Databricks。
- [ ] Databricks 实时查询不另外部署引擎：Lakeflow streaming tables 消费 Kafka 或 Auto Loader，AUTO CDC 写入 silver，再用 Databricks SQL 和 materialized views 对外查询。
- [ ] 用同一订单模型在 Hadoop 和真实 Databricks Free Edition 工作区各跑一次，保留执行记录、配置和差异报告。本地 Delta 通过不算工作区验收。

**退出条件：** 不修改模型定义即可切换后端。逐键对账版本、状态、金额和每日指标，无未解释差异。同一主键先写入 v10 更新，再写入 v10 删除，随后在后续批次重放 v10 更新和 v9 更新；Hadoop 与 Databricks 的业务查询都必须保持该行不可见。

## 第三期：可运维

- [ ] Hadoop 批处理层改用 Iceberg，以 `MERGE INTO` 和原子提交替换目录交换发布。在此之前，现有 `partition_publish` 恢复仍是中断发布的保障。
- [ ] Hadoop 实时查询层改用 Apache Doris。Unique Key 只定义主键，不能阻止旧事件覆盖新状态。沿用现有 Doris 实验：Sequence Column 为 `ver * 4 + 操作优先级`（插入 1、更新 2、删除 3），删除行保留为墓碑，业务查询通过视图过滤已删除行。Iceberg 负责批处理层，Doris 负责实时查询。
- [ ] 移除已弃用的 Kudu/Impala 写入链路。不修复其跨批旧事件覆盖问题。
- [ ] 模型版本、影响分析、隔离试运行、审批和回滚。
- [ ] 从依赖图生成调度任务；补跑单表及受影响下游，避免重复发布。
- [ ] Schema 变更检测、兼容性检查、历史迁移与回退。
- [ ] 在干净 Linux 服务器完成安装、重启、备份恢复及故障演练，记录耗时和资源需求。

**退出条件：** 新环境可按文档复现，值班人员能定位一次失败并按表恢复到已核对的结果。Hadoop 批处理表在 Iceberg 上可提交、可回滚，实时查询由 Doris 提供。同一主键先写入 v10 更新，再写入 v10 删除，随后在后续批次重放 v10 更新和 v9 更新；Iceberg 业务查询和 Doris 视图都必须保持该行不可见。

## 范围边界

核心：元数据、合并、模型、质量、血缘、订单验收。Spring Boot 仍为实验性模块。Doris 在第三期前保持实验状态，第三期成为 Hadoop 路径受支持的实时查询层。Kudu/Impala 已弃用并将移除，不修复其 stale-write 问题。FineBI、钉钉保留历史代码或说明，不属于受支持的核心链路。Iceberg 不再暂缓，作为第三期 Hadoop 表格式交付。ClickHouse 暂不纳入计划；若以后作为可选 sink，需先补一份比较 ClickHouse 与 Doris 如何处理 CDC 更新的 ADR。AI 建模、ML 和新增连接器暂缓，不作为前三期交付条件。

## 验收入口

- [订单对账、Delta 和维度建模](examples/uk_orders/README.md)
- [架构决策索引](docs/adr/README.md)
- [Doris 与 Kudu 对照实验](realtime/doris/README.md)
- [部署与快照集成测试](README.md#snapshot-integration-test)
- [历史进度与部署记录](docs/project_progress_zh.md)

每项完成后，在对应 PR 中同步更新本文件，附验收命令、运行环境和剩余限制。
