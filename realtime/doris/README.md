# Doris 实时订单验证

独立本机实验，Docker Compose v2、Python 3.9、PyMySQL、kafka-python。无需启动主项目，原 Kudu 服务配置不变。在仓库根目录执行：

```bash
docker compose -f docker/docker-compose.doris.yml up -d --wait
python3 scripts/smoke_doris.py --burst 10000
```

启动单节点 Kafka 和 Doris 4.1.3，端口仅绑定 127.0.0.1。默认账号无密码，不用于生产。脚本每次创建新的 Kafka Topic 和 orders_lab_* 数据库，完成后停止 Routine Load，保留数据供查询。使用 DBeaver 的 MySQL 驱动连接 127.0.0.1:19030，用户 root，密码空，选择脚本打印的数据库。

```sql
SELECT * FROM order_info WHERE id < 10000 ORDER BY id;
SELECT id, ver, event_type, event_seq FROM order_state WHERE id < 10000 ORDER BY id;
SHOW ALL ROUTINE LOAD;
```

order_state 使用 Unique Key(id)，以 ver * 4 + 操作优先级作为序列。删除 3、更新 2、插入 1。删除行留在状态表，查询使用 order_info 视图。要求完整行、非空整数版本、相同主键版本和操作对应同一内容。禁止直接向业务用户开放含删除记录的状态表。仅处理 trade.order_info 的合成 Maxwell 数据，不包含生产脱敏和权限治理。

## 对照方式

可选：在另一个空的本机 Kudu + Impala 测试环境（127.0.0.1:21050）就绪且已安装 impyla 后执行：

```bash
python3 scripts/smoke_doris.py --compare-kudu --burst 10000
```

该命令也会在 Impala 创建随机同名数据库和表。仅使用可丢弃的测试集群。两个消费者读取相同 Kafka 分区，按相同 offset 切批。对照组用 kafka-python 将消息交给现有 write_micro_batch，不启动 Spark 流任务；不能据此比较两条链路的性能。Doris 对账失败会非零退出，Kudu 差异记录在输出的 matched 和 actual 中，不影响后续批次。

本地 Apple Silicon 实测，两轮结果一致：

| 场景 | Doris | 现有 Kudu 写入逻辑 |
|---|---|---|
| 初始 3 单，排除异库事件 | 通过 | 通过（输入先过滤） |
| 退款、同版本更新和删除、增加订单 | 通过 | 通过 |
| 暂停 Doris 后投递旧版本和同版本更新，再恢复 | 通过 | 订单 1 版本回退，订单 2 复活 |
| 重复发送订单 4 | 仍为 3 笔有效订单 | 仍有前一批的错误，订单 4 未重复 |

原因是当前 Kudu 写入仅批内去重，跨批无版本保护，物理删除不留版本。不是 Kudu 引擎不可修复的限制。

第二轮 Doris 单分区、单桶、单副本，4 批从生产到确认 offset 并查询可见分别约 8.12、4.07、5.08、5.09 秒（含启动和 1 秒轮询误差）。额外 10000 条单次突发写入 4.73 秒，约 2114 行/秒，核对行数及总金额。运行中一次 docker stats 采样：Doris 2.12 GiB，Kafka 390 MiB，Impala 和 Kudu 合计约 1.47 GiB，未含 Spark。非峰值或容量基准。未覆盖进程崩溃恢复、多分区再均衡、生产负载或 Linux 服务器。

停止实验：

```bash
docker compose -f docker/docker-compose.doris.yml stop
```

实验未配置持久卷保障，删除容器可能丢失测试数据。

## 元数据适配器与 Spring Boot

与上面的固定订单实验区分：通用适配器从 metadata/tables 读取字段类型和主键。实验 SQL 使用 DECIMAL(18,2)，通用适配器按当前订单元数据使用 DOUBLE，不能作为定点财务账本。仅支持整数主键和 INT 版本。敏感字典列直接排除，不做哈希。状态表仍保留删除记录，请只授权业务用户查询视图。

先启动本机实验，取 smoke_doris.py 打印的 topic 名，再从仓库根目录执行：

```bash
export DORIS_TABLES=trade.order_info,user.user_info,basiccomment.avatar_commentbatchsource
export DORIS_TOPIC=替换为实际实验Topic
export DORIS_HOST=127.0.0.1 DORIS_PORT=19030 DORIS_BROKERS=kafka:9092
python3 -m realtime.doris.adapter trade.order_info preview
python3 -m realtime.doris.adapter trade.order_info apply
python3 -m realtime.doris.adapter trade.order_info status
```

- DORIS_BROKERS 必须从 Doris 容器可达，不是本机生产者的 29092。DORIS_DATABASE 默认 cdc_realtime，DORIS_REPLICAS 默认 1。生产通过环境注入 DORIS_USER、DORIS_PASSWORD。首次从 Kafka 最早可用位点读取，必须保证保留期覆盖初始全量及后续变更。
- 让管理服务继承同一组环境变量并重启，打开 /realtime/doris。容器部署需调整 DORIS_HOST 和端口使管理容器能访问 Doris。留空 DORIS_TABLES 禁用页面操作；它是后台白名单，不限制独立 CLI。生产 OPERATOR 和 ADMIN 可查询、预览，ADMIN 可发布；免登录开发模式只能在隔离本机使用。
- 页面每 5 秒刷新 Routine Load 和最多 10 条有效记录。Loaded 是累计导入事件数，不是订单总数。发布成功仅代表对象已登记，需另查 RUNNING、Lag、Errors。预览和发布分别读取当前配置，非版本锁定审批。
- 重复发布复用现有任务。计划签名变化时拒绝覆盖，需人工迁移。不要手改已有视图或任务；签名只记录建表时计划，不检测数据库侧手动改动。暂停、恢复和故障处置仍使用 Doris SQL。
