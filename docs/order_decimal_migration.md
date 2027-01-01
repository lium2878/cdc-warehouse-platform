# 订单金额升级与回退

适用：已有 trade.order_info 的 DOUBLE 分区。新环境直接使用新 DDL。
MySQL、ODS 和 DWD 使用 DECIMAL(18,2)，DWS 使用 DECIMAL(28,2)，DWT 使用
DECIMAL(29,2)。ADS 的金额、用户数和平均订单数共用 DECIMAL(38,6)。
订单支付指标同步改为只统计 PAID，见[指标定义](metrics.md)。升级时必须从首日重算，不能沿用旧口径的累计表。

1. 记录当前代码版本、表位置、分区、Kafka 位点和快照位点，保留旧数据与 checkpoint。
   暂停旧数仓发布任务，确认源日志保留期足以覆盖迁移。不要在旧目录直接改 Hive 列类型。
2. 在独立 lake 根目录、独立 Hive 库和独立 checkpoint 中按新 DDL 建表。
   从可信 MySQL 定点快照及对应位点重放后续 CDC。需要历史时点结果时，从历史快照和完整变更归档按日重建；
   当前快照无法恢复历史状态。只有 DOUBLE 数据时，不能证明原始金额精确到分，须先取得源端对账数据。
3. 按业务日期顺序重跑 DWD、DWS、DWT、ADS，不能复用旧 DWT。冻结对账位点后，
   在同一位点导出源端有效订单到临时视图 source_orders，目标有效订单到 rebuilt_orders。
   以下 Spark SQL 两个方向均须返回零行（EXCEPT ALL 保留重复行差异）：

   ```sql
   SELECT id, ver, order_status, pay_amount FROM source_orders
   EXCEPT ALL
   SELECT id, ver, order_status, pay_amount FROM rebuilt_orders;

   SELECT id, ver, order_status, pay_amount FROM rebuilt_orders
   EXCEPT ALL
   SELECT id, ver, order_status, pay_amount FROM source_orders;
   ```

4. 另按日核对删除版本、订单数、用户金额、当日和累计 GMV，确认无未解释差异后切换查询入口和日任务。
   如需回退，停止新任务，将读写入口、代码、元数据和 checkpoint 一并切回旧版本，
   从旧位点追平并复核后再恢复发布。不要混用两套位点或删除旧分区。
