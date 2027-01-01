# Architecture decisions

Keep this set small: three to five ADRs in total.

中文摘要：这里只保留少量架构决定，并标明每项决定适用的路线图阶段和后端。

Phases match [ROADMAP.md](../../ROADMAP.md): 第一期 / 第二期 / 第三期.

| Number | Title | Status | Summary | Phases | Backend |
| --- | --- | --- | --- | --- | --- |
| [0001](0001-scope-and-supported-platforms.md) | Scope and supported platforms | accepted | Support Databricks and Hadoop only. Kudu/Impala is deprecated. Doris becomes the Hadoop realtime layer in phase 3. | 第一期 / 第二期 / 第三期 | both |
| [0002](0002-merge-strategy.md) | Hadoop tombstone merge vs Databricks AUTO CDC | accepted | Hadoop keeps this repository's tombstone merge. Databricks uses Lakeflow AUTO CDC sequenced by `STRUCT(ver, binlog_type)`. Tombstone retention must cover the allowed late-arrival and replay window. | 第一期 / 第二期 / 第三期 | both |
| [0003](0003-realtime-serving.md) | Realtime serving: Lakeflow on Databricks, Doris on Hadoop | accepted | Databricks realtime queries add no extra engine. Hadoop phase 3 uses Doris sequence columns and delete tombstones. Business queries read a view that hides deleted rows. | 第二期 / 第三期 | both |

中文对照：

- 0001：只支持 Databricks 与 Hadoop 两条路径；Kudu/Impala 弃用，Doris 在第三期成为 Hadoop 实时查询层。
- 0002：Hadoop 继续用本仓库的墓碑合并；Databricks 用 Lakeflow AUTO CDC，按 STRUCT(ver, binlog_type) 排序，删除标记保留期必须覆盖允许的迟到和重放窗口。
- 0003：Databricks 实时查询不另外部署引擎；Hadoop 第三期用 Doris 的 Sequence Column 和删除墓碑，业务查询走过滤已删除行的视图。

Copy [template.md](template.md) for a new decision.
