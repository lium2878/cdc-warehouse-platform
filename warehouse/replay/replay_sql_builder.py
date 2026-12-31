from __future__ import annotations

from warehouse.replay.replay_plan import ReplayPlan


def build_replay_sql(plan: ReplayPlan, ods_binlog_table: str) -> str:
    """Replay rows from a Hive ods_binlog table that stores Maxwell JSON in raw_json."""
    return f"""insert into table ods_binlog.{ods_binlog_table}
select database_name, table_name, type, ts, xid, raw_json, data_json, old_json, dt
from ods_binlog.{ods_binlog_table}
where get_json_object(raw_json, '$.database') = '{plan.database}'
  and get_json_object(raw_json, '$.table') = '{plan.table}'
  and from_unixtime(cast(get_json_object(raw_json, '$.ts') as bigint), 'yyyy-MM-dd HH:mm:ss') >= '{plan.start_time}'
  and from_unixtime(cast(get_json_object(raw_json, '$.ts') as bigint), 'yyyy-MM-dd HH:mm:ss') < '{plan.end_time}';
"""
