"""Doris Unique Key + Routine Load for Maxwell full-row events."""
import argparse
import hashlib
import json
import os
import re
from contextlib import closing
from pathlib import Path

from warehouse.metadata_loader import load_table_metadata

ROOT = Path(__file__).resolve().parents[2]
IDENT = r"[A-Za-z_][A-Za-z0-9_]*"
IDENT_MAX = 64  # Doris default table_name_length_limit
TYPES = {"int": "INT", "integer": "INT", "bigint": "BIGINT", "string": "STRING",
         "double": "DOUBLE", "float": "FLOAT", "boolean": "BOOLEAN", "decimal(18,2)": "DECIMAL(18,2)",
         "date": "DATE", "timestamp": "DATETIME", "datetime": "DATETIME"}
RESERVED = {"src_db", "src_table", "event_type", "event_ts", "event_seq"}
SYSTEM_SCHEMAS = {"information_schema", "mysql", "__internal_schema"}
# Doris reserved keywords cannot be used unquoted; reject them even though DDL quotes identifiers.
DORIS_RESERVED = frozenset("""
account_lock account_unlock add admin all alter analyze and anti append as asc auto
backend between bigint binary binlog by cancel case cast char character clean collate
column constraint_light_change_process create cross cube current database databases
decommission default delete desc describe disk distinct distributed distribution div
double drop dropp dump duplicate else enter except execute exists explain export
extended extract false float follower following for force foreign from frontend full
functions grant grants group having hll if in index infile inner insert install int
integer intermediate intersect interval into is join key keys kill largeint lateral
left like limit list load low_priority match maxvalue minus natural not null observer
on or order outer outfile overwrite partition play preceding prepare primary procedure
range read real rebalance references regexp release rename repair replica revoke right
role roles row rows schemas select semi set sets show signed smallint sql_block_rule
superuser switch sync system table tablesample tablet tablets terminated then tinyint
to trash trim true type_cast unbounded uninstall union unique unsigned update use
using values when where whitelist with workload write xor
""".split())


def _identifier(name):
    return (isinstance(name, str) and 1 <= len(name) <= IDENT_MAX and re.fullmatch(IDENT, name)
            and name.lower() not in DORIS_RESERVED and name.lower() not in RESERVED
            and name.lower() not in SYSTEM_SCHEMAS)


def _require_brokers(brokers):
    if not isinstance(brokers, str) or not brokers or brokers != brokers.strip():
        raise ValueError("invalid Kafka broker")
    for broker in brokers.split(","):
        if not re.fullmatch(r"[a-zA-Z0-9_.-]+:[0-9]{1,5}", broker) or not 0 < int(broker.split(":")[1]) <= 65535:
            raise ValueError("invalid Kafka broker")


def require_fe_address(host, port):
    if not isinstance(host, str) or not re.fullmatch(r"[A-Za-z0-9_.-]{1,253}", host):
        raise ValueError("invalid Doris FE host")
    if isinstance(port, str):
        if not re.fullmatch(r"[0-9]{1,5}", port):
            raise ValueError("invalid Doris FE port")
        port = int(port)
    if type(port) is not int or not 1 <= port <= 65535:
        raise ValueError("invalid Doris FE port")
    return host, port


class DorisPlan:
    def __init__(self, source, topic, brokers="kafka:9092", database="cdc_realtime", replicas=1):
        if not isinstance(source, str) or source.count(".") != 1 or "__" in source:
            raise ValueError("expected database.table without double underscores")
        db, table = source.split(".")
        if not _identifier(db) or not _identifier(table):
            raise ValueError("expected database.table without double underscores")
        if not _identifier(database) or not isinstance(topic, str) or not re.fullmatch(r"[a-zA-Z0-9_.-]{1,249}", topic):
            raise ValueError("invalid target database or topic")
        _require_brokers(brokers)
        if type(replicas) is not int or not 1 <= replicas <= 32767:
            raise ValueError("invalid replication factor")
        view = source.replace(".", "__")
        if any(len(name) > IDENT_MAX for name in (view, view + "__state", "load_" + view)):
            raise ValueError("expected database.table without double underscores")
        meta = load_table_metadata(ROOT / "metadata/tables" / (source + ".json"))
        if (db, table) != (meta["source_database"], meta["source_table"]):
            raise ValueError("metadata does not match source")
        rules = json.loads((ROOT / "metadata/rules/sensitive_columns.json").read_text())
        blocked = {name.lower() for name in rules["columns"]}
        fields = {c["name"]: c["type"].lower() for c in meta["columns"] if c["name"].lower() not in blocked}
        keys, version = meta["primary_keys"], meta["version_column"]
        if not set(keys + [version]) <= fields.keys() or fields[version] not in ("int", "integer"):
            raise ValueError("requires non-sensitive primary keys and an INT version")
        if any(c.lower() in RESERVED or t not in TYPES for c, t in fields.items()):
            raise ValueError("reserved field or unsupported Doris type")
        if any(fields[k] not in ("int", "integer", "bigint") for k in keys):
            raise ValueError("only integer keys supported")
        self.database = database
        self.view = source.replace(".", "__")
        self.state = self.view + "__state"
        self.job = "load_" + self.view
        self.names = keys + [c for c in fields if c not in keys]
        columns = ", ".join(f"`{c}`" for c in self.names)
        pk = ", ".join(f"`{k}`" for k in keys)
        definitions = ",\n  ".join(
            f"`{c}` {TYPES[fields[c]]}" + (" NOT NULL" if c in keys or c == version else "")
            for c in self.names)
        paths = json.dumps(["$.database", "$.table", "$.type", "$.ts"] + ["$.data." + c for c in self.names])
        view = f"""CREATE VIEW `{self.view}` AS SELECT {columns}, event_ts
FROM `{self.state}` WHERE event_type <> 'delete'"""
        job = f"""CREATE ROUTINE LOAD {self.job} ON `{self.state}`
COLUMNS (src_db, src_table, event_type, event_ts, {columns},
  event_seq = CAST(`{version}` AS BIGINT) * 4 +
    CASE event_type WHEN 'delete' THEN 3 WHEN 'update' THEN 2
      WHEN 'insert' THEN 1 WHEN 'bootstrap-insert' THEN 1 ELSE NULL END),
PRECEDING FILTER src_db = '{db}' AND src_table = '{table}'
PROPERTIES ("format"="json", "jsonpaths"='{paths}', "max_batch_interval"="5",
            "max_error_number"="0", "strict_mode"="true")
FROM KAFKA ("kafka_broker_list"="{brokers}", "kafka_topic"="{topic}",
            "property.kafka_default_offsets"="OFFSET_BEGINNING")"""
        ddl = f"""CREATE TABLE `{self.state}` (
  {definitions},
  event_ts BIGINT NOT NULL, event_type VARCHAR(32) NOT NULL, event_seq BIGINT NOT NULL
) UNIQUE KEY({pk})
COMMENT 'cdc:__HASH__'
DISTRIBUTED BY HASH({pk}) BUCKETS 1
PROPERTIES ("replication_num"="{replicas}", "enable_unique_key_merge_on_write"="true",
            "function_column.sequence_col"="event_seq")"""
        self.signature = hashlib.sha256((ddl + view + job).encode()).hexdigest()
        self.statements = [ddl.replace("__HASH__", self.signature), view, job]

    def current_job(self, cursor):
        cursor.execute("SHOW ROUTINE LOAD")
        jobs = [row for row in cursor.fetchall() if row["Name"] == self.job]
        if jobs and jobs[0]["TableName"] != self.state:
            raise ValueError("job targets a different state table")
        return jobs[0] if jobs else None

    def apply(self, cursor):
        cursor.execute(f"CREATE DATABASE IF NOT EXISTS `{self.database}`")
        cursor.execute(f"USE `{self.database}`")
        cursor.execute("SHOW TABLES")
        tables = {next(iter(row.values())) for row in cursor.fetchall()}
        if self.state in tables:
            cursor.execute(f"SHOW CREATE TABLE `{self.state}`")
            if "cdc:" + self.signature not in str(cursor.fetchone()):
                raise ValueError("existing state has a different plan; migrate explicitly")
        elif self.view in tables:
            raise ValueError("view name already in use")
        else:
            cursor.execute(self.statements[0])
        if self.view not in tables:
            cursor.execute(self.statements[1])
        if not self.current_job(cursor):
            cursor.execute(self.statements[2])

    def status(self, cursor):
        cursor.execute(f"USE `{self.database}`")
        job = self.current_job(cursor) or {}
        stats = json.loads(job.get("Statistic") or "{}")
        columns = ", ".join(f"`{name}`" for name in self.names)
        cursor.execute(f"SELECT {columns}, event_ts FROM `{self.view}` ORDER BY event_ts DESC LIMIT 10")
        rows = list(cursor.fetchall())
        while rows and len(json.dumps(rows, default=str)) > 12000:
            rows.pop()
        return {"state": job.get("State", "MISSING"), "lag": job.get("Lag"),
                "progress": job.get("Progress"), "reason": job.get("ReasonOfStateChanged"),
                "loaded": stats.get("loadedRows"), "errors": stats.get("errorRows"),
                "columns": self.names + ["event_ts"], "rows": rows}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source")
    parser.add_argument("mode", choices=["preview", "apply", "status"], default="preview", nargs="?")
    args = parser.parse_args()
    plan = DorisPlan(args.source, os.getenv("DORIS_TOPIC", ""), os.getenv("DORIS_BROKERS", "kafka:9092"),
                     os.getenv("DORIS_DATABASE", "cdc_realtime"), int(os.getenv("DORIS_REPLICAS", "1")))
    if args.mode == "preview":
        print(";\n".join([f"CREATE DATABASE IF NOT EXISTS `{plan.database}`", f"USE `{plan.database}`"] + plan.statements) + ";")
        return
    host, port = require_fe_address(os.getenv("DORIS_HOST", "127.0.0.1"), os.getenv("DORIS_PORT", "19030"))
    import pymysql
    with closing(pymysql.connect(host=host, port=port,
                                 user=os.getenv("DORIS_USER", "root"), password=os.getenv("DORIS_PASSWORD", ""),
                                 connect_timeout=4, read_timeout=15, cursorclass=pymysql.cursors.DictCursor)) as conn:
        with conn.cursor() as cursor:
            if args.mode == "apply":
                plan.apply(cursor)
                print(f"Registered {plan.database}.{plan.view}: {plan.job}")
            else:
                print(json.dumps(plan.status(cursor), default=str))


if __name__ == "__main__":
    main()
