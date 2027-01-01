"""Isolated Docker acceptance: MySQL snapshot through Maxwell, Kafka, Spark and HDFS."""
import json
import subprocess
import uuid
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


sys.path.insert(0, str(ROOT))
META = Path("metadata/tables/trade.order_info.json")


def compose_config():
    raw = subprocess.check_output([
        "docker", "compose", "-f", "docker/docker-compose.yml", "-f", "docker/docker-compose.hive.yml",
        "config", "--format", "json"], cwd=ROOT)
    services = json.loads(raw)["services"]
    names = ["mysql", "zookeeper", "kafka", "kafka-init", "maxwell", "hdfs-namenode", "hdfs-datanode", "spark-streaming"]
    selected = {name: services[name] for name in names}
    for name, spec in selected.items():
        for key in ("container_name", "networks", "ports", "build"):
            spec.pop(key, None)
        for mount in spec.get("volumes", []):
            if mount["target"].startswith("/workspace/data/hdfs/") or mount["target"] == "/var/lib/mysql":
                mount.pop("source", None)
                mount.pop("bind", None)
                mount["type"] = "volume"
            else:
                mount["read_only"] = True
        if name.startswith("hdfs-"):
            spec["environment"]["HADOOP_LOG_DIR"] = "/tmp/logs"
    for name, port in [("mysql", 3306), ("hdfs-namenode", 9870), ("hdfs-datanode", 9864)]:
        selected[name]["ports"] = [f"127.0.0.1::{port}"]
    selected["spark-streaming"]["environment"].update(
        SPARK_STARTING_OFFSETS="earliest", SPARK_STREAMING_INTERVAL_SECONDS="2",
        LAKE_ROOT="hdfs://hdfs-namenode:8020/warehouse",
        PROGRESS_ROOT="hdfs://hdfs-namenode:8020/warehouse/progress",
        SPARK_STREAMING_CHECKPOINT="hdfs://hdfs-namenode:8020/checkpoint")
    return json.dumps({"services": selected})


def snapshot(port, password):
    from ingestion.bootstrap import mysql_bootstrap as mysql
    from scripts.bootstrap_mysql_table import replace_ods_snapshot, replace_ods_binlog
    from unittest.mock import patch
    from contextlib import closing
    from tempfile import TemporaryDirectory
    args = ("127.0.0.1", port, "root", password)
    metadata = json.loads(META.read_text())
    with closing(mysql._connect(*args)) as writer, writer.cursor() as cursor:
        cursor.execute("SET SESSION lock_wait_timeout=5")
        cursor.execute("INSERT INTO trade.order_info VALUES (1002,501,'old',10,'PAID','2026-07-06 12:00:00',NOW(),9)")
        cursor.execute("DELETE FROM trade.order_info WHERE id=1002")
        writer.commit()
        build = mysql.build_select_sql

        def concurrent_write(meta):
            # Commit after the read view opens but before the first row is fetched.
            cursor.execute("UPDATE trade.order_info SET pay_amount=90,ver=2 WHERE id=1001")
            cursor.execute("INSERT INTO trade.order_info VALUES (1002,501,'new',20,'PAID','2026-07-06 12:00:00',NOW(),1)")
            writer.commit()
            return build(meta)

        with patch.object(mysql, "build_select_sql", concurrent_write):
            rows, position = mysql.consistent_snapshot(metadata, *args)
        assert [(r["id"], r["ver"], r["pay_amount"]) for r in rows] == [(1001, 1, "128.50")], rows
        cursor.execute("SELECT id,ver,pay_amount FROM trade.order_info ORDER BY id")
        expected = [(i, v, str(p)) for i, v, p in cursor.fetchall()]
    with TemporaryDirectory() as tmp:
        events = mysql.write_events(mysql.build_bootstrap_events(rows, metadata), Path(tmp)/"full.jsonl")
        lake = "hdfs://localhost:8020/warehouse"
        replace_ods_binlog(META, lake, events)
        replace_ods_snapshot(META, lake, events, initialize=True, position=position)
    print("snapshot", position, "before", [(1001, 1, 128.5)], "after", expected, flush=True)
    return expected


def verify(expected):
    from warehouse.jobs.pyspark_ods_merge import run_pyspark_merge, read_events
    from warehouse.spark_runtime.session import create_spark
    from warehouse.jobs.delay_gate import read_progress

    lake = "hdfs://hdfs-namenode:8020/warehouse"
    spark = create_spark("position-smoke")
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "2")
    try:
        for _ in range(45):
            progress = read_progress(lake + "/progress", "trade", "order_info")
            if progress:
                day = progress["partition_dt"]
                raw = read_events(spark, lake, "trade", "order_info", day)
                events = [json.loads(r.raw_json) for r in raw.collect()]
                if len([e for e in events if e.get("position")]) == 4:
                    break
            time.sleep(2)
        else:
            raise RuntimeError("Timed out waiting for all four committed CDC events")
        for _ in range(2):
            base = run_pyspark_merge(str(META), lake, day, spark=spark, audit_root=None)
            actual = spark.read.parquet(base + "/dt=*").select("id", "ver", "pay_amount").orderBy("id")
            rows = [[i, v, str(p)] for i, v, p in actual.collect()]
            if rows != expected:
                raise AssertionError((rows, expected))
            print("ODS matches MySQL:", rows, flush=True)
    finally:
        spark.stop()


def main():
    project = "cdc-test-" + uuid.uuid4().hex[:10]
    config = compose_config()

    def compose(*args, capture=False):
        result = subprocess.run(["docker", "compose", "-p", project, "-f", "-", *args],
                                input=config, cwd=ROOT, text=True, check=True,
                                stdout=subprocess.PIPE if capture else None)
        return result.stdout

    def port(service, internal):
        return int(compose("port", service, str(internal), capture=True).strip().split(":")[-1])

    try:
        compose("up", "-d", "mysql", "kafka-init", "maxwell", "hdfs-datanode")
        for _ in range(60):
            if "Binlog connected." in compose("logs", "maxwell", capture=True):
                break
            time.sleep(1)
        else:
            raise RuntimeError("Maxwell did not connect")
        compose("exec", "-T", "hdfs-namenode", "hdfs", "dfsadmin", "-safemode", "wait")
        compose("up", "-d", "spark-streaming")
        os.environ["WEBHDFS_ENDPOINT"] = f"http://127.0.0.1:{port('hdfs-namenode', 9870)}"
        os.environ["WEBHDFS_DATANODE_PORT"] = str(port("hdfs-datanode", 9864))
        password = json.loads(config)["services"]["mysql"]["environment"]["MYSQL_ROOT_PASSWORD"]
        expected = snapshot(port("mysql", 3306), password)
        compose("exec", "-T", "spark-streaming", "spark-submit", "scripts/smoke_position.py",
                "--verify", json.dumps(expected))
    finally:
        compose("down", "-v", "--timeout", "5")


if __name__ == "__main__":
    if sys.argv[1:2] == ["--verify"]:
        verify(json.loads(sys.argv[2]))
    else:
        main()
