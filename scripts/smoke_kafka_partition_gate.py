"""Opt-in Kafka acceptance for the per-partition completeness gate.

Requires RUN_KAFKA_GATE=1, Docker Kafka, and PySpark. Creates one UUID topic and
deletes only that topic. Does not touch the configured warehouse topic.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

BOOTSTRAP = os.environ.get("KAFKA_GATE_BOOTSTRAP", "localhost:19092")
BIZ_DT = "2026-07-01"
EVENT_TS = 1782862200  # 2026-07-01 00:30 Europe/London


def require_enabled():
    if os.environ.get("RUN_KAFKA_GATE") != "1":
        raise SystemExit("set RUN_KAFKA_GATE=1 to run the Kafka partition gate acceptance")


def kafka_cli(*args):
    return subprocess.run(
        ["docker", "exec", "cdc-warehouse-kafka", *args],
        check=True, capture_output=True, text=True,
    )


def produce(topic, partition, payload):
    from kafka import KafkaProducer
    producer = KafkaProducer(bootstrap_servers=BOOTSTRAP)
    try:
        producer.send(topic, json.dumps(payload).encode("utf-8"), partition=partition).get(timeout=20)
        producer.flush()
    finally:
        producer.close()


def event(xid):
    return {
        "database": "trade", "table": "order_info", "type": "insert", "ts": EVENT_TS, "xid": xid,
        "data": {"id": xid, "ver": 1, "ctime": "2026-07-01 00:30:00"},
    }


def wait_caught_up(checkpoint, topic, timeout=90):
    from warehouse.kafka_offsets import partition_snapshot
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            last = partition_snapshot(str(checkpoint), BOOTSTRAP, topic)
        except Exception as exc:
            last = str(exc)
        else:
            if last and all(row["committed"] is not None and row["committed"] == row["end"] for row in last):
                return last
        time.sleep(2)
    raise SystemExit(f"sink did not catch up: {last}")


def main():
    require_enabled()
    token = uuid.uuid4().hex
    topic = f"cdc.gate.{token}"
    work = ROOT / "data" / "ops" / f"kafka_gate_{token}"
    checkpoint = work / "checkpoint"
    lake = work / "lake"
    progress = work / "progress"
    work.mkdir(parents=True, exist_ok=False)
    kafka_cli("kafka-topics", "--bootstrap-server", "localhost:9092", "--create",
              "--topic", topic, "--partitions", "2", "--replication-factor", "1")
    spark = None
    query = None
    progress_query = None
    try:
        produce(topic, 0, event(1))
        os.environ.setdefault(
            "PYSPARK_SUBMIT_ARGS",
            "--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 pyspark-shell",
        )
        from warehouse.spark_runtime.session import create_spark
        spark = create_spark("kafka-partition-gate")
        spark.sparkContext.setLogLevel("WARN")
        raw = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", BOOTSTRAP)
               .option("subscribe", topic)
               .option("startingOffsets", "earliest")
               .option("failOnDataLoss", "true")
               .load())
        from pyspark.sql.functions import col
        parsed = raw.selectExpr("CAST(value AS STRING) AS raw_json", "partition", "offset")
        query = (parsed.writeStream.format("parquet")
                 .option("path", str(lake / "ods_binlog"))
                 .option("checkpointLocation", str(checkpoint))
                 .outputMode("append")
                 .trigger(processingTime="2 seconds")
                 .start())
        caught = wait_caught_up(checkpoint, topic)
        print("caught_up", json.dumps(caught), flush=True)
        if {row["partition"] for row in caught} != {0, 1}:
            raise SystemExit(f"expected partitions 0 and 1, got {caught}")
        quiet = next(row for row in caught if row["partition"] == 1)
        if quiet["committed"] != quiet["end"]:
            raise SystemExit(f"quiet partition was not caught up: {quiet}")

        from warehouse.business_time import day_close_epoch
        from warehouse.jobs.delay_gate import can_merge, write_progress
        from warehouse.kafka_offsets import RetentionGapError

        write_progress(progress, "trade", "order_info", EVENT_TS, BIZ_DT, caught)
        closed = day_close_epoch(BIZ_DT) + 1
        from warehouse.kafka_offsets import live_partition_bounds
        frozen = {partition: bound["end"] for partition, bound in live_partition_bounds(BOOTSTRAP, topic).items()}
        print("frozen_targets", json.dumps(frozen), flush=True)
        allowed, reason = can_merge(
            progress, "trade", "order_info", 0, closed, require_committed=True, after_day=BIZ_DT,
            checkpoint=str(checkpoint), bootstrap_servers=BOOTSTRAP, topic=topic, targets=frozen,
        )
        if not allowed:
            raise SystemExit(f"closed caught-up day was blocked: {reason}")
        print("PASS quiet_partition_closed_day", reason, flush=True)

        produce(topic, 0, event(3))
        query.processAllAvailable()
        wait_caught_up(checkpoint, topic)
        later = live_partition_bounds(BOOTSTRAP, topic)
        if later[0]["end"] <= frozen[0]:
            raise SystemExit(f"continuous write did not advance the live end: {later}")
        allowed, reason = can_merge(
            progress, "trade", "order_info", 0, closed, require_committed=True, after_day=BIZ_DT,
            checkpoint=str(checkpoint), bootstrap_servers=BOOTSTRAP, topic=topic, targets=frozen,
        )
        if not allowed:
            raise SystemExit(f"later writes moved the frozen target: {reason}")
        print("PASS continuous_write_keeps_frozen_target", json.dumps(later), flush=True)

        produce(topic, 0, event(2))
        behind = None
        deadline = time.time() + 20
        while time.time() < deadline:
            from warehouse.kafka_offsets import partition_snapshot
            behind = partition_snapshot(str(checkpoint), BOOTSTRAP, topic)
            active = next(row for row in behind if row["partition"] == 0)
            if active["committed"] < active["end"]:
                break
            time.sleep(1)
        else:
            raise SystemExit(f"partition 0 did not fall behind: {behind}")
        print("behind", json.dumps(behind), flush=True)
        allowed, reason = can_merge(
            progress, "trade", "order_info", 0, closed, require_committed=True, after_day=BIZ_DT,
            checkpoint=str(checkpoint), bootstrap_servers=BOOTSTRAP, topic=topic,
        )
        if allowed or "partition 0" not in reason:
            raise SystemExit(f"lagging partition did not block the gate: {allowed} {reason}")
        print("PASS lagging_partition_blocks", reason, flush=True)

        query.stop()
        query = None
        from warehouse.kafka_offsets import latest_committed_offsets, partition_snapshot
        committed = latest_committed_offsets(str(checkpoint), topic)
        delete_spec = work / "delete.json"
        delete_spec.write_text(json.dumps({
            "partitions": [{"topic": topic, "partition": 0, "offset": -1}],
            "version": 1,
        }), encoding="utf-8")
        subprocess.run(["docker", "cp", str(delete_spec), "cdc-warehouse-kafka:/tmp/kafka_gate_delete.json"], check=True)
        kafka_cli("kafka-delete-records", "--bootstrap-server", "localhost:9092",
                  "--offset-json-file", "/tmp/kafka_gate_delete.json")
        after = partition_snapshot(str(checkpoint), BOOTSTRAP, topic)
        print("after_retention", json.dumps({"committed": committed, "live": after}), flush=True)
        try:
            can_merge(
                progress, "trade", "order_info", 0, closed, require_committed=True, after_day=BIZ_DT,
                checkpoint=str(checkpoint), bootstrap_servers=BOOTSTRAP, topic=topic,
            )
        except RetentionGapError as exc:
            if "Re-bootstrap" not in str(exc):
                raise SystemExit(f"retention error missing recovery path: {exc}")
            print("PASS retention_gap", exc, flush=True)
        else:
            raise SystemExit(f"retention gap was not rejected: {after}")
    finally:
        if query is not None:
            query.stop()
        if progress_query is not None:
            progress_query.stop()
        if spark is not None:
            spark.stop()
        kafka_cli("kafka-topics", "--bootstrap-server", "localhost:9092", "--delete", "--topic", topic)


if __name__ == "__main__":
    main()
