"""Local lab only: Kafka -> Doris Routine Load with optional Kudu sink comparison."""
import argparse
import json
import os
import sys
import time
from contextlib import ExitStack, closing
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
BROKER = "127.0.0.1:29092"
QUERY = "SELECT id, ver, order_status, pay_amount FROM order_info ORDER BY id"


def cases():
    events = [json.loads(line) for line in (ROOT / "examples/uk_orders/events.jsonl").read_text().splitlines()]
    initial = [(1, 1, "paid", 120), (2, 1, "paid", 30), (3, 1, "paid", 40)]
    final = [(1, 2, "refunded", 120), (3, 1, "paid", 40), (4, 1, " paid ", 50)]
    unrelated = dict(events[0], database="other", data=dict(events[0]["data"], id=99))
    yield "initial", events[:3] + [unrelated], initial
    yield "changes", events[3:7], final
    yield "resume_late", events[7:] + [events[4]], final
    yield "duplicates", [events[6], events[6]], final


def wait_offset(cursor, offset):
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        cursor.execute("SHOW ROUTINE LOAD FOR orders_cdc")
        status = dict(zip([d[0] for d in cursor.description], cursor.fetchone()))
        if status["State"] not in ("RUNNING", "NEED_SCHEDULE"):
            raise RuntimeError(status["ReasonOfStateChanged"] or status["OtherMsg"])
        progress = json.loads(status["Progress"]).get("0", "")
        if str(progress).isdigit() and int(progress) >= offset:
            return json.loads(status["Statistic"])
        time.sleep(1)
    raise TimeoutError(f"waiting for offset {offset}: {status}")


def kudu_sink(stack, database, topic):
    from kafka import KafkaConsumer, TopicPartition
    from impala.dbapi import connect
    from streaming.realtime_sink.pyspark_kafka_to_kudu import TABLE_REGISTRY, write_micro_batch

    os.environ["IMPALA_HOST"] = "127.0.0.1"
    conn = stack.enter_context(closing(connect(host="127.0.0.1", port=21050, timeout=30)))
    cursor = conn.cursor()
    cursor.execute(f"CREATE DATABASE {database}")
    cursor.execute(f"USE {database}")
    ddl = (ROOT / "realtime/kudu/ddl/kudu_trade_order_info.sql").read_text()
    cursor.execute(ddl.replace("realtime.order_info", f"{database}.order_info"))
    table = TABLE_REGISTRY["trade.order_info"]
    stack.callback(table.update, impala_db=table["impala_db"])
    table["impala_db"] = database
    consumer = stack.enter_context(closing(KafkaConsumer(
        bootstrap_servers=BROKER, group_id=None, enable_auto_commit=False, consumer_timeout_ms=15000)))
    partition = TopicPartition(topic, 0)
    consumer.assign([partition])
    consumer.seek(partition, 0)

    def compare(offset, expected):
        batch = []
        for msg in consumer:
            event = json.loads(msg.value)
            if (event["database"], event["table"]) == ("trade", "order_info"):
                batch.append(event)
            if msg.offset == offset:
                break
        else:
            raise TimeoutError("Kudu comparison consumer timed out")
        write_micro_batch(batch)
        cursor.execute(QUERY)
        actual = list(cursor.fetchall())
        return {"matched": actual == expected, "actual": actual}

    return compare


def burst_test(cursor, producer, topic, count):
    """One end-to-end burst, including Kafka produce, scheduling and query visibility."""
    template = next(cases())[1][0]
    start = time.monotonic()
    for i in range(count):
        data = dict(template["data"], id=10000 + i, order_no=f"bulk{i}")
        future = producer.send(topic, json.dumps(dict(template, type="insert", data=data)).encode())
    producer.flush(timeout=30)
    offset = future.get(timeout=5).offset
    stats = wait_offset(cursor, offset)
    cursor.execute("SELECT COUNT(*), SUM(pay_amount) FROM order_info WHERE id >= 10000")
    actual = cursor.fetchone()
    if actual != (count, 120 * count) or stats["errorRows"]:
        raise AssertionError((actual, stats))
    elapsed = time.monotonic() - start
    print(json.dumps({"case": "burst", "records": count, "seconds": round(elapsed, 2),
                      "rows_per_second": round(count / elapsed, 1)}))


def run(compare_kudu=False, burst=0):
    import pymysql
    from kafka import KafkaProducer
    from kafka.admin import KafkaAdminClient, NewTopic

    database = "orders_lab_" + uuid4().hex[:10]
    topic = database + "_events"
    print(f"database={database} topic={topic}", flush=True)
    with ExitStack() as stack:
        admin = stack.enter_context(closing(KafkaAdminClient(bootstrap_servers=BROKER)))
        admin.create_topics([NewTopic(topic, 1, 1)])
        producer = stack.enter_context(closing(KafkaProducer(bootstrap_servers=BROKER)))
        connection = stack.enter_context(closing(pymysql.connect(host="127.0.0.1", port=19030, user="root")))
        cursor = connection.cursor()
        cursor.execute(f"CREATE DATABASE {database}")
        cursor.execute(f"USE {database}")
        compare = kudu_sink(stack, database, topic) if compare_kudu else None
        ddl = (ROOT / "realtime/doris/orders.sql").read_text().replace("__TOPIC__", topic)
        for statement in ddl.split(";"):
            if statement.strip():
                cursor.execute(statement)
        stack.callback(cursor.execute, "STOP ROUTINE LOAD FOR orders_cdc")
        for name, events, expected in cases():
            if name == "resume_late":
                cursor.execute("PAUSE ROUTINE LOAD FOR orders_cdc")
            start = time.monotonic()
            for event in events:
                offset = producer.send(topic, json.dumps(event).encode()).get(timeout=15).offset
            if name == "resume_late":
                cursor.execute("RESUME ROUTINE LOAD FOR orders_cdc")
            stats = wait_offset(cursor, offset)
            cursor.execute(QUERY)
            actual = list(cursor.fetchall())
            if (actual != expected or stats["errorRows"] or stats["unselectedRows"] != 1
                    or stats["loadedRows"] != offset):
                raise AssertionError((name, actual, expected, stats))
            report = {"case": name, "offset": offset, "seconds": round(time.monotonic() - start, 2),
                      "doris": actual, "loaded": stats["loadedRows"], "filtered": stats["unselectedRows"]}
            if compare:
                report["kudu"] = compare(offset, expected)
            print(json.dumps(report, default=str), flush=True)
        if burst:
            burst_test(cursor, producer, topic, burst)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--compare-kudu", action="store_true", help="Use a disposable local Impala on port 21050")
    parser.add_argument("--burst", type=int, default=0, help="Additional Doris-only insert count (0-100000)")
    args = parser.parse_args()
    if not 0 <= args.burst <= 100000:
        parser.error("--burst must be between 0 and 100000")
    run(args.compare_kudu, args.burst)
