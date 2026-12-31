"""SIGKILL the PySpark ODS merge on real HDFS and check publication recovery.

Opt-in. Requires the repo Docker HDFS services and PySpark. Not part of default CI.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

LAKE = os.environ.get("HDFS_RECOVERY_LAKE", "hdfs://hdfs-namenode:8020/warehouse/hdfs_recovery")
META = "metadata/tables/trade.order_info.json"
EVENTS = ROOT / "examples/uk_orders/events.jsonl"
DAYS = ["2026-07-01", "2026-07-02", "2026-07-03"]
KILL_DAY = "2026-07-02"


def hdfs_ready():
    subprocess.run(
        ["docker", "exec", "cdc-warehouse-hdfs-namenode", "hdfs", "dfs", "-ls", "/"],
        check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )


def spark_session():
    from warehouse.spark_runtime.session import create_spark

    spark = create_spark("hdfs-publish-recovery")
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "2")
    return spark


def fs_for(spark, path):
    jpath = spark._jvm.org.apache.hadoop.fs.Path
    target = jpath(path)
    return target.getFileSystem(spark._jsc.hadoopConfiguration()), jpath


def reset_ods(spark):
    fs, jpath = fs_for(spark, LAKE)
    ods = jpath(f"{LAKE}/ods")
    if fs.exists(ods):
        fs.delete(ods, True)


def ingest(spark):
    from streaming.offline_sink.pyspark_kafka_to_hdfs import run_local_file_batch

    fs, jpath = fs_for(spark, LAKE)
    root = jpath(LAKE)
    if fs.exists(root):
        fs.delete(root, True)
    run_local_file_batch(str(EVENTS), LAKE, sensitive_rules=None, spark=spark)


def merge_day(spark, day):
    from warehouse.jobs.pyspark_ods_merge import run_pyspark_merge

    run_pyspark_merge(META, LAKE, day, audit_root=None, spark=spark)


def snapshot(spark):
    base = f"{LAKE}/ods/db=trade/table=order_info"
    fs, jpath = fs_for(spark, base)
    live, deleted = [], []
    if not fs.exists(jpath(base)):
        return {"live": live, "deleted": deleted}
    for item in fs.listStatus(jpath(base)):
        name = item.getPath().getName()
        if not name.startswith("dt="):
            continue
        dt = name[3:]
        rows = spark.read.parquet(f"{base}/{name}").collect()
        for row in rows:
            live.append([int(row.id), int(row.ver), f"{float(row.pay_amount):.2f}", row.order_status, dt])
        deleted_path = jpath(f"{base}/{name}/_deleted")
        if fs.exists(deleted_path):
            for row in spark.read.parquet(f"{base}/{name}/_deleted").collect():
                deleted.append([int(row.id), int(row.ver), dt])
    return {"live": sorted(live), "deleted": sorted(deleted)}


def run_worker(day, kill_at=None):
    env = os.environ.copy()
    env["PYSPARK_PYTHON"] = sys.executable
    env["SPARK_LOCAL_IP"] = "127.0.0.1"
    if kill_at:
        env["CDC_PUBLISH_KILL_AT"] = kill_at
    else:
        env.pop("CDC_PUBLISH_KILL_AT", None)
    completed = subprocess.run(
        [sys.executable, str(Path(__file__).resolve()), "--worker-merge", day],
        cwd=ROOT, env=env,
    )
    return completed.returncode


def run_recover(kill_at=None):
    env = os.environ.copy()
    env["PYSPARK_PYTHON"] = sys.executable
    env["SPARK_LOCAL_IP"] = "127.0.0.1"
    if kill_at:
        env["CDC_PUBLISH_KILL_AT"] = kill_at
    else:
        env.pop("CDC_PUBLISH_KILL_AT", None)
    completed = subprocess.run(
        [sys.executable, str(Path(__file__).resolve()), "--worker-recover"],
        cwd=ROOT, env=env,
    )
    return completed.returncode


def prepare_before_kill(spark):
    reset_ods(spark)
    merge_day(spark, "2026-07-01")


def finish_after_recovery(spark):
    merge_day(spark, "2026-07-02")
    merge_day(spark, "2026-07-03")
    return snapshot(spark)


def baseline(spark):
    reset_ods(spark)
    for day in DAYS:
        merge_day(spark, day)
    return snapshot(spark)


def assert_same(label, actual, expected):
    if actual != expected:
        raise SystemExit(f"{label} mismatch:\nactual={json.dumps(actual)}\nexpected={json.dumps(expected)}")
    print(f"PASS {label}", flush=True)


def worker_merge(day):
    spark = spark_session()
    try:
        merge_day(spark, day)
    finally:
        spark.stop()


def worker_recover():
    spark = spark_session()
    try:
        from warehouse.storage.partition_publish import recover

        base = f"{LAKE}/ods/db=trade/table=order_info"
        fs, jpath = fs_for(spark, base)
        recover(fs, jpath, base, "order_info")
    finally:
        spark.stop()


def main():
    if len(sys.argv) >= 3 and sys.argv[1] == "--worker-merge":
        worker_merge(sys.argv[2])
        return
    if len(sys.argv) == 2 and sys.argv[1] == "--worker-recover":
        worker_recover()
        return

    hdfs_ready()
    spark = spark_session()
    try:
        ingest(spark)
        expected = baseline(spark)
        if not expected["live"] or not expected["deleted"]:
            raise SystemExit(f"baseline is incomplete: {expected}")
        print("baseline", json.dumps(expected), flush=True)

        results = {}
        for point in ("after_pending", "mid_swap", "after_committed", "during_cleanup"):
            prepare_before_kill(spark)
            code = run_worker(KILL_DAY, point)
            if code != -9 and code != 137:
                raise SystemExit(f"{point}: expected SIGKILL, got exit {code}")
            actual = finish_after_recovery(spark)
            assert_same(point, actual, expected)
            results[point] = "matched baseline"

        prepare_before_kill(spark)
        code = run_worker(KILL_DAY, "mid_swap")
        if code not in (-9, 137):
            raise SystemExit(f"recovery setup: expected SIGKILL, got exit {code}")
        if run_recover() != 0:
            raise SystemExit("first recovery failed")
        after_first = snapshot(spark)
        if run_recover() != 0:
            raise SystemExit("second recovery failed")
        assert_same("recovery_twice", snapshot(spark), after_first)
        actual = finish_after_recovery(spark)
        assert_same("recovery_twice_then_merge", actual, expected)
        results["recovery_twice"] = "second recovery left the restored snapshot unchanged"

        prepare_before_kill(spark)
        code = run_worker(KILL_DAY, "mid_swap")
        if code not in (-9, 137):
            raise SystemExit(f"recovery kill setup: expected SIGKILL, got exit {code}")
        code = run_recover("during_recovery")
        if code not in (-9, 137):
            raise SystemExit(f"during_recovery: expected SIGKILL, got exit {code}")
        if run_recover() != 0:
            raise SystemExit("recovery after interrupted recovery failed")
        actual = finish_after_recovery(spark)
        assert_same("recovery_interrupted", actual, expected)
        results["recovery_interrupted"] = "matched baseline"

        report = {
            "lake": LAKE,
            "baseline": expected,
            "results": results,
        }
        out = ROOT / "data/ops/hdfs_publish_recovery.json"
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(report, indent=2), encoding="utf-8")
        print(json.dumps(report, indent=2), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
