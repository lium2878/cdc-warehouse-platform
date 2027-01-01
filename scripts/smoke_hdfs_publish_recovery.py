"""SIGKILL the PySpark ODS merge on real HDFS and check publication recovery.

Opt-in. Requires RUN_HDFS_RECOVERY=1, the repo Docker HDFS services, and PySpark.
Not part of default CI. Fault injection stays in this process via unittest.mock.
"""
from __future__ import annotations

import json
import os
import re
import signal
import subprocess
import sys
import uuid
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

TEST_ROOT = "hdfs://hdfs-namenode:8020/warehouse/hdfs_recovery_test"
OWNER_FILE = "_hdfs_recovery_owner"
SENTINEL_PREFIX = "sentinel_"
META = "metadata/tables/trade.order_info.json"
EVENTS = ROOT / "examples/uk_orders/events.jsonl"
DAYS = ["2026-07-01", "2026-07-02", "2026-07-03"]
KILL_DAY = "2026-07-02"
TOKEN_RE = re.compile(r"^[0-9a-f]{32}$")
UNCOMMITTED = ("after_pending", "after_old_moved", "mid_swap")
COMMITTED = ("after_committed", "partial_cleanup")


def require_enabled():
    if os.environ.get("RUN_HDFS_RECOVERY") != "1":
        raise SystemExit("set RUN_HDFS_RECOVERY=1 to run the HDFS recovery acceptance")


def run_lake():
    lake = os.environ.get("HDFS_RECOVERY_LAKE", "")
    token = os.environ.get("HDFS_RECOVERY_TOKEN", "")
    if not TOKEN_RE.fullmatch(token) or lake != f"{TEST_ROOT}/{token}":
        raise SystemExit("worker lake path is not the UUID directory created for this run")
    return lake, token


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


def write_text(fs, jpath, path, text):
    stream = fs.create(jpath(path), True)
    try:
        stream.writeBytes(text)
    finally:
        stream.close()


def read_text(fs, jpath, path):
    stream = fs.open(jpath(path))
    try:
        value = stream.readLine()
        if stream.readLine() is not None:
            raise SystemExit(f"unexpected extra line in {path}")
        return value
    finally:
        stream.close()


def assert_owned(spark, lake, token):
    if lake != f"{TEST_ROOT}/{token}" or not TOKEN_RE.fullmatch(token):
        raise SystemExit(f"refusing path outside this run: {lake}")
    fs, jpath = fs_for(spark, lake)
    marker = f"{lake}/{OWNER_FILE}"
    if not fs.exists(jpath(marker)) or read_text(fs, jpath, marker) != token:
        raise SystemExit(f"run directory is not owned by this acceptance: {lake}")


def create_run_dir(spark):
    token = uuid.uuid4().hex
    lake = f"{TEST_ROOT}/{token}"
    fs, jpath = fs_for(spark, TEST_ROOT)
    if not fs.exists(jpath(TEST_ROOT)) and not fs.mkdirs(jpath(TEST_ROOT)):
        raise SystemExit(f"cannot create test root {TEST_ROOT}")
    if fs.exists(jpath(lake)):
        raise SystemExit(f"run directory already exists: {lake}")
    if not fs.mkdirs(jpath(lake)):
        raise SystemExit(f"cannot create {lake}")
    write_text(fs, jpath, f"{lake}/{OWNER_FILE}", token)
    return lake, token


def cleanup_run(spark, lake, token):
    assert_owned(spark, lake, token)
    fs, jpath = fs_for(spark, lake)
    if lake.rstrip("/") == TEST_ROOT or not fs.delete(jpath(lake), True):
        raise SystemExit(f"cannot remove owned run directory {lake}")


def require_token(token):
    if not TOKEN_RE.fullmatch(token):
        raise SystemExit(f"invalid recovery token: {token}")
    return token


def sentinel_path(token):
    return f"{TEST_ROOT}/{SENTINEL_PREFIX}{require_token(token)}"


def create_sentinel(spark, token):
    path = sentinel_path(token)
    content = require_token(token)
    fs, jpath = fs_for(spark, TEST_ROOT)
    if not fs.exists(jpath(TEST_ROOT)) and not fs.mkdirs(jpath(TEST_ROOT)):
        raise SystemExit(f"cannot create test root {TEST_ROOT}")
    if fs.exists(jpath(path)):
        raise SystemExit(f"sentinel already exists: {path}")
    write_text(fs, jpath, path, content)
    recorded = read_text(fs, jpath, path)
    if recorded != content:
        raise SystemExit(f"sentinel content was not recorded: {path}")
    return path, recorded


def assert_sentinel_unchanged(spark, path, token, content):
    expected = sentinel_path(token)
    if path != expected:
        raise SystemExit(f"sentinel path is not this run's file: {path}")
    if content != token:
        raise SystemExit("recorded sentinel content does not match this run")
    fs, jpath = fs_for(spark, TEST_ROOT)
    if not fs.exists(jpath(TEST_ROOT)):
        raise SystemExit("test root was deleted")
    if not fs.exists(jpath(path)):
        raise SystemExit("this run's sentinel is missing after cleanup")
    if read_text(fs, jpath, path) != content:
        raise SystemExit("this run's sentinel content changed")


def remove_own_sentinel(spark, path, token):
    expected = sentinel_path(token)
    if path != expected or path.rstrip("/") == TEST_ROOT:
        raise SystemExit(f"refusing to remove a sentinel that is not this run's: {path}")
    fs, jpath = fs_for(spark, path)
    if fs.exists(jpath(path)) and not fs.delete(jpath(path), False):
        raise SystemExit(f"cannot remove sentinel {path}")
    if fs.exists(jpath(path)):
        raise SystemExit("sentinel still present after removal")


def finish_sentinel(spark, path, token, content):
    assert_sentinel_unchanged(spark, path, token, content)
    print("PASS sentinel", flush=True)
    remove_own_sentinel(spark, path, token)
    print("PASS sentinel_removed", flush=True)


def reset_ods(spark, lake, token):
    assert_owned(spark, lake, token)
    fs, jpath = fs_for(spark, lake)
    ods = jpath(f"{lake}/ods")
    if fs.exists(ods) and not fs.delete(ods, True):
        raise SystemExit(f"cannot reset {ods}")


def ingest(spark, lake, token):
    from streaming.offline_sink.pyspark_kafka_to_hdfs import run_local_file_batch

    assert_owned(spark, lake, token)
    run_local_file_batch(str(EVENTS), lake, sensitive_rules=None, spark=spark)


def merge_day(spark, lake, day):
    from warehouse.jobs.pyspark_ods_merge import run_pyspark_merge

    run_pyspark_merge(META, lake, day, audit_root=None, spark=spark)


def snapshot(spark, lake):
    base = f"{lake}/ods/db=trade/table=order_info"
    fs, jpath = fs_for(spark, base)
    live, deleted = [], []
    if not fs.exists(jpath(base)):
        return {"live": live, "deleted": deleted}
    for item in fs.listStatus(jpath(base)):
        name = item.getPath().getName()
        if not name.startswith("dt="):
            continue
        dt = name[3:]
        for row in spark.read.parquet(f"{base}/{name}").collect():
            live.append([int(row.id), int(row.ver), f"{float(row.pay_amount):.2f}", row.order_status, dt])
        deleted_path = jpath(f"{base}/{name}/_deleted")
        if fs.exists(deleted_path):
            for row in spark.read.parquet(f"{base}/{name}/_deleted").collect():
                deleted.append([int(row.id), int(row.ver), dt])
    return {"live": sorted(live), "deleted": sorted(deleted)}


def leftovers(spark, lake):
    base = f"{lake}/ods/db=trade/table=order_info"
    fs, jpath = fs_for(spark, base)
    if not fs.exists(jpath(base)):
        return []
    names = []
    for item in fs.listStatus(jpath(base)):
        name = item.getPath().getName()
        if name.startswith(("_pending_", "_committed_", "_stage_")):
            names.append(name)
    return sorted(names)


def install_fault(point):
    from warehouse.storage import partition_publish as pub

    real_rename = pub._rename
    real_remove = pub._remove
    swapped = {"count": 0}

    def kill():
        os.kill(os.getpid(), signal.SIGKILL)

    def rename(fs, src, dst):
        src_name, dst_name = str(src), str(dst)
        if point == "after_pending":
            kill()
        real_rename(fs, src, dst)
        if point == "after_old_moved" and "/_pending_" in dst_name and "/old_" in dst_name:
            kill()
        if point == "mid_swap" and "/_stage_" in src_name and "/dt=" in dst_name:
            swapped["count"] += 1
            if swapped["count"] == 1:
                kill()
        if point == "after_committed" and "/_pending_" in src_name and "/_committed_" in dst_name:
            kill()
        if point == "during_recovery" and "/_pending_" in src_name and "/old_" in src_name and "/dt=" in dst_name:
            kill()

    def remove(fs, path):
        name = str(path).rstrip("/").rsplit("/", 1)[-1]
        if point == "partial_cleanup" and name.startswith("_committed_"):
            children = list(fs.listStatus(path) or [])
            if not children:
                raise SystemExit("committed journal has no child to partially delete")
            if not fs.delete(children[0].getPath(), True):
                raise SystemExit(f"cannot partially delete {children[0].getPath()}")
            kill()
        real_remove(fs, path)

    return patch.object(pub, "_rename", rename), patch.object(pub, "_remove", remove)


def worker_env(lake, token, kill_at=None):
    env = os.environ.copy()
    env["RUN_HDFS_RECOVERY"] = "1"
    env["HDFS_RECOVERY_LAKE"] = lake
    env["HDFS_RECOVERY_TOKEN"] = token
    env["PYSPARK_PYTHON"] = sys.executable
    env["SPARK_LOCAL_IP"] = "127.0.0.1"
    env.pop("CDC_PUBLISH_KILL_AT", None)
    if kill_at:
        env["HDFS_RECOVERY_KILL"] = kill_at
    else:
        env.pop("HDFS_RECOVERY_KILL", None)
    return env


def run_worker(lake, token, day, kill_at=None):
    completed = subprocess.run(
        [sys.executable, str(Path(__file__).resolve()), "--worker-merge", day],
        cwd=ROOT, env=worker_env(lake, token, kill_at),
    )
    return completed.returncode


def run_recover(lake, token, kill_at=None):
    completed = subprocess.run(
        [sys.executable, str(Path(__file__).resolve()), "--worker-recover"],
        cwd=ROOT, env=worker_env(lake, token, kill_at),
    )
    return completed.returncode


def expect_kill(label, code):
    if code not in (-9, 137):
        raise SystemExit(f"{label}: expected SIGKILL, got exit {code}")


def assert_same(label, actual, expected):
    if actual != expected:
        raise SystemExit(f"{label} mismatch:\nactual={json.dumps(actual)}\nexpected={json.dumps(expected)}")
    print(f"PASS {label}", flush=True)


def assert_recovered(spark, lake, label, expected):
    assert_same(label, snapshot(spark, lake), expected)
    left = leftovers(spark, lake)
    if left:
        raise SystemExit(f"{label}: journals or staging directories remain: {left}")
    print(f"PASS {label}_cleaned", flush=True)


def prepare_before_kill(spark, lake, token):
    reset_ods(spark, lake, token)
    merge_day(spark, lake, "2026-07-01")


def finish_after_recovery(spark, lake):
    merge_day(spark, lake, "2026-07-02")
    merge_day(spark, lake, "2026-07-03")
    return snapshot(spark, lake)


def reference_snapshots(spark, lake, token):
    reset_ods(spark, lake, token)
    merge_day(spark, lake, "2026-07-01")
    before = snapshot(spark, lake)
    merge_day(spark, lake, "2026-07-02")
    after_day2 = snapshot(spark, lake)
    merge_day(spark, lake, "2026-07-03")
    full = snapshot(spark, lake)
    if not full["live"] or not full["deleted"] or before == after_day2:
        raise SystemExit(f"reference snapshots are incomplete: {before} {after_day2} {full}")
    return before, after_day2, full


def worker_merge(day):
    require_enabled()
    lake, token = run_lake()
    spark = spark_session()
    try:
        assert_owned(spark, lake, token)
        point = os.environ.get("HDFS_RECOVERY_KILL")
        if point:
            rename_patch, remove_patch = install_fault(point)
            with rename_patch, remove_patch:
                merge_day(spark, lake, day)
        else:
            merge_day(spark, lake, day)
    finally:
        spark.stop()


def worker_recover():
    require_enabled()
    lake, token = run_lake()
    spark = spark_session()
    try:
        assert_owned(spark, lake, token)
        from warehouse.storage.partition_publish import recover

        base = f"{lake}/ods/db=trade/table=order_info"
        fs, jpath = fs_for(spark, base)
        point = os.environ.get("HDFS_RECOVERY_KILL")
        if point:
            rename_patch, remove_patch = install_fault(point)
            with rename_patch, remove_patch:
                recover(fs, jpath, base, "order_info")
        else:
            recover(fs, jpath, base, "order_info")
    finally:
        spark.stop()


def main():
    require_enabled()
    if len(sys.argv) >= 3 and sys.argv[1] == "--worker-merge":
        worker_merge(sys.argv[2])
        return
    if len(sys.argv) == 2 and sys.argv[1] == "--worker-recover":
        worker_recover()
        return
    if len(sys.argv) != 1:
        raise SystemExit("usage: RUN_HDFS_RECOVERY=1 python3 scripts/smoke_hdfs_publish_recovery.py")

    hdfs_ready()
    spark = spark_session()
    lake = token = sentinel = content = None
    try:
        lake, token = create_run_dir(spark)
        sentinel, content = create_sentinel(spark, token)
        os.environ["HDFS_RECOVERY_LAKE"] = lake
        os.environ["HDFS_RECOVERY_TOKEN"] = token
        ingest(spark, lake, token)
        before, after_day2, expected = reference_snapshots(spark, lake, token)
        print("baseline", json.dumps(expected), flush=True)

        results = {}
        for point in UNCOMMITTED + COMMITTED:
            prepare_before_kill(spark, lake, token)
            expect_kill(point, run_worker(lake, token, KILL_DAY, point))
            if run_recover(lake, token) != 0:
                raise SystemExit(f"{point}: recovery failed")
            restored = before if point in UNCOMMITTED else after_day2
            assert_recovered(spark, lake, f"{point}_recovered", restored)
            assert_same(f"{point}_rerun", finish_after_recovery(spark, lake), expected)
            results[point] = "recovered snapshot checked before rerun; rerun matched baseline"

        prepare_before_kill(spark, lake, token)
        expect_kill("recovery_twice setup", run_worker(lake, token, KILL_DAY, "after_old_moved"))
        if run_recover(lake, token) != 0:
            raise SystemExit("first recovery failed")
        assert_recovered(spark, lake, "recovery_twice_first", before)
        if run_recover(lake, token) != 0:
            raise SystemExit("second recovery failed")
        assert_recovered(spark, lake, "recovery_twice_second", before)
        assert_same("recovery_twice_rerun", finish_after_recovery(spark, lake), expected)
        results["recovery_twice"] = "both recoveries restored the pre-publish snapshot"

        prepare_before_kill(spark, lake, token)
        expect_kill("recovery kill setup", run_worker(lake, token, KILL_DAY, "after_old_moved"))
        expect_kill("during_recovery", run_recover(lake, token, "during_recovery"))
        if run_recover(lake, token) != 0:
            raise SystemExit("recovery after interrupted recovery failed")
        assert_recovered(spark, lake, "recovery_interrupted", before)
        assert_same("recovery_interrupted_rerun", finish_after_recovery(spark, lake), expected)
        results["recovery_interrupted"] = "second recovery restored the pre-publish snapshot before rerun"

        report = {"lake": lake, "baseline": expected, "results": results}
        out = ROOT / "data/ops/hdfs_publish_recovery.json"
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(report, indent=2), encoding="utf-8")
        print(json.dumps(report, indent=2), flush=True)
    finally:
        try:
            cleanup_error = None
            try:
                if lake and token:
                    cleanup_run(spark, lake, token)
            except BaseException as exc:
                cleanup_error = exc
            if sentinel and token and content:
                finish_sentinel(spark, sentinel, token, content)
            if cleanup_error:
                raise cleanup_error
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
