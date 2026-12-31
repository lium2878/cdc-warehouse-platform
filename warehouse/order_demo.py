"""Isolated UK retail acceptance run. The supplied Spark session belongs to the caller."""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from warehouse.model import build_layers
from warehouse.sdk import TablePlan
from streaming.offline_sink.pyspark_kafka_to_hdfs import run_local_file_batch


def cohort_layers(orders, directory, config):
    users = orders.sparkSession.read.json(str(directory / config["users"]))
    return build_layers(orders, directory / config["model"], dimensions={"user.user_info": users})


def cohort_results(sales):
    return [[str(r.dt), r.signup_month, str(r.paid_gbp), r.paying_users]
            for r in sales.orderBy("dt", "signup_month").collect()]


def run_orders(spark, config_path, output):
    config_path = Path(config_path).resolve()
    config = json.loads(config_path.read_text(encoding="utf-8"))
    metadata_path = config_path.parent / config["metadata"]
    plan = TablePlan.load(metadata_path)
    table = plan.partition_path
    root = Path(output).resolve()
    root.mkdir(parents=True, exist_ok=False)
    session = spark.newSession()
    session.conf.set("spark.sql.session.timeZone", config["timezone"])
    session.conf.set("spark.sql.shuffle.partitions", "2")
    session.conf.set("spark.sql.ansi.enabled", "true")
    run_local_file_batch(str(config_path.parent / config["events"]), str(root),
                         sensitive_rules=None, spark=session)
    days = sorted(p.name[3:] for p in (root / "ods_binlog" / table).glob("dt=*"))
    days = plan.merge_days(session, root, days, audit_root=root / "audit")

    orders = session.read.parquet(str(root / "ods" / table / "dt=*"))
    layers = build_layers(orders, config_path.parent / config["model"])
    layers["dwd"].write.partitionBy("dt").parquet(str(root / "dwd" / "orders"))
    detail = session.read.parquet(str(root / "dwd" / "orders"))
    layers["dws"].write.partitionBy("dt").parquet(str(root / "dws" / "user_sales"))
    layers["ads"].write.parquet(str(root / "ads" / "daily_sales"))
    actual = [[r.id, r.ver, r.order_status, str(r.pay_amount)] for r in detail.orderBy("id").collect()]
    sales = session.read.parquet(str(root / "ads" / "daily_sales")).collect()
    totals = {str(r.dt): str(r.paid_gbp) for r in sales}
    counts = {str(r.dt): r.paid_orders for r in sales}
    report = {"event_days": days, "orders": actual, "paid_gbp": totals, "paid_orders": counts,
              "passed": (actual == config["expected_orders"] and totals == config["expected_paid_gbp"]
                         and counts == config["expected_paid_orders"])}
    if "cohorts" in config:
        cohorts = cohort_layers(orders, config_path.parent, config["cohorts"])
        cohorts["dim_users"].write.parquet(str(root / "dim" / "users"))
        destination = str(root / "ads" / "cohort_sales")
        cohorts["ads"].write.parquet(destination)
        report["cohorts"] = cohort_results(session.read.parquet(destination))
        report["passed"] &= report["cohorts"] == config["cohorts"]["expected"]
    (root / "validation.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    if not report["passed"]:
        raise ValueError(f"order reconciliation failed: {report}")
    return report


def main():
    from warehouse.spark_runtime.session import create_spark

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config")
    parser.add_argument("--output", required=True, help="New directory for the synthetic run")
    args = parser.parse_args()
    spark = create_spark("uk-orders-acceptance")
    try:
        print(json.dumps(run_orders(spark, args.config, args.output), sort_keys=True))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
