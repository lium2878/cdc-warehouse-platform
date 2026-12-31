import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock

from warehouse.sdk import TablePlan
from warehouse.storage.spark_backends import DeltaTables


class BackendTest(unittest.TestCase):
    def test_plan_validates_all_days_before_dispatch(self):
        plan = TablePlan.load("metadata/tables/trade.order_info.json")
        backend = Mock()
        with self.assertRaises(ValueError):
            plan.run(backend, ["2026-07-01", "invalid"])
        backend.merge_day.assert_not_called()
        plan.run(backend, ["2026-07-02", "2026-07-01", "2026-07-02"])
        self.assertEqual([call[0][1] for call in backend.merge_day.call_args_list], ["2026-07-01", "2026-07-02"])

    def test_table_names(self):
        DeltaTables(None, "prod.bronze.events", "prod.silver.orders")
        for name in ["raw; DELETE", "a..b", "a.b.c.d", "RAW"]:
            with self.assertRaises(ValueError):
                DeltaTables(None, "raw", name)

    @unittest.skipUnless(os.getenv("RUN_DELTA_ACCEPTANCE") == "1", "requires Delta Lake jars")
    def test_delta_replay(self):
        from pyspark.sql import SparkSession
        from pyspark.sql.functions import col, from_json
        from streaming.offline_sink.pyspark_kafka_to_hdfs import binlog_frame
        from warehouse.spark_runtime.maxwell_schema import maxwell_schema
        from warehouse.model import build_layers
        from warehouse.order_demo import cohort_layers, cohort_results

        directory = Path("examples/uk_orders")
        config = json.loads((directory / "project.json").read_text())
        plan = TablePlan.load(directory / config["metadata"])
        with tempfile.TemporaryDirectory() as tmp:
            spark = (SparkSession.builder.master("local[2]").appName("delta-acceptance")
                     .config("spark.sql.warehouse.dir", tmp)
                     .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                     .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                     .config("spark.sql.session.timeZone", config["timezone"])
                     .config("spark.sql.shuffle.partitions", "2")
                     .config("spark.databricks.delta.snapshotPartitions", "2").getOrCreate())
            try:
                raw = spark.read.text(str(directory / "events.jsonl"))
                events = raw.select(from_json(col("value"), maxwell_schema()).alias("e")).select("e.*")
                binlog_frame(events).createTempView("raw_events")
                backend = DeltaTables(spark, "raw_events", "default.order_state")
                plan.run(backend, ["2026-07-01", "2026-07-02", "2026-07-03"])
                self.assertEqual(sorted((r.id, r.ver) for r in backend.live().collect()), [(1, 2), (3, 1), (4, 1)])
                plan.run(backend, ["2026-07-02"])
                layers = build_layers(backend.live(), directory / config["model"])
                detail = layers["dwd"]
                actual = [[r.id, r.ver, r.order_status, str(r.pay_amount)] for r in detail.orderBy("id").collect()]
                self.assertEqual(actual, config["expected_orders"])
                sales = layers["ads"].collect()
                self.assertEqual({r.dt: r.paid_orders for r in sales}, config["expected_paid_orders"])
                totals = {r.dt: str(r.paid_gbp) for r in sales}
                self.assertEqual(totals, config["expected_paid_gbp"])
                cohorts = cohort_layers(backend.live(), directory, config["cohorts"])
                self.assertEqual(cohort_results(cohorts["ads"]), config["cohorts"]["expected"])
                self.assertEqual(spark.table(backend.state).where("binlog_type = 3").count(), 1)
            finally:
                spark.stop()
