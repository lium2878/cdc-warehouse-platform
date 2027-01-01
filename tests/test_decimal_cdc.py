import json
import os
import sys
import unittest
from unittest.mock import patch
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory

from warehouse.metadata_loader import load_table_metadata
from warehouse.spark_runtime.cdc import prepare_changes


@unittest.skipUnless(os.getenv("RUN_SPARK_ACCEPTANCE") == "1", "requires local Spark")
class DecimalCdcTest(unittest.TestCase):
    def setUp(self):
        worker = patch.dict(os.environ, PYSPARK_PYTHON=sys.executable)
        worker.start()
        self.addCleanup(worker.stop)

    def test_model_comparison_rejects_missing_detail_and_handles_no_payments(self):
        from warehouse.jobs import pyspark_layer_sql as layers
        from warehouse.spark_runtime.session import create_spark

        spark = create_spark("order-model-compare")
        self.addCleanup(spark.stop)
        spark.conf.set("spark.sql.shuffle.partitions", "2")
        spark.sql("select 8L id, 'Alice' user_name").createOrReplaceTempView("ods_user_user_info_dic")
        spark.sql("""select 1L id, 8L user_id, 'UK1' order_no, ' refunded ' order_status,
                     cast(10.01 as decimal(18,2)) pay_amount, '2026-07-01' ctime, '2026-07-02' utime
                  """).createOrReplaceTempView("ods_trade_order_info_dic")
        day = "2026-07-01"
        detail, summary, daily = layers._model_orders(spark, day)
        row = detail.first()
        self.assertEqual((row.user_name, row.order_status), ("Alice", " refunded "))
        self.assertEqual(tuple(daily.first()), (0, 0))
        with patch.object(layers, "_model_orders", return_value=(detail.limit(0), summary, daily)):
            with self.assertRaisesRegex(ValueError, "DWD order model differs"):
                layers._compare_orders(spark, day)

    def test_late_refund_delete_and_retry(self):
        from warehouse.jobs import pyspark_layer_sql as layers
        from warehouse.jobs.pyspark_ods_merge import run_pyspark_merge, ORDER_REFRESH_MARKER
        from warehouse.spark_runtime.session import create_spark
        from streaming.offline_sink.pyspark_kafka_to_hdfs import run_local_file_batch

        spark = create_spark("order-backfill")
        self.addCleanup(spark.stop)
        spark.conf.set("spark.sql.shuffle.partitions", "2")
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        root = Path(folder.name)
        first, second = "2026-07-01", "2026-07-02"
        run_local_file_batch("examples/uk_orders/events.jsonl", str(root), sensitive_rules=None, spark=spark)

        def merge(day):
            run_pyspark_merge("metadata/tables/trade.order_info.json", str(root), day,
                              audit_root=None, spark=spark)

        def metrics(day):
            frame = spark.read.parquet(str(root / f"ads/ads_trade_dashboard_1d/dt={day}"))
            return {r.metric_name: r.metric_value for r in frame.collect()}

        merge(first)
        layers.run_layers(str(root), first, spark=spark)
        self.assertEqual(metrics(first)["gmv"], 190)
        merge(second)
        marker = root / f"ods/db=trade/table=order_info/dt={first}" / ORDER_REFRESH_MARKER
        original = layers._run_orders

        def interrupt(session, lake, day, written, mode):
            if day == second:
                raise RuntimeError("simulated failure")
            original(session, lake, day, written, mode)

        with patch.object(layers, "_run_orders", interrupt), self.assertRaisesRegex(RuntimeError, "simulated"):
            layers.run_layers(str(root), second, spark=spark)
        self.assertTrue(marker.exists())
        self.assertEqual(layers.run_layers(str(root), second, spark=spark, order_mode="compare"), [])
        self.assertTrue(marker.exists())
        self.assertFalse((root / f"ads/ads_trade_dashboard_1d/dt={second}").exists())
        written = layers.run_layers(str(root), second, spark=spark, order_mode="model")
        self.assertFalse(marker.exists())
        self.assertFalse(any("comment" in path and first in path for path in written))
        self.assertEqual(metrics(first)["gmv"], 40)
        self.assertEqual(metrics(first)["pay_user_cnt"], 1)
        self.assertEqual(metrics(second)["total_gmv"], 90)
        # Manual backfill of day one must refresh already published later balances.
        written = layers.run_layers(str(root), first, spark=spark)
        self.assertIn(str(root / f"ads/ads_trade_dashboard_1d/dt={second}"), written)
        self.assertEqual(metrics(second)["total_gmv"], 90)
        marker.parent.rename(marker.parent.with_name("_missing"))
        with self.assertRaisesRegex(RuntimeError, "missing order ODS"):
            layers.run_layers(str(root), first, spark=spark)
        self.assertEqual(metrics(first)["gmv"], 40)

    def test_decimal_limit_and_invalid_values(self):
        from warehouse.spark_runtime.session import create_spark

        spark = create_spark("decimal-boundary")
        self.addCleanup(spark.stop)
        metadata = load_table_metadata(Path("metadata/tables/trade.order_info.json"))

        def changes(amount, resources):
            event = {"type": "update", "data": {"id": 1, "ver": 2, "ctime": "2026-07-01",
                                                 "pay_amount": amount}}
            raw = spark.createDataFrame([(json.dumps(event),)], ["raw_json"])
            return prepare_changes(raw, metadata, resources)

        with ExitStack() as resources:
            amount = "9999999999999999.99"
            self.assertEqual(str(changes(amount, resources).first().pay_amount), amount)
        for bad in ("0.001", "10000000000000000.00", "invalid"):
            with self.subTest(bad=bad), ExitStack() as resources:
                with self.assertRaisesRegex(ValueError, "invalid decimal"):
                    changes(bad, resources)
