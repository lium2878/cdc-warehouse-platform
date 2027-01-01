from __future__ import annotations

import json
import os
import sys
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from warehouse.jobs.pyspark_ods_merge import read_events, run_pyspark_merge
from warehouse.order_demo import run_orders


@unittest.skipUnless(os.getenv("RUN_SPARK_ACCEPTANCE") == "1", "requires local Spark and Java")
class OrderAcceptanceTest(unittest.TestCase):
    def setUp(self):
        worker = patch.dict(os.environ, PYSPARK_PYTHON=sys.executable)
        worker.start()
        self.addCleanup(worker.stop)

    def test_interrupted_publication(self):
        from warehouse.spark_runtime.session import create_spark
        from warehouse.storage import partition_publish as pub

        spark = create_spark("publish-recovery")
        self.addCleanup(spark.stop)
        path = spark._jvm.org.apache.hadoop.fs.Path
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            fs = path(tmp).getFileSystem(spark._jsc.hadoopConfiguration())
            old = base / "dt=2026-01-02"
            old.mkdir()
            (old / "history").touch()
            entries = []
            for day in ("2026-01-01", "2026-01-02"):
                stage = base / f"_stage_{day}_42"
                stage.mkdir()
                entries.append((day, path(str(stage))))

            rename = pub._rename

            def interrupt(fs, src, dst):
                if str(src) == str(entries[1][1]):
                    raise KeyboardInterrupt()
                rename(fs, src, dst)

            with patch.object(pub, "_rename", interrupt), self.assertRaises(KeyboardInterrupt):
                pub.publish(fs, path, tmp, "42", entries)
            self.assertFalse(old.exists())
            self.assertTrue((base / "dt=2026-01-01").exists())
            pub.recover(fs, path, tmp, "orders")
            pub.recover(fs, path, tmp, "orders")
            self.assertTrue((old / "history").exists())
            self.assertFalse((base / "dt=2026-01-01").exists())
            (base / "_committed_43/old_2026-01-02").mkdir(parents=True)
            pub.recover(fs, path, tmp, "orders")
            self.assertTrue((old / "history").exists())
            self.assertFalse((base / "_committed_43").exists())

    def test_positioned_snapshot(self):
        from warehouse.spark_runtime.session import create_spark
        from streaming.offline_sink.pyspark_kafka_to_hdfs import run_local_file_batch

        spark = create_spark("positioned-snapshot")
        self.addCleanup(spark.stop)
        spark.conf.set("spark.sql.shuffle.partitions", "2")
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp) / "ods/db=trade/table=order_info"
            base.mkdir(parents=True)
            (base / "_snapshot_position").write_text("mysql-bin.000009:100")
            source = Path(tmp) / "input.jsonl"

            def ingest(positions):
                with source.open("w") as output:
                    for i, pos in enumerate(positions):
                        event = dict(database="trade", table="order_info", ts=100,
                                     type="bootstrap-insert" if i == 0 else "insert", position=pos,
                                     data=dict(id=i, ctime="1970-01-01", ver=1))
                        print(json.dumps(event), file=output)
                run_local_file_batch(str(source), tmp, sensitive_rules=None, spark=spark)

            def merge():
                run_pyspark_merge("metadata/tables/trade.order_info.json", tmp, "1970-01-01",
                                  audit_root=None, spark=spark)

            ingest([None, "mysql-bin.000009:99", "mysql-bin.000009:100", "mysql-bin.000010:4"])
            merge()
            self.assertEqual(sorted(r.id for r in spark.read.parquet(str(base / "dt=*")).collect()), [2, 3])
            ingest([None, None])
            with self.assertRaisesRegex(ValueError, "Maxwell position"):
                merge()

    def test_only_committed_files_advance_progress(self):
        from warehouse.spark_runtime.session import create_spark
        from warehouse.jobs.delay_gate import read_progress
        from streaming.offline_sink.pyspark_kafka_to_hdfs import track_committed_files

        spark = create_spark("committed-progress")
        self.addCleanup(spark.stop)
        spark.conf.set("spark.sql.shuffle.partitions", "2")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "input"
            source.mkdir()
            target = str(root / "ods_binlog")
            checkpoint = str(root / "checkpoint")
            # A new sink can have a metadata directory before its first commit.
            (Path(target) / "_spark_metadata").mkdir(parents=True)
            bootstrap = Path(target) / "db=sales/table=orders/dt=1969-12-31/part-00000.parquet"
            spark.sql("select 'initial' raw_json").write.parquet(str(root / "bootstrap"))
            bootstrap.parent.mkdir(parents=True)
            next((root / "bootstrap").glob("part-*.parquet")).rename(bootstrap)
            initial = read_events(spark, tmp, "sales", "orders", "1969-12-31")
            self.assertEqual([r.raw_json for r in initial.collect()], ["initial"])
            schema = "database_name STRING, table_name STRING, type STRING, ts BIGINT, raw_json STRING, db STRING, table STRING, dt STRING"
            incoming = spark.readStream.schema(schema).json(str(source))
            writer = (incoming.writeStream.option("checkpointLocation", checkpoint)
                      .format("parquet").partitionBy("db", "table", "dt").start(target))
            progress = track_committed_files(spark, tmp, checkpoint, root / "progress")
            try:
                (source / "events.json").write_text('{"database_name":"sales","table_name":"orders","type":"insert","ts":100,"raw_json":"first","db":"sales","table":"orders","dt":"1970-01-01"}')
                (source / "snapshot.json").write_text('{"database_name":"sales","table_name":"orders","type":"bootstrap-insert","ts":300,"raw_json":"snapshot","db":"sales","table":"orders","dt":"1970-01-01"}')
                writer.processAllAvailable()
                progress.processAllAvailable()
                saved = read_progress(root / "progress", "sales", "orders")
                self.assertEqual(saved["latest_event_ts"], 100)
                partition = target + "/db=sales/table=orders/dt=1970-01-01"
                spark.sql("select 'sales' database_name, 'orders' table_name, 200L ts, 'bad' raw_json").write.mode("append").parquet(partition)
                committed = read_events(spark, tmp, "sales", "orders", "1970-01-01")
                self.assertCountEqual([r.raw_json for r in committed.collect()], ["first", "snapshot"])
                progress.processAllAvailable()
                self.assertEqual(read_progress(root / "progress", "sales", "orders"), saved)
            finally:
                progress.stop()
                writer.stop()

    def test_model_quality_and_rollup(self):
        from warehouse.model import build_layers
        from warehouse.spark_runtime.session import create_spark

        spark = create_spark("model-quality")
        self.addCleanup(spark.stop)
        spark.conf.set("spark.sql.shuffle.partitions", "2")

        def build(rows):
            frame = spark.sql(f"""SELECT * FROM VALUES {rows}
                              AS t(id, user_id, dt, order_status, pay_amount)""")
            return build_layers(frame, "metadata/models/uk_orders.json")

        row = "(1, 10, '2026-07-01', ' paid ', 10.20)"
        with self.assertRaisesRegex(ValueError, "duplicate key"):
            build(row + "," + row)
        with self.assertRaisesRegex(ValueError, "non_negative:pay_amount"):
            build("(1,10,'2026-07-01','PAID',-1)")
        with self.assertRaisesRegex(ValueError, "not_null:user_id"):
            build("(1,NULL,'2026-07-01','PAID',10)")

        layers = build(row + """, (2,10,'2026-07-01','PAID',5.50),
                       (3,11,'2026-07-01','PAID',2), (4,11,'2026-07-01','REFUNDED',10)""")
        self.assertEqual(sorted(r.user_orders for r in layers["dws"].collect()), [1, 2])
        sales = layers["ads"].first()
        self.assertEqual((str(sales.paid_gbp), sales.paid_orders), ("17.70", 3))

    def test_layers_preserve_inactive_user_date(self):
        from warehouse.jobs.pyspark_layer_sql import run_layers
        from warehouse.spark_runtime.session import create_spark

        spark = create_spark("layer-recovery")
        self.addCleanup(spark.stop)
        spark.conf.set("spark.sql.shuffle.partitions", "2")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            pending = root / "ods/db=trade/table=order_info/_pending_123"
            pending.mkdir(parents=True)
            with self.assertRaisesRegex(RuntimeError, "recover"):
                run_layers(tmp, "2026-07-02", spark=spark)
            pending.rmdir()
            prev = root / "dwt/dwt_trade_user_td/dt=2026-07-01"
            spark.sql("""SELECT 7L user_id, 2L total_order_cnt, cast(90 as decimal(29,2)) total_pay_amount,
                         '2026-06-01' first_order_date, '2026-06-30' last_order_date""").write.parquet(str(prev))
            orders = root / "ods/db=trade/table=order_info/dt=2026-07-02"
            spark.sql("SELECT 1D pay_amount").write.parquet(str(orders))
            with self.assertRaisesRegex(ValueError, "rebuild pay_amount"):
                run_layers(tmp, "2026-07-02", spark=spark)
            spark.sql("""SELECT 1L id, 8L user_id, 'paid' order_status, 1 ver,
                         cast('9007199254740992.01' as decimal(18,2)) pay_amount""").write.mode("overwrite").parquet(str(orders))
            run_layers(tmp, "2026-07-02", spark=spark)
            user = spark.read.parquet(str(prev.parent / "dt=2026-07-02")).where("user_id=7").first()
            self.assertEqual((user.last_order_date, user.total_order_cnt), ("2026-06-30", 2))
            ads = spark.read.parquet(str(root / "ads/ads_trade_dashboard_1d/dt=2026-07-02"))
            self.assertEqual(str(ads.where("metric_name = 'total_gmv'").first().metric_value),
                             "9007199254741082.010000")

    def test_dimension_guards(self):
        from warehouse.model import build_layers
        from warehouse.spark_runtime.session import create_spark

        spark = create_spark("dimension-checks")
        self.addCleanup(spark.stop)
        spark.conf.set("spark.sql.shuffle.partitions", "2")
        source = spark.sql("""SELECT 1 id, 10 user_id, '2026-07-01' dt, 'PAID' order_status,
                              10 pay_amount""")

        def join(keys):
            users = spark.sql(f"""SELECT id, '2026-02-01' register_time, 'private' email
                                  FROM VALUES {keys} AS u(id)""")
            return build_layers(source, "metadata/models/uk_order_cohorts.json",
                                dimensions={"user.user_info": users})

        for keys, message in [("(10),(10)", "duplicate dimension"), ("(10),(NULL)", "null or duplicate"),
                              ("('10')", "type mismatch"), ("(11)", "not_null:signup_month")]:
            with self.subTest(keys=keys), self.assertRaisesRegex(ValueError, message):
                join(keys)
        layers = join("(10)")
        self.assertEqual(layers["dim_users"].columns, ["id", "signup_month"])
        self.assertNotIn("email", layers["dwd"].columns)

    def test_replay_and_unreadable_snapshot(self):
        from warehouse.spark_runtime.session import create_spark

        spark = create_spark("order-acceptance")
        self.addCleanup(spark.stop)
        spark.conf.set("spark.sql.shuffle.partitions", "2")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "lake"
            result = run_orders(spark, "examples/uk_orders/project.json", root)
            self.assertTrue(result["passed"])
            self.assertEqual(result["event_days"], ["2026-07-01", "2026-07-02", "2026-07-03"])
            self.assertEqual(spark.conf.get("spark.sql.session.timeZone"), "Europe/London")

            def replay():
                run_pyspark_merge("metadata/tables/trade.order_info.json", root,
                                  "2026-07-02", audit_root=None, spark=spark)

            base = root / "ods/db=trade/table=order_info"
            # Legacy crash between renames: replay only stale updates. Order 3
            # and the deletion marker for order 2 exist solely in the backup.
            (base / "dt=2026-07-01").rename(base / "_previous_2026-07-01_123")
            run_pyspark_merge("metadata/tables/trade.order_info.json", root,
                              "2026-07-03", audit_root=None, spark=spark)
            self.assertTrue((base / "dt=2026-07-01/_deleted").exists())
            rows = spark.read.parquet(str(base / "dt=*")).orderBy("id").collect()
            self.assertEqual([(r.id, r.ver) for r in rows], [(1, 2), (3, 1), (4, 1)])
            original = base / "dt=2026-07-01/part-00000.parquet"
            before = original.read_bytes()
            corrupt = base / "dt=2026-07-02/part-00000.parquet"
            corrupt.write_bytes(b"broken")
            with self.assertRaisesRegex(Exception, "Parquet|parquet|Checksum"):
                replay()
            self.assertEqual(original.read_bytes(), before)
            self.assertEqual(corrupt.read_bytes(), b"broken")
            self.assertFalse(list(base.glob("_stage_*")))
