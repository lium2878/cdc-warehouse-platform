from __future__ import annotations

import unittest
import json
import tempfile
from pathlib import Path

from scripts.spark_sql_ods_merge_daily import binlog_partitions, run_daily_merge
from warehouse.storage.binlog_parquet import event_to_binlog_row, write_local_parquet as write_binlog_parquet
from unittest.mock import patch
from warehouse.jobs.delay_gate import write_progress


METADATA = {
    "primary_keys": ["id"],
    "version_column": "ver",
    "columns": [
        {"name": "id", "type": "bigint"},
        {"name": "batchnumber", "type": "string"},
        {"name": "batchtype", "type": "string"},
        {"name": "ctime", "type": "string"},
        {"name": "utime", "type": "string"},
        {"name": "ver", "type": "int"}
    ]
}


class BinlogMergeTest(unittest.TestCase):
    def test_daily_merge_dispatches_only_requested_table(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            metadata_root = root / "metadata"
            metadata_root.mkdir()
            metadata_path = metadata_root / "basiccomment.avatar_commentbatchsource.json"
            metadata = dict(METADATA)
            metadata.update({
                "source_database": "basiccomment",
                "source_table": "avatar_commentbatchsource",
                "partition_column": "ctime",
            })
            metadata_path.write_text(json.dumps(metadata), encoding="utf-8")

            (root / "lake").mkdir()
            (root / "lake/_business_timezone").write_text("Europe/London", encoding="utf-8")
            binlog_dir = root / "lake/ods_binlog/db=basiccomment/table=avatar_commentbatchsource/dt=2026-07-06"
            binlog_file = binlog_dir / "part-00000.parquet"
            write_binlog_parquet(binlog_file, [event_to_binlog_row({
                "database": "basiccomment",
                "table": "avatar_commentbatchsource",
                "type": "insert",
                "ts": 100,
                "xid": 1,
                "data": {
                    "id": 1,
                    "batchnumber": "B1",
                    "batchtype": "normal",
                    "ctime": "2026-07-06 09:00:00",
                    "utime": "2026-07-06 09:00:00",
                    "ver": 1
                }
            })])

            partitions = binlog_partitions(metadata_path, root / "lake")
            self.assertEqual(partitions[0], "2026-07-06")

            (metadata_root / "ignored.json").write_text("invalid")
            args = (metadata_root, root / "lake", "2026-07-06", root / "progress", 0)
            with self.assertRaisesRegex(ValueError, "unknown merge source"):
                run_daily_merge(*args, source="bad.source")
            with patch("scripts.spark_sql_ods_merge_daily.run_pyspark_merge") as merge:
                source = metadata_path.stem
                checkpoint = root / "checkpoint"
                (checkpoint / "commits").mkdir(parents=True)
                (checkpoint / "offsets").mkdir()
                (checkpoint / "commits" / "1").write_text("v1\n")
                (checkpoint / "offsets" / "1").write_text('v1\n{}\n{"cdc.incremental.binlog":{"0":1}}\n')
                env = {
                    "SPARK_STREAMING_CHECKPOINT": str(checkpoint),
                    "KAFKA_BOOTSTRAP_SERVERS": "unused",
                    "KAFKA_TOPIC": "cdc.incremental.binlog",
                    "BUSINESS_TIMEZONE": "Europe/London",
                }
                with patch.dict("os.environ", env), patch(
                    "warehouse.kafka_offsets.live_partition_bounds",
                    lambda *_: {0: {"earliest": 0, "end": 1}},
                ):
                    with self.assertRaisesRegex(RuntimeError, "blocked|waiting for committed Parquet progress"):
                        run_daily_merge(*args, source=source)
                merge.assert_not_called()
                write_progress(root / "progress", "basiccomment", "avatar_commentbatchsource", 100, "2026-07-07")
                bounds = {"cdc.incremental.binlog": None}
                def fake_bounds(servers, topic):
                    return {0: {"earliest": 0, "end": 1}}
                with patch.dict("os.environ", env), patch("warehouse.kafka_offsets.live_partition_bounds", fake_bounds):
                    messages = run_daily_merge(*args, source=source)
                self.assertEqual(len(messages), 1)
                merge.assert_called_once_with(str(metadata_path), str(root / "lake"), "2026-07-06",
                                              audit_root="data/ops/merge_audit", backup_root=None)

    def test_missing_second_table_input_publishes_nothing(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            metadata_root = root / "metadata"
            metadata_root.mkdir()
            for name, database, table in (
                ("a.orders.json", "a", "orders"),
                ("b.orders.json", "b", "orders"),
            ):
                metadata = dict(METADATA)
                metadata.update({"source_database": database, "source_table": table, "partition_column": "ctime"})
                (metadata_root / name).write_text(json.dumps(metadata), encoding="utf-8")
            (root / "lake").mkdir()
            (root / "lake/_business_timezone").write_text("Europe/London", encoding="utf-8")
            binlog = root / "lake/ods_binlog/db=a/table=orders/dt=2026-07-06"
            write_binlog_parquet(binlog / "part-00000.parquet", [event_to_binlog_row({
                "database": "a", "table": "orders", "type": "insert", "ts": 100, "xid": 1,
                "data": {"id": 1, "batchnumber": "B1", "batchtype": "normal",
                         "ctime": "2026-07-06 09:00:00", "utime": "2026-07-06 09:00:00", "ver": 1},
            })])
            write_progress(root / "progress", "a", "orders", 100, "2026-07-06")
            write_progress(root / "progress", "b", "orders", 100, "2026-07-06")
            checkpoint = root / "checkpoint"
            (checkpoint / "commits").mkdir(parents=True)
            (checkpoint / "offsets").mkdir()
            (checkpoint / "commits" / "1").write_text("v1\n")
            (checkpoint / "offsets" / "1").write_text('v1\n{}\n{"cdc.incremental.binlog":{"0":1}}\n')
            env = {
                "SPARK_STREAMING_CHECKPOINT": str(checkpoint),
                "KAFKA_BOOTSTRAP_SERVERS": "unused",
                "KAFKA_TOPIC": "cdc.incremental.binlog",
                "BUSINESS_TIMEZONE": "Europe/London",
            }
            with patch.dict("os.environ", env), patch(
                "warehouse.kafka_offsets.live_partition_bounds",
                lambda *_: {0: {"earliest": 0, "end": 1}},
            ), patch("scripts.spark_sql_ods_merge_daily.run_pyspark_merge") as merge:
                with self.assertRaisesRegex(RuntimeError, "cannot prove zero change|missing binlog input|missing committed"):
                    run_daily_merge(metadata_root, root / "lake", "2026-07-06", root / "progress", 0)
                merge.assert_not_called()

    def _gate_env(self, root):
        checkpoint = root / "checkpoint"
        (checkpoint / "commits").mkdir(parents=True)
        (checkpoint / "offsets").mkdir()
        (checkpoint / "commits" / "1").write_text("v1\n")
        (checkpoint / "offsets" / "1").write_text('v1\n{}\n{"cdc.incremental.binlog":{"0":1}}\n')
        return {
            "SPARK_STREAMING_CHECKPOINT": str(checkpoint),
            "KAFKA_BOOTSTRAP_SERVERS": "unused",
            "KAFKA_TOPIC": "cdc.incremental.binlog",
            "BUSINESS_TIMEZONE": "Europe/London",
        }

    def test_lost_yesterday_file_is_not_zero_change(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            metadata_root = root / "metadata"
            metadata_root.mkdir()
            metadata = dict(METADATA)
            metadata.update({"source_database": "a", "source_table": "orders", "partition_column": "ctime"})
            (metadata_root / "a.orders.json").write_text(json.dumps(metadata), encoding="utf-8")
            (root / "lake").mkdir()
            (root / "lake/_business_timezone").write_text("Europe/London", encoding="utf-8")
            lost = root / "lake/ods_binlog/db=a/table=orders/dt=2026-07-06/part-00000.parquet"
            log = root / "lake/ods_binlog/_spark_metadata"
            log.mkdir(parents=True)
            (log / "1").write_text("v1\n" + json.dumps({"path": str(lost), "action": "add"}) + "\n", encoding="utf-8")
            write_progress(root / "progress", "a", "orders", 200, "2026-07-07")
            with patch.dict("os.environ", self._gate_env(root)), patch(
                "warehouse.kafka_offsets.live_partition_bounds", lambda *_: {0: {"earliest": 0, "end": 1}}
            ), patch("scripts.spark_sql_ods_merge_daily.run_pyspark_merge") as merge:
                with self.assertRaisesRegex(RuntimeError, "committed binlog file is missing"):
                    run_daily_merge(metadata_root, root / "lake", "2026-07-06", root / "progress", 0)
                merge.assert_not_called()

    def test_missing_table_progress_without_commit_log_is_blocked(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            metadata_root = root / "metadata"
            metadata_root.mkdir()
            metadata = dict(METADATA)
            metadata.update({"source_database": "a", "source_table": "orders", "partition_column": "ctime"})
            (metadata_root / "a.orders.json").write_text(json.dumps(metadata), encoding="utf-8")
            (root / "lake").mkdir()
            (root / "lake/_business_timezone").write_text("Europe/London", encoding="utf-8")
            with patch.dict("os.environ", self._gate_env(root)), patch(
                "warehouse.kafka_offsets.live_partition_bounds", lambda *_: {0: {"earliest": 0, "end": 1}}
            ), patch("scripts.spark_sql_ods_merge_daily.run_pyspark_merge") as merge:
                with self.assertRaisesRegex(RuntimeError, "cannot prove zero change"):
                    run_daily_merge(metadata_root, root / "lake", "2026-07-06", root / "progress", 0)
                merge.assert_not_called()

    def test_partition_created_during_wait_is_merged(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            metadata_root = root / "metadata"
            metadata_root.mkdir()
            metadata = dict(METADATA)
            metadata.update({"source_database": "a", "source_table": "orders", "partition_column": "ctime"})
            metadata_path = metadata_root / "a.orders.json"
            metadata_path.write_text(json.dumps(metadata), encoding="utf-8")
            (root / "lake").mkdir()
            (root / "lake/_business_timezone").write_text("Europe/London", encoding="utf-8")
            write_progress(root / "progress", "a", "orders", 100, "2026-07-06")

            def finish_wait(*args, **kwargs):
                binlog = root / "lake/ods_binlog/db=a/table=orders/dt=2026-07-06"
                write_binlog_parquet(binlog / "part-00000.parquet", [event_to_binlog_row({
                    "database": "a", "table": "orders", "type": "insert", "ts": 100, "xid": 1,
                    "data": {"id": 1, "batchnumber": "B1", "batchtype": "normal",
                             "ctime": "2026-07-06 09:00:00", "utime": "2026-07-06 09:00:00", "ver": 1},
                })])
                return True, "caught up"

            with patch.dict("os.environ", self._gate_env(root)), patch(
                "warehouse.kafka_offsets.live_partition_bounds", lambda *_: {0: {"earliest": 0, "end": 1}}
            ), patch("scripts.spark_sql_ods_merge_daily.can_merge", side_effect=finish_wait), patch(
                "scripts.spark_sql_ods_merge_daily.run_pyspark_merge", return_value="ods"
            ) as merge:
                messages = run_daily_merge(metadata_root, root / "lake", "2026-07-06", root / "progress", 0)
                self.assertIn("pyspark:ods", messages[0])
                merge.assert_called_once()


if __name__ == "__main__":
    unittest.main()
