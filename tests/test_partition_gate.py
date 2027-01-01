from __future__ import annotations

import os
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

from warehouse.business_time import day_close_epoch, event_day
from warehouse.jobs.delay_gate import can_merge, decide_day
from warehouse.kafka_offsets import RetentionGapError, latest_committed_offsets


def epoch(text, zone="Europe/London"):
    try:
        from zoneinfo import ZoneInfo
    except ImportError:
        from backports.zoneinfo import ZoneInfo
    return int(datetime.fromisoformat(text).replace(tzinfo=ZoneInfo(zone)).timestamp())


class LakeTimezoneTest(unittest.TestCase):
    def test_existing_partitions_without_marker_are_refused(self):
        from warehouse.business_time import bind_lake_timezone
        with tempfile.TemporaryDirectory() as tmp:
            lake = Path(tmp) / "lake"
            (lake / "ods_binlog").mkdir(parents=True)
            with patch.dict(os.environ, {"BUSINESS_TIMEZONE": "Europe/London"}):
                self.assertEqual(bind_lake_timezone(lake), "Europe/London")
            other = Path(tmp) / "other"
            part = other / "ods_binlog" / "db=trade" / "table=orders" / "dt=2026-07-01"
            part.mkdir(parents=True)
            (part / "part-00000.parquet").write_bytes(b"parquet")
            with patch.dict(os.environ, {"BUSINESS_TIMEZONE": "Europe/London"}):
                with self.assertRaisesRegex(RuntimeError, "timezone mismatch or missing marker"):
                    bind_lake_timezone(other)

    def test_marker_mismatch_is_refused(self):
        from warehouse.business_time import bind_lake_timezone
        with tempfile.TemporaryDirectory() as tmp:
            lake = Path(tmp) / "lake"
            lake.mkdir()
            (lake / "_business_timezone").write_text("Asia/Shanghai", encoding="utf-8")
            with patch.dict(os.environ, {"BUSINESS_TIMEZONE": "Europe/London"}):
                with self.assertRaisesRegex(RuntimeError, "Lake marker is Asia/Shanghai"):
                    bind_lake_timezone(lake)


class KafkaGateGuardTest(unittest.TestCase):
    def test_script_exits_before_kafka_when_not_enabled(self):
        env = os.environ.copy()
        env.pop("RUN_KAFKA_GATE", None)
        completed = __import__("subprocess").run(
            [__import__("sys").executable, str(Path(__file__).resolve().parents[1] / "scripts/smoke_kafka_partition_gate.py")],
            env=env, capture_output=True, text=True,
        )
        self.assertNotEqual(completed.returncode, 0)
        self.assertIn("RUN_KAFKA_GATE=1", completed.stderr + completed.stdout)


class BusinessTimeTest(unittest.TestCase):
    def test_london_midnight_boundary(self):
        with patch.dict(os.environ, {"BUSINESS_TIMEZONE": "Europe/London"}):
            self.assertEqual(event_day(epoch("2026-07-01T23:30:00")), "2026-07-01")
            self.assertEqual(event_day(epoch("2026-07-02T00:30:00")), "2026-07-02")
            shanghai_next_day = epoch("2026-07-01T23:30:00")
            self.assertEqual(event_day(shanghai_next_day), "2026-07-01")

    def test_uk_spring_forward_has_no_missing_hour_and_keeps_the_day(self):
        with patch.dict(os.environ, {"BUSINESS_TIMEZONE": "Europe/London"}):
            before = int(datetime.fromisoformat("2026-03-29T00:59:59+00:00").timestamp())
            after = int(datetime.fromisoformat("2026-03-29T01:00:00+00:00").timestamp())
            self.assertEqual(event_day(before), "2026-03-29")
            self.assertEqual(event_day(after), "2026-03-29")
            self.assertEqual(day_close_epoch("2026-03-28"), epoch("2026-03-29T00:00:00"))
            self.assertEqual(day_close_epoch("2026-03-29"), epoch("2026-03-30T00:00:00"))

    def test_uk_fall_back_ambiguous_hour_stays_on_the_same_day(self):
        with patch.dict(os.environ, {"BUSINESS_TIMEZONE": "Europe/London"}):
            first = int(datetime.fromisoformat("2026-10-25T01:30:00+01:00").timestamp())
            second = int(datetime.fromisoformat("2026-10-25T01:30:00+00:00").timestamp())
            self.assertNotEqual(first, second)
            self.assertEqual(event_day(first), "2026-10-25")
            self.assertEqual(event_day(second), "2026-10-25")
            self.assertEqual(day_close_epoch("2026-10-25"), epoch("2026-10-26T00:00:00"))


class PartitionGateTest(unittest.TestCase):
    def test_quiet_partition_does_not_block_a_closed_day(self):
        rows = [
            {"partition": 0, "committed": 4, "earliest": 0, "end": 4},
            {"partition": 1, "committed": 0, "earliest": 0, "end": 0},
        ]
        allowed, reason = decide_day("2026-07-01", rows, day_close_epoch("2026-07-01") + 10, 10)
        self.assertTrue(allowed, reason)

    def test_partition_behind_its_end_offset_blocks_the_day(self):
        rows = [
            {"partition": 0, "committed": 5, "earliest": 0, "end": 5},
            {"partition": 1, "committed": 1, "earliest": 0, "end": 3},
        ]
        allowed, reason = decide_day("2026-07-01", rows, day_close_epoch("2026-07-01") + 10, 0)
        self.assertFalse(allowed)
        self.assertIn("partition 1 committed 1 < target 3", reason)

    def test_open_business_day_stays_blocked_even_when_caught_up(self):
        rows = [{"partition": 0, "committed": 2, "earliest": 0, "end": 2}]
        allowed, reason = decide_day("2026-07-01", rows, day_close_epoch("2026-07-01") - 1, 0)
        self.assertFalse(allowed)
        self.assertIn("not closed", reason)

    def test_later_writes_do_not_move_the_frozen_target(self):
        with tempfile.TemporaryDirectory() as tmp:
            checkpoint = Path(tmp) / "checkpoint"
            (checkpoint / "commits").mkdir(parents=True)
            (checkpoint / "offsets").mkdir()
            (checkpoint / "commits" / "1").write_text("v1\n")
            (checkpoint / "offsets" / "1").write_text('v1\n{}\n{"cdc":{"0":2}}\n')
            bounds = lambda *_: {0: {"earliest": 0, "end": 4}}
            allowed, reason = can_merge(
                tmp, "db", "tbl", 0, day_close_epoch("2026-07-01") + 1,
                after_day="2026-07-01", checkpoint=str(checkpoint),
                bootstrap_servers="unused", topic="cdc", bounds_reader=bounds, targets={0: 2},
            )
            self.assertTrue(allowed, reason)

    def test_checkpoint_partition_missing_from_broker_fails_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            checkpoint = Path(tmp) / "checkpoint"
            (checkpoint / "commits").mkdir(parents=True)
            (checkpoint / "offsets").mkdir()
            (checkpoint / "commits" / "1").write_text("v1\n")
            (checkpoint / "offsets" / "1").write_text('v1\n{}\n{"cdc":{"0":1,"1":0}}\n')
            bounds = lambda *_: {0: {"earliest": 0, "end": 1}}
            with self.assertRaisesRegex(RuntimeError, "partition set mismatch"):
                can_merge(
                    tmp, "db", "tbl", 0, day_close_epoch("2026-07-01") + 1,
                    after_day="2026-07-01", checkpoint=str(checkpoint),
                    bootstrap_servers="unused", topic="cdc", bounds_reader=bounds, targets={0: 1},
                )

    def test_retention_gap_fails_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            checkpoint = Path(tmp) / "checkpoint"
            (checkpoint / "commits").mkdir(parents=True)
            (checkpoint / "offsets").mkdir()
            (checkpoint / "commits" / "3").write_text("v1\n")
            (checkpoint / "offsets" / "3").write_text('v1\n{}\n{"cdc":{"0":4}}\n')
            self.assertEqual(latest_committed_offsets(str(checkpoint), "cdc"), {0: 4})
            bounds = lambda *_: {0: {"earliest": 6, "end": 9}}
            with self.assertRaisesRegex(RetentionGapError, "Re-bootstrap"):
                can_merge(
                    tmp, "db", "tbl", 0, day_close_epoch("2026-07-01") + 1,
                    after_day="2026-07-01", checkpoint=str(checkpoint),
                    bootstrap_servers="unused", topic="cdc", bounds_reader=bounds,
                )


if __name__ == "__main__":
    unittest.main()
