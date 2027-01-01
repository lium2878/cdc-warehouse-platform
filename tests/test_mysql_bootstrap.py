from __future__ import annotations

import json
import tempfile
import unittest
from unittest.mock import MagicMock, patch
from pathlib import Path

from ingestion.bootstrap.mysql_bootstrap import (
    build_bootstrap_events,
    build_select_sql,
    consistent_snapshot,
    mysql_query_tsv,
    rows_from_tsv,
    write_events,
)
from scripts.bootstrap_mysql_table import append_ods_binlog, replace_ods_binlog, replace_ods_snapshot
from warehouse.storage.binlog_parquet import read_local_parquet, row_to_event


METADATA = {
    "source_database": "basiccomment",
    "source_table": "avatar_commentbatchsource",
    "primary_keys": ["id"],
    "partition_column": "ctime",
    "version_column": "ver",
    "columns": [
        {"name": "id", "type": "bigint"},
        {"name": "batchnumber", "type": "string"},
        {"name": "batchtype", "type": "string"},
        {"name": "ctime", "type": "string"},
        {"name": "utime", "type": "string"},
        {"name": "ver", "type": "int"},
        {"name": "source_channel", "type": "string"},
    ],
}


class MysqlBootstrapTest(unittest.TestCase):
    def test_order_snapshot_preserves_cents(self):
        import pyarrow.parquet as pq
        path = Path("metadata/tables/trade.order_info.json")
        metadata = json.loads(path.read_text())
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for amount in ("0.10", "9007199254740992.01", "9999999999999999.99"):
                rows = rows_from_tsv(f"1\t2\tUK1\t{amount}\tpaid\t2026-07-01\t2026-07-01\t1", metadata)
                events = write_events(build_bootstrap_events(rows, metadata), root / "full.jsonl")
                output, = replace_ods_snapshot(path, root, events)
                table = pq.ParquetFile(output).read()
                self.assertEqual(str(table.schema.field("pay_amount").type), "decimal128(18, 2)")
                self.assertEqual(str(table.to_pylist()[0]["pay_amount"]), amount)

    def test_consistent_snapshot_unlocks_before_scan(self):
        reader, guard = MagicMock(), MagicMock()
        scan = reader.cursor.return_value.__enter__.return_value
        lock = guard.cursor.return_value.__enter__.return_value
        statements = []
        scan.execute.side_effect = lock.execute.side_effect = lambda sql, *args: statements.append(sql)
        lock.fetchone.return_value = ("mysql-bin.000001", 100)
        scan.fetchone.return_value = ("InnoDB",)
        scan.__iter__.return_value = [(1, "a\tb", "test", "2026-07-06", None, 1, None)]
        with patch("ingestion.bootstrap.mysql_bootstrap._connect", side_effect=[reader, guard]):
            rows, position = consistent_snapshot(METADATA, "primary", 3306, "user", "password")
        self.assertEqual(position, "mysql-bin.000001:100")
        self.assertEqual(rows[0]["batchnumber"], "a\tb")
        self.assertEqual(statements[-3:], ["SHOW MASTER STATUS", "UNLOCK TABLES", build_select_sql(METADATA)])
        self.assertLess(statements.index("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY"),
                        statements.index("SHOW MASTER STATUS"))
        scan.fetchone.return_value = ("MyISAM",)
        with patch("ingestion.bootstrap.mysql_bootstrap._connect", side_effect=[reader, guard]):
            with self.assertRaisesRegex(ValueError, "InnoDB"):
                consistent_snapshot(METADATA, "primary", 3306, "user", "password")
        self.assertEqual(statements[-1], "UNLOCK TABLES")

    def test_snapshot_swap_and_rollback(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            meta = root / "meta.json"
            meta.write_text(json.dumps(METADATA))
            row = dict.fromkeys(c["name"] for c in METADATA["columns"])
            row.update(id=1, ver=1, ctime="2026-07-01")
            events = write_events(build_bootstrap_events([row], METADATA), root / "full.jsonl")
            old, = replace_ods_snapshot(meta, root, events, initialize=True)
            with self.assertRaises(FileExistsError):
                replace_ods_snapshot(meta, root, events, initialize=True)
            marker = old.parent / "_deleted"
            marker.mkdir()
            (old.parent / "part-spark.parquet").touch()
            row.update(ctime="2026-07-02")
            write_events(build_bootstrap_events([row], METADATA), events)
            rename = Path.rename

            def fail_publish(src, dst):
                if src.name.startswith("_stage_"):
                    raise OSError("publish failure")
                return rename(src, dst)

            with patch.object(Path, "rename", fail_publish), self.assertRaisesRegex(OSError, "publish failure"):
                replace_ods_snapshot(meta, root, events)
            self.assertTrue(old.exists())
            self.assertTrue(marker.exists())
            new, = replace_ods_snapshot(meta, root, events)
            self.assertFalse(old.parent.exists())
            self.assertTrue(new.exists())
            replace_ods_snapshot(meta, root, events, position="mysql-bin.000001:100")
            self.assertEqual((new.parent.parent / "_snapshot_position").read_text(), "mysql-bin.000001:100")
            with self.assertRaisesRegex(ValueError, "without --with-position"):
                replace_ods_snapshot(meta, root, events)
            events.write_text("")
            with self.assertRaises(ValueError):
                replace_ods_snapshot(meta, root, events, position="mysql-bin.000001:200")
            self.assertTrue(new.exists())

    def test_build_select_sql(self) -> None:
        sql = build_select_sql(METADATA)
        self.assertIn("from `basiccomment`.`avatar_commentbatchsource`", sql)
        self.assertIn("order by `id`", sql)

    def test_rows_from_tsv_coerces_types(self) -> None:
        rows = rows_from_tsv("9001\tB1\tdocker\t2026-07-06 12:00:00\t2026-07-07 15:18:37\t1\tdocker\n", METADATA)
        self.assertEqual(rows[0]["id"], 9001)
        self.assertEqual(rows[0]["ver"], 1)
        self.assertEqual(rows[0]["source_channel"], "docker")

    def test_invalid_bootstrap_mode_is_rejected(self) -> None:
        with self.assertRaises(ValueError):
            mysql_query_tsv("select 1", mode="invalid")

    def test_bootstrap_events_append_to_ods_binlog(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            metadata_path = root / "metadata.json"
            metadata_path.write_text(json.dumps(METADATA), encoding="utf-8")
            first_event = build_bootstrap_events(
                [
                    {
                        "id": 1,
                        "batchnumber": "B1",
                        "batchtype": "seed",
                        "ctime": "2026-07-06 09:00:00",
                        "utime": "2026-07-06 09:00:00",
                        "ver": 1,
                        "source_channel": "seed",
                    }
                ],
                METADATA,
                100,
            )
            second_event = build_bootstrap_events(
                [
                    {
                        "id": 2,
                        "batchnumber": "B2",
                        "batchtype": "seed",
                        "ctime": "2026-07-06 10:00:00",
                        "utime": "2026-07-06 10:00:00",
                        "ver": 1,
                        "source_channel": "seed",
                    }
                ],
                METADATA,
                101,
            )
            first_file = write_events(first_event, root / "first.jsonl")
            second_file = write_events(second_event, root / "second.jsonl")
            snapshot = root / "lake/ods/db=basiccomment/table=avatar_commentbatchsource/dt=2026-07-06/part-00000.parquet"
            snapshot.parent.mkdir(parents=True)
            snapshot.write_bytes(b"existing snapshot")
            append_ods_binlog(metadata_path=metadata_path, lake_root=root / "lake", event_file=first_file, progress_root=root / 'progress')
            written = append_ods_binlog(metadata_path=metadata_path, lake_root=root / "lake", event_file=second_file, progress_root=None)

            self.assertEqual(snapshot.read_bytes(), b"existing snapshot")
            self.assertEqual(written[0].parent.name, "dt=1970-01-01")
            records = [row_to_event(row) for row in read_local_parquet(written[0])]
            self.assertEqual(len(records), 2)
            self.assertEqual(records[0]["type"], "bootstrap-insert")
            self.assertFalse((root / "progress").exists())
            stream = written[0].parent / "part-spark.parquet"
            stream.touch()
            history = stream.parent.parent / "dt=1969-12-31"
            history.mkdir()
            replace_ods_binlog(metadata_path, root / "lake", second_file)
            self.assertTrue(stream.exists())
            self.assertTrue(history.exists())
            self.assertEqual(len(read_local_parquet(written[0])), 1)


if __name__ == "__main__":
    unittest.main()
