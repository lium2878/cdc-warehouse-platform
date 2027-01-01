import json
import os
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from realtime.doris.adapter import DorisPlan, main, require_fe_address

ROOT = Path(__file__).resolve().parents[1]


VALID = ("trade.order_info", "lab", "kafka:9092")


class DorisAdapterInputTest(unittest.TestCase):
    def _assert_plan_rejected(self, *args, **kwargs):
        with patch("realtime.doris.adapter.load_table_metadata") as load_meta:
            with self.assertRaises(ValueError):
                DorisPlan(*args, **kwargs)
            load_meta.assert_not_called()

    def _assert_cli_rejected(self, argv, env, plan_invalid=False):
        merged = {
            "DORIS_TOPIC": "lab",
            "DORIS_BROKERS": "kafka:9092",
            "DORIS_DATABASE": "cdc_realtime",
            "DORIS_REPLICAS": "1",
            "DORIS_HOST": "127.0.0.1",
            "DORIS_PORT": "19030",
        }
        merged.update(env)
        with patch.dict(os.environ, merged, clear=False):
            with patch("sys.argv", argv):
                with patch("realtime.doris.adapter.load_table_metadata") as load_meta:
                    with patch("pymysql.connect") as connect:
                        with patch("builtins.print") as printed:
                            with self.assertRaises(ValueError):
                                main()
                            connect.assert_not_called()
                            printed.assert_not_called()
                            if plan_invalid:
                                load_meta.assert_not_called()

    def test_valid_plan_still_builds_quoted_ddl(self):
        plan = DorisPlan(*VALID)
        self.assertTrue(plan.statements)
        self.assertIn("CREATE TABLE `trade__order_info__state`", plan.statements[0])
        self.assertIn("`pay_amount` DECIMAL(18,2)", plan.statements[0])
        self.assertNotIn("`pay_amount` DOUBLE", plan.statements[0])
        self.assertEqual(require_fe_address("127.0.0.1", "19030"), ("127.0.0.1", 19030))

    def test_keyword_source_table_is_accepted_and_quoted(self):
        metadata = json.loads((ROOT / "metadata/tables/trade.order_info.json").read_text())
        metadata["source_table"] = "order"
        with patch("realtime.doris.adapter.load_table_metadata", return_value=metadata):
            plan = DorisPlan("trade.order", "lab", database="select")
        self.assertEqual(plan.view, "trade__order")
        self.assertIn("CREATE TABLE `trade__order__state`", plan.statements[0])
        self.assertIn("`pay_amount` DECIMAL(18,2)", plan.statements[0])
        self.assertIn("CREATE VIEW `trade__order`", plan.statements[1])
        self.assertIn("CREATE ROUTINE LOAD `load_trade__order`", plan.statements[2])
        self.assertIn("src_table = 'order'", plan.statements[2])
        cursor = MagicMock()
        cursor.fetchall.side_effect = [[], []]
        plan.apply(cursor)
        executed = [call[0][0] for call in cursor.execute.call_args_list]
        self.assertIn("CREATE DATABASE IF NOT EXISTS `select`", executed)
        self.assertIn("USE `select`", executed)

    def test_internal_field_conflict_is_rejected(self):
        metadata = json.loads((ROOT / "metadata/tables/trade.order_info.json").read_text())
        metadata["columns"].append({"name": "event_type", "type": "string"})
        with patch("realtime.doris.adapter.load_table_metadata", return_value=metadata):
            with self.assertRaisesRegex(ValueError, "reserved field"):
                DorisPlan("trade.order_info", "lab")

    def test_rejects_invalid_table_names_before_ddl(self):
        overlong = "t" * 65
        derived_overlong = "trade." + ("o" * 51)
        cases = [
            "",
            "trade",
            ".order_info",
            "trade.",
            "trade.order_info.extra",
            "catalog.trade.order_info",
            "trade;drop.order_info",
            "trade.order_info;drop table t",
            "trade.order_info--",
            "trade.`order_info`",
            "`trade`.order_info",
            "trade.order-info",
            "trade.order info",
            " trade.order_info",
            "trade.order_info ",
            "trade.order_info\n",
            "trade.order_info'",
            'trade.order_info"',
            "trade.order_info/*x*/",
            "1trade.order_info",
            "trade.1order",
            "trade.order_info. ",
            "information_schema.order_info",
            "mysql.order_info",
            "trade__db.order_info",
            "trade.order__info",
            overlong + ".order_info",
            "trade." + overlong,
            derived_overlong,
            None,
            12,
        ]
        for source in cases:
            with self.subTest(source=source):
                self._assert_plan_rejected(source, "lab")

        for database in ["", "cdc-realtime", "cdc.realtime", "cdc realtime",
                         "`cdc_realtime`", "information_schema", "mysql",
                         "cdc_realtime;drop", "a" * 65, None]:
            with self.subTest(database=database):
                self._assert_plan_rejected("trade.order_info", "lab", database=database)

    def test_rejects_invalid_brokers_before_ddl(self):
        cases = [
            "",
            "   ",
            "kafka",
            "kafka:",
            ":9092",
            "kafka:port",
            "kafka:90a2",
            "kafka:0",
            "kafka:65536",
            "kafka:99999",
            "kafka:-1",
            "kafka://kafka:9092",
            "http://kafka:9092",
            "kafka:9092/path",
            " kafka:9092",
            "kafka:9092 ",
            "kafka: 9092",
            "kafka :9092",
            "kafka:9092, kafka:9093",
            "kafka:9092,",
            ",kafka:9092",
            "kafka:9092;kafka:9093",
            None,
            9092,
        ]
        for brokers in cases:
            with self.subTest(brokers=brokers):
                self._assert_plan_rejected("trade.order_info", "lab", brokers)

    def test_rejects_invalid_fe_addresses_before_connect(self):
        host_cases = [
            "",
            "   ",
            "127.0.0.1:19030",
            "http://127.0.0.1",
            "doris://fe",
            " 127.0.0.1",
            "127.0.0.1 ",
            "127.0.0.1/fe",
            "fe host",
            None,
        ]
        port_cases = ["", " 19030", "19030 ", "port", "19.30", "0", "65536", "-1", "19030a"]
        for host in host_cases:
            with self.subTest(host=host):
                with self.assertRaises(ValueError):
                    require_fe_address(host, "19030")
                self._assert_cli_rejected(
                    ["adapter", "trade.order_info", "apply"],
                    {"DORIS_HOST": host if isinstance(host, str) else ""})
        for port in port_cases:
            with self.subTest(port=port):
                with self.assertRaises(ValueError):
                    require_fe_address("127.0.0.1", port)
                self._assert_cli_rejected(
                    ["adapter", "trade.order_info", "status"], {"DORIS_PORT": port})

    def test_rejects_invalid_replica_counts_before_ddl(self):
        cases = [0, -1, -3, 32768, 1.0, 1.5, "1", "2", True, False, None, [1]]
        for replicas in cases:
            with self.subTest(replicas=replicas):
                self._assert_plan_rejected("trade.order_info", "lab", replicas=replicas)

    def test_invalid_cli_inputs_do_not_connect_or_emit_ddl(self):
        cases = [
            (["adapter", "trade.order_info;drop", "apply"], {}),
            (["adapter", "trade.order_info", "apply"], {"DORIS_BROKERS": "kafka"}),
            (["adapter", "trade.order_info", "apply"], {"DORIS_BROKERS": ""}),
            (["adapter", "trade.order_info", "status"], {"DORIS_REPLICAS": "0"}),
            (["adapter", "trade.order_info", "status"], {"DORIS_REPLICAS": "-1"}),
            (["adapter", "trade.order_info", "apply"], {"DORIS_REPLICAS": "1.5"}),
            (["adapter", "trade.order_info", "apply"], {"DORIS_DATABASE": "information_schema"}),
        ]
        for argv, env in cases:
            with self.subTest(argv=argv, env=env):
                self._assert_cli_rejected(argv, env, plan_invalid=True)


if __name__ == "__main__":
    unittest.main()
