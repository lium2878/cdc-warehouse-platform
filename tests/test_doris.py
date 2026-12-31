import unittest
from unittest.mock import MagicMock

from realtime.doris.adapter import DorisPlan


class DorisPlanTest(unittest.TestCase):
    def test_user_projection_excludes_sensitive_columns(self):
        plan = DorisPlan("user.user_info", "lab")
        for name in ("mobile", "email"):
            self.assertNotIn(name, plan.names)
            self.assertNotIn(name, " ".join(plan.statements))

    def test_rejects_untrusted_identifiers(self):
        for source, topic, brokers in [
            ("../tables", "ok", "broker:9092"),
            ("trade.order_info", 'topic";', "broker:9092"),
            ("trade.order_info", "ok", "broker:0"),
        ]:
            with self.assertRaises(ValueError):
                DorisPlan(source, topic, brokers)

    def test_repeat_and_drift(self):
        plan = DorisPlan("trade.order_info", "orders")
        cursor = MagicMock()
        cursor.fetchall.side_effect = [
            [{"name": plan.state}, {"name": plan.view}],
            [{"Name": plan.job, "TableName": plan.state}],
        ]
        cursor.fetchone.return_value = {"ddl": plan.statements[0]}
        plan.apply(cursor)
        self.assertFalse(any(call[0][0].startswith("CREATE ROUTINE") for call in cursor.execute.call_args_list))
        cursor.fetchall.side_effect = [[{"name": plan.state}]]
        with self.assertRaisesRegex(ValueError, "different plan"):
            DorisPlan("trade.order_info", "another_topic").apply(cursor)
