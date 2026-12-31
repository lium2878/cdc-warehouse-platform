import json
from pathlib import Path
import unittest

from warehouse.model import validate_model
from warehouse.sdk import TablePlan


class ModelValidationTest(unittest.TestCase):
    def setUp(self):
        self.config = json.loads(Path("metadata/models/uk_orders.json").read_text())
        plan = TablePlan.load("metadata/tables/trade.order_info.json")
        self.columns = [name for name, _ in plan.columns] + ["dt"]

    def test_cohort_dependencies(self):
        config = json.loads(Path("metadata/models/uk_order_cohorts.json").read_text())
        plan = TablePlan.load("metadata/tables/trade.order_info.json")
        graph = plan.describe_model(config)
        self.assertEqual(graph["dependencies"]["dwd"], ["ods.trade.order_info", "dim_users"])
        self.assertEqual(graph["dependencies"]["dim_users"], ["ods.user.user_info"])
        fields = graph["fields"]
        self.assertEqual(fields["dwd"]["signup_month"]["join_on"],
                         ["ods.trade.order_info.user_id", "dim_users.id"])
        self.assertEqual(fields["dim_users"]["signup_month"]["source"], "ods.user.user_info.register_time")
        self.assertEqual(fields["ads"]["paid_gbp"]["source"], "dws.user_paid_gbp")
        self.assertEqual(fields["dws"]["user_paid_gbp"]["where"], {"dwd.order_status": "PAID"})

    def test_invalid_dimensions(self):
        config = json.loads(Path("metadata/models/uk_order_cohorts.json").read_text())
        plan = TablePlan.load("metadata/tables/trade.order_info.json")
        with self.assertRaisesRegex(ValueError, "missing dimension"):
            validate_model(config, self.columns)
        for selection in [{"ID": "register_time"}, {"signup_month": "unknown"}]:
            config["dimensions"]["users"]["select"] = selection
            with self.assertRaises(ValueError):
                plan.describe_model(config)

    def test_valid(self):
        validate_model(self.config, self.columns)

    def test_ads_cannot_bypass_dws(self):
        self.config["ads"]["metrics"]["paid_gbp"]["column"] = "pay_amount"
        with self.assertRaisesRegex(ValueError, "pay_amount"):
            validate_model(self.config, self.columns)

    def test_invalid_rules(self):
        for layer, field, value in [
            ("dwd", "transform", {"order_status": "unknown"}),
            ("dwd", "non_negative", ["pay_amout"]),
            ("dws", "group_by", ["dt", "dt"]),
            ("dws", "filter", {"order_status": "PAID"}),
            ("ads", "metrics", {"DT": {"op": "sum", "column": "user_paid_gbp"}}),
            ("ads", "metrics", {"total": {"op": "sql", "column": "user_paid_gbp"}}),
        ]:
            with self.subTest(field=field), self.assertRaises(ValueError):
                config = dict(self.config)
                config[layer] = dict(config[layer], **{field: value})
                validate_model(config, self.columns)
