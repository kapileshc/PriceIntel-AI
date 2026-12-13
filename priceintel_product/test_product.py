"""Regression checks for forecast timing and Athena-grounded answers."""

from datetime import date
from io import BytesIO
import json
import tarfile
from unittest import TestCase
from unittest.mock import Mock

from .analyst import answer, bedrock_evidence, bedrock_intent, local_intent, query
from .cloud import code_package, training_request
from .data import PublishedAthena
from .forecast import examples, experiment, next_month, read_panel


def series():
    month = date(2023, 1, 1)
    rows = []
    for i in range(36):
        rows.append({"sku": "PI-1001", "region": "IN", "category": "Hydraulics",
                     "month": month.isoformat(), "units": 100 + (i % 12) * 3 + i // 12})
        month = next_month(month)
    return rows


def converse_reply(data):
    return {"stopReason": "end_turn", "output": {"message": {"content": [{"text": json.dumps(data)}]}}}


class ForecastTests(TestCase):
    def test_target_and_future_units_cannot_enter_target_features(self):
        group = {"regions": ["IN"], "categories": ["Hydraulics"]}
        rows = series()
        original = examples(read_panel(rows), group)
        rows[12]["units"] += 9999
        rows[13]["units"] += 9999
        changed = examples(read_panel(rows), group)
        self.assertEqual(original[0][4:], changed[0][4:])
        self.assertNotEqual(original[0][3], changed[0][3])

    def test_holdout_cannot_choose_champion_or_regularization(self):
        rows = series()
        report, _, predictions = experiment(rows, "test")
        for row in rows[30:]:
            row["units"] += 3000
        changed, _, _ = experiment(rows, "test")
        self.assertEqual(report["alpha"], changed["alpha"])
        self.assertEqual(report["champion"], changed["champion"])
        self.assertEqual(report["validation"], changed["validation"])
        self.assertNotEqual(report["test"], changed["test"])
        self.assertEqual(predictions[0]["as_of"], "2025-12-31")
        self.assertEqual(predictions[0]["target_month"], "2026-01-01")

    def test_calendar_gaps_fail(self):
        rows = series()
        del rows[5]
        with self.assertRaisesRegex(ValueError, "Invalid monthly demand"):
            read_panel(rows)

    def test_training_package_contains_the_local_entry_point(self):
        archive = code_package()
        self.assertEqual(archive, code_package())
        with tarfile.open(fileobj=BytesIO(archive), mode="r:gz") as tar:
            self.assertEqual(tar.getnames(), ["forecast.py"])
        request = training_request("test", "role", "image", "ml.m5.large", "batch",
                                   "s3://b/source.tar.gz", "s3://b/monthly.csv", "s3://b/runs")
        self.assertEqual(request["HyperParameters"]["sagemaker_program"], "forecast.py")
        self.assertEqual(request["InputDataConfig"][0]["ChannelName"], "monthly")


class AnalystTests(TestCase):
    def test_scope_and_answer_use_the_returned_figures(self):
        categories = ("Hydraulics",)
        request = local_intent("Show India's Hydraulics dashboard for 2025", categories)
        self.assertEqual((request.report, request.year, request.region), ("overview", 2025, "IN"))
        self.assertIn("sale_year = 2025", query(request, "athena"))
        rows = [{"transactions": 6887, "units": 22604, "revenue_cents": 3151507976,
                 "gross_profit_cents": 852986733, "discount_cents": 226400601, "below_cost_orders": 10}]
        result = answer(request, rows, {"query_id": "q123"})
        self.assertIn("$31,515,079.76", result["answer"])
        self.assertIn("10 sales were below cost", result["answer"])
        self.assertEqual(result["evidence"], {"query_id": "q123", "rows": rows})

    def test_model_cannot_execute_sql_or_invent_evidence_rows(self):
        runtime = Mock()
        runtime.converse.return_value = converse_reply({"report": "overview", "sql": "SELECT 1"})
        with self.assertRaisesRegex(ValueError, "Unsupported pricing request"):
            bedrock_intent(runtime, "model", "question", ("Hydraulics",))
        runtime.converse.return_value = converse_reply({"report": "overview", "year": 2024, "region": "IN"})
        with self.assertRaisesRegex(ValueError, "requested year filter"):
            bedrock_intent(runtime, "model", "Show India sales in 2025.", ("Hydraulics",))
        runtime.converse.return_value = converse_reply({"row_ids": [2]})
        with self.assertRaisesRegex(ValueError, "unavailable evidence"):
            bedrock_evidence(runtime, "model", "question", [{"units": 5}])
        runtime.converse.return_value = converse_reply({"row_ids": [0]})
        self.assertEqual(bedrock_evidence(runtime, "model", "question", [{"units": 5}]), [0])
        self.assertIn('"units": 5', runtime.converse.call_args.kwargs["messages"][0]["content"][0]["text"])

    def test_unpublished_batch_is_rejected_and_athena_pages_keep_data_rows(self):
        pipeline = Mock()
        pipeline.published.return_value = None
        with self.assertRaisesRegex(ValueError, "no passing publication"):
            PublishedAthena(pipeline, "a" * 64)

        pipeline.published.return_value = {"database": "priceintel_test", "validation": {}}
        pipeline.execute_query.return_value = "q123"
        pipeline.athena.get_paginator.return_value.paginate.return_value = [
            {"ResultSet": {"ResultSetMetadata": {"ColumnInfo": [{"Name": "units"}]},
                           "Rows": [{"Data": [{"VarCharValue": "units"}]}, {"Data": [{"VarCharValue": "7"}]}]}},
            {"ResultSet": {"ResultSetMetadata": {"ColumnInfo": [{"Name": "units"}]},
                           "Rows": [{"Data": [{"VarCharValue": "8"}]}]}},
        ]
        rows, evidence = PublishedAthena(pipeline, "a" * 64).fetch("SELECT units FROM monthly_pricing")
        self.assertEqual(rows, [{"units": 7}, {"units": 8}])
        self.assertEqual(evidence["query_id"], "q123")
