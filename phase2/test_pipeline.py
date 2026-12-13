"""Regression tests for publication gating and retries without AWS credentials."""

from unittest import TestCase
from unittest.mock import Mock, patch

from .aws import Pipeline, athena_ddl
from .contract import CURATED


BATCH = {"batch_id": "a" * 64, "expected": {"calendar": ["2023-01-01", "2025-12-01"]}}


class PublicationTests(TestCase):
    def setUp(self):
        self.pipeline = Pipeline.__new__(Pipeline)
        self.pipeline.uri = "s3://priceintel-test"
        self.pipeline.account = "123456789012"
        self.pipeline.region = "ap-south-1"
        self.pipeline.workgroup = "pricing"
        self.pipeline.read = Mock(side_effect=lambda key: self.objects.get(key))
        self.pipeline.put_once = Mock(side_effect=self.put_once)
        self.pipeline.job_definition = Mock(return_value=("job", None, None, None, {}))
        self.pipeline.existing_job = Mock()
        self.pipeline.stage = Mock(return_value="s3://priceintel-test/raw/manifest.json")
        self.pipeline.wait_for_glue = Mock()
        self.pipeline.query = Mock()
        self.pipeline.glue = Mock()
        self.pipeline.glue.start_job_run.return_value = {"JobRunId": "jr_test"}
        self.pipeline.athena = Mock()
        self.pipeline.athena.get_work_group.return_value = {"WorkGroup": {
            "State": "ENABLED", "Configuration": {
                "EngineVersion": {"EffectiveEngineVersion": "Athena engine version 3"},
            },
        }}
        self.objects = {}

    def put_once(self, key, data):
        if key in self.objects:
            return False
        self.objects[key] = data
        return True

    @patch("phase2.aws.source_checks")
    @patch("phase2.aws.audit")
    @patch("phase2.aws.reconcile", side_effect=ValueError("Validation failed: revenue_cents"))
    def test_validation_failure_prevents_publication(self, reconcile, audit, source):
        with self.assertRaisesRegex(ValueError, "revenue_cents"):
            self.pipeline.run(BATCH, None)
        self.pipeline.put_once.assert_not_called()
        self.assertEqual(self.objects, {})

    @patch("phase2.aws.source_checks")
    @patch("phase2.aws.audit", return_value={"sales_count": 1000000})
    @patch("phase2.aws.reconcile", return_value={"fact": {"transactions": 1000000}})
    def test_retry_returns_the_same_publication(self, reconcile, audit, source):
        first = self.pipeline.run(BATCH, None)
        second = self.pipeline.run(BATCH, None)
        self.assertEqual(first, second)
        self.assertEqual(len(self.objects), 1)
        self.pipeline.glue.start_job_run.assert_called_once()
        self.pipeline.put_once.assert_called_once()

    @patch("phase2.aws.source_checks")
    @patch("phase2.aws.audit", return_value={})
    @patch("phase2.aws.reconcile", return_value={})
    def test_concurrent_attempt_uses_published_winner(self, reconcile, audit, source):
        first = self.pipeline.run(BATCH, None)
        self.pipeline.read.side_effect = [None, next(iter(self.objects.values()))]
        second = self.pipeline.run(BATCH, None)
        self.assertEqual(first, second)
        self.assertEqual(len(self.objects), 1)
        calls = self.pipeline.glue.start_job_run.call_args_list
        self.assertNotEqual(calls[0].kwargs["Arguments"]["--output_uri"],
                            calls[1].kwargs["Arguments"]["--output_uri"])

    @patch("phase2.aws.source_checks")
    @patch("phase2.aws.audit")
    @patch("phase2.aws.reconcile", return_value={})
    def test_retry_after_validation_failure_writes_a_fresh_attempt(self, reconcile, audit, source):
        audit.side_effect = [ValueError("Validation failed: stock balance"), {}]
        with self.assertRaisesRegex(ValueError, "stock balance"):
            self.pipeline.run(BATCH, None)
        report = self.pipeline.run(BATCH, None)
        self.assertEqual(report["status"], "PASS")
        calls = self.pipeline.glue.start_job_run.call_args_list
        self.assertNotEqual(calls[0].kwargs["Arguments"]["--output_uri"],
                            calls[1].kwargs["Arguments"]["--output_uri"])

    def test_athena_sales_projection_matches_spark_paths(self):
        statements = list(athena_ddl("priceintel_test", "s3://test/attempt", BATCH))
        self.assertEqual(len(statements), len(CURATED))
        sales = next(sql for sql in statements if ".`sales`" in sql)
        self.assertIn("sale_year=${sale_year}/sale_month=${sale_month}/", sales)
        self.assertIn("'projection.sale_year.range'='2023,2025'", sales)

    def test_immutable_upload_rejects_different_content(self):
        self.pipeline.immutable("raw/v1/input", b"original")
        self.pipeline.immutable("raw/v1/input", b"original")
        with self.assertRaisesRegex(ValueError, "Existing S3 object differs"):
            self.pipeline.immutable("raw/v1/input", b"changed")
        self.assertEqual(self.objects["raw/v1/input"], b"original")
