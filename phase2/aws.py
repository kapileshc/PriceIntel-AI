"""Stage a batch, run Glue, and publish the validated Athena database."""

import base64
import io
import json
from pathlib import Path
import sys
import time
import uuid
from zipfile import ZipFile, ZipInfo

from .batch import VERSION, digest, encode, manifest, raw_prefix, verify_manifest
from .contract import CURATED, PARTITIONS, audit, fields, reconcile, source_checks


def error_code(error):
    return error.response["Error"]["Code"]


def athena_ddl(database, output, batch):
    years = [month[:4] for month in batch["expected"]["calendar"]]
    for table, schema in CURATED.items():
        columns = ", ".join(f"`{name}` {kind}" for name, kind in fields(schema))
        partitions = properties = ""
        if table == "sales":
            partitions = "PARTITIONED BY (" + ", ".join(
                f"`{name}` {kind}" for name, kind in fields(PARTITIONS)
            ) + ")"
            properties = f"""TBLPROPERTIES (
                'projection.enabled'='true',
                'projection.sale_year.type'='integer',
                'projection.sale_year.range'='{min(years)},{max(years)}',
                'projection.sale_month.type'='integer',
                'projection.sale_month.range'='1,12',
                'storage.location.template'='{output}/sales/sale_year=${{sale_year}}/sale_month=${{sale_month}}/'
            )"""
        yield f"""
            CREATE EXTERNAL TABLE `{database}`.`{table}` ({columns})
            {partitions}
            STORED AS PARQUET LOCATION '{output}/{table}/'
            {properties}
        """


class Pipeline:
    def __init__(self, session, args):
        from botocore.exceptions import ClientError

        self.client_error = ClientError
        self.account = args.account
        self.region = args.region
        self.bucket = args.bucket
        self.workgroup = getattr(args, "workgroup", None)
        self.uri = f"s3://{self.bucket}"
        sts = session.client("sts", region_name=self.region)
        actual = sts.get_caller_identity()
        if actual["Account"] != self.account:
            raise ValueError(f"Expected AWS account {self.account}; authenticated as {actual['Account']}")
        self.partition = actual["Arn"].split(":")[1]
        self.s3 = session.client("s3", region_name=self.region)
        self.glue = session.client("glue", region_name=self.region)
        self.athena = session.client("athena", region_name=self.region)
        self.bucket_args = {"Bucket": self.bucket, "ExpectedBucketOwner": self.account}
        self.s3.head_bucket(**self.bucket_args)
        location = self.s3.get_bucket_location(**self.bucket_args)["LocationConstraint"]
        bucket_region = {"EU": "eu-west-1", None: "us-east-1"}.get(location, location)
        if bucket_region != self.region:
            raise ValueError(f"Expected bucket in {self.region}; found {bucket_region}")

    def read(self, key):
        try:
            response = self.s3.get_object(Key=key, **self.bucket_args)
        except self.client_error as error:
            if error_code(error) in {"NoSuchKey", "404", "NotFound"}:
                return None
            raise
        with response["Body"] as body:
            return body.read()

    def put_once(self, key, data):
        checksum = base64.b64encode(bytes.fromhex(digest(data))).decode()
        for _ in range(3):
            try:
                self.s3.put_object(Key=key, Body=data, IfNoneMatch="*",
                                   ChecksumSHA256=checksum, **self.bucket_args)
                return True
            except self.client_error as error:
                code = error_code(error)
                if code in {"PreconditionFailed", "412"}:
                    return False
                if code not in {"ConditionalRequestConflict", "409"}:
                    raise
        raise RuntimeError(f"Concurrent S3 write conflict: {key}")

    def immutable(self, key, data):
        if not self.put_once(key, data) and self.read(key) != data:
            raise ValueError(f"Existing S3 object differs: {key}")

    def stage(self, batch, exports):
        verify_manifest(batch)
        prefix = raw_prefix(batch)
        for entry in batch["inputs"].values():
            data = (exports / entry["name"]).read_bytes()
            if digest(data) != entry["sha256"]:
                raise ValueError(f"Export changed after manifest creation: {entry['name']}")
            self.immutable(f"{prefix}/{entry['name']}", data)
        self.immutable(f"{prefix}/manifest.json", encode(batch))
        return f"{self.uri}/{prefix}/manifest.json"

    def job_definition(self):
        package = Path(__file__).parent
        script = (package / "glue_job.py").read_bytes()
        buffer = io.BytesIO()
        with ZipFile(buffer, "w") as library:
            for name in ("__init__.py", "batch.py", "contract.py"):
                # Fixed timestamps make the deployed artifact identity repeatable.
                library.writestr(ZipInfo(f"phase2/{name}"), (package / name).read_bytes())
        zipped = buffer.getvalue()
        revision = digest(script + zipped)
        key = f"artifacts/{VERSION}/{revision}"
        definition = {
            "Command": {"Name": "glueetl", "ScriptLocation": f"{self.uri}/{key}/glue_job.py"},
            "GlueVersion": "5.0",
            "DefaultArguments": {"--extra-py-files": f"{self.uri}/{key}/phase2.zip",
                                 "--job-bookmark-option": "job-bookmark-disable"},
        }
        return f"priceintel-{VERSION}-{revision[:20]}", key, script, zipped, definition

    def existing_job(self, name, definition):
        job = self.glue.get_job(JobName=name)["Job"]
        for key, value in definition.items():
            actual = job.get(key)
            matches = (isinstance(actual, dict) and value.items() <= actual.items()
                       if isinstance(value, dict) else actual == value)
            if not matches:
                raise ValueError(f"Glue job {name} has unexpected {key}")
        return job

    def deploy(self, role):
        if not role.startswith(f"arn:{self.partition}:iam::{self.account}:role/"):
            raise ValueError("Glue execution role must belong to the confirmed AWS account")
        name, key, script, zipped, definition = self.job_definition()
        self.immutable(f"{key}/glue_job.py", script)
        self.immutable(f"{key}/phase2.zip", zipped)
        try:
            self.glue.create_job(Name=name, Role=role, WorkerType="G.1X", NumberOfWorkers=2,
                                 MaxRetries=0, Timeout=30, **definition)
        except self.client_error as error:
            if error_code(error) != "AlreadyExistsException":
                raise
            if self.existing_job(name, definition)["Role"] != role:
                raise ValueError(f"Glue job {name} has a different execution role") from error
        return name

    def wait_for_glue(self, name, run_id):
        while True:
            run = self.glue.get_job_run(JobName=name, RunId=run_id, PredecessorsIncluded=False)["JobRun"]
            state = run["JobRunState"]
            if state == "SUCCEEDED":
                return
            if state not in {"STARTING", "WAITING", "RUNNING", "STOPPING"}:
                raise RuntimeError(f"Glue run {run_id} {state}: {run.get('ErrorMessage', '')}")
            time.sleep(10)

    def execute_query(self, database, output, sql):
        started = self.athena.start_query_execution(
            QueryString=sql, QueryExecutionContext={"Catalog": "AwsDataCatalog", "Database": database},
            WorkGroup=self.workgroup,
            ResultConfiguration={"OutputLocation": output, "ExpectedBucketOwner": self.account},
        )
        query_id = started["QueryExecutionId"]
        while True:
            status = self.athena.get_query_execution(QueryExecutionId=query_id)["QueryExecution"]["Status"]
            state = status["State"]
            if state == "SUCCEEDED":
                break
            if state in {"FAILED", "CANCELLED"}:
                raise RuntimeError(f"Athena query {query_id} {state}: {status.get('StateChangeReason', '')}")
            time.sleep(2)
        return query_id

    def query(self, database, output, sql, returns_row=False):
        query_id = self.execute_query(database, output, sql)
        if returns_row:
            rows = self.athena.get_query_results(QueryExecutionId=query_id, MaxResults=3)["ResultSet"]["Rows"]
            if len(rows) != 2:
                raise ValueError(f"Athena query {query_id} must return one data row")
            return tuple(int(value["VarCharValue"]) for value in rows[1]["Data"])

    def published(self, key, batch):
        data = self.read(key)
        if data is None:
            return None
        report = json.loads(data)
        if (report["account"], report["region"], report["batch_id"], report["status"]) != (
            self.account, self.region, batch["batch_id"], "PASS"
        ):
            raise ValueError(f"Invalid publication record: {key}")
        return report

    def run(self, batch, exports):
        batch_id = batch["batch_id"]
        publication = f"published/{VERSION}/{batch_id}.json"
        if previous := self.published(publication, batch):
            return previous
        name, _, _, _, definition = self.job_definition()
        self.existing_job(name, definition)
        workgroup = self.athena.get_work_group(WorkGroup=self.workgroup)["WorkGroup"]
        config = workgroup["Configuration"]
        if (workgroup["State"] != "ENABLED"
                or config["EngineVersion"]["EffectiveEngineVersion"] != "Athena engine version 3"
                or config.get("EnforceWorkGroupConfiguration")
                or config.get("ManagedQueryResultsConfiguration", {}).get("Enabled")):
            raise ValueError("Use an enabled Athena engine 3 workgroup allowing client S3 result configuration")
        staged = self.stage(batch, exports)
        attempt = uuid.uuid4().hex
        output = f"{self.uri}/curated/{VERSION}/{batch_id}/{attempt}"
        results = f"{self.uri}/athena-results/{VERSION}/{batch_id}/{attempt}/"
        database = f"priceintel_{batch_id[:12]}_{attempt}"
        run_id = self.glue.start_job_run(JobName=name, Arguments={
            "--manifest_uri": staged, "--output_uri": output, "--account_id": self.account,
        })["JobRunId"]
        print(f"Glue run {run_id} | attempt {output}", file=sys.stderr, flush=True)
        self.wait_for_glue(name, run_id)
        self.glue.create_database(CatalogId=self.account, DatabaseInput={
            "Name": database, "Description": f"PriceIntel candidate {batch_id}; check published manifest for status",
        })
        for ddl in athena_ddl(database, output, batch):
            self.query(database, results, ddl)
        print(f"Validating Athena database {database}", file=sys.stderr, flush=True)

        def one_row(sql):
            return self.query(database, results, sql, returns_row=True)

        source = audit(source_checks(batch["expected"]), one_row)
        report = {"status": "PASS", "account": self.account, "region": self.region,
                  "batch_id": batch_id, "database": database, "athena_workgroup": self.workgroup,
                  "glue_job": name, "glue_run_id": run_id,
                  "manifest_uri": staged, "curated_uri": output, "publication_uri": f"{self.uri}/{publication}",
                  "validation": {"source": source, **reconcile(batch, one_row)}}
        if self.put_once(publication, encode(report)):
            return report
        winner = self.published(publication, batch)
        if winner is None:
            raise RuntimeError(f"Publication record disappeared: {publication}")
        return winner
