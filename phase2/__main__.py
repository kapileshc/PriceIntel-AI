"""Run the local Phase 2 check or operate the AWS batch pipeline."""

import argparse
import json
from pathlib import Path
import re

from .batch import manifest


def aws_arguments(command):
    command.add_argument("--account", required=True, help="Confirmed 12-digit AWS account ID")
    command.add_argument("--region", required=True, help="Confirmed AWS region")
    command.add_argument("--bucket", required=True, help="Existing S3 bucket in the confirmed account and region")
    command.add_argument("--profile", help="Optional boto3 profile name")


def batch_arguments(command):
    command.add_argument("--exports", type=Path, default=Path("exports"))
    command.add_argument("--baseline", type=Path, default=Path("sample"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    local = commands.add_parser("local", help="Reconcile a local Parquet round trip")
    batch_arguments(local)
    local.add_argument("--engine", choices=("duckdb", "spark"), default="duckdb")
    stage = commands.add_parser("stage", help="Upload the immutable source batch and manifest")
    aws_arguments(stage)
    batch_arguments(stage)
    deploy = commands.add_parser("deploy-job", help="Install the versioned Glue job")
    aws_arguments(deploy)
    deploy.add_argument("--role", required=True, help="Existing Glue execution role ARN")
    run = commands.add_parser("run", help="Stage, transform, validate in Athena, and publish")
    aws_arguments(run)
    batch_arguments(run)
    run.add_argument("--workgroup", required=True, help="Existing Athena engine 3 workgroup")
    args = parser.parse_args()

    if args.command == "local":
        from .local import local_check

        Path("build").mkdir(exist_ok=True)
        result = local_check(manifest(args.exports, args.baseline), args.exports, args.engine)
    else:
        if not re.fullmatch(r"[0-9]{12}", args.account) or not re.fullmatch(r"[a-z0-9-]+-[0-9]+", args.region):
            parser.error("Provide the confirmed AWS account ID and region")
        import boto3
        from .aws import Pipeline

        pipeline = Pipeline(boto3.Session(profile_name=args.profile, region_name=args.region), args)
        if args.command == "deploy-job":
            result = {"job": pipeline.deploy(args.role), "account": args.account, "region": args.region}
        else:
            batch = manifest(args.exports, args.baseline)
            if args.command == "stage":
                result = {"batch_id": batch["batch_id"], "manifest_uri": pipeline.stage(batch, args.exports)}
            else:
                result = pipeline.run(batch, args.exports)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
