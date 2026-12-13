"""Forecast monthly demand or ask questions about historical pricing."""

import argparse
import csv
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory

from phase2.__main__ import aws_arguments
from phase2.batch import digest
from .analyst import answer, bedrock_evidence, bedrock_intent, local_intent, query
from .data import CATEGORIES_SQL, MONTHLY_SQL, PublishedAthena, sqlite_source, typed_rows


def ask_local(args):
    with sqlite_source(args.baseline) as (db, source):
        categories = tuple(row[0] for row in db.execute(CATEGORIES_SQL))
        request = local_intent(args.question, categories)
        sql = query(request, "sqlite")
        rows = typed_rows(dict(row) for row in db.execute(sql))
    return answer(request, rows, {k: v for k, v in source.items() if k != "checks"} | {"sql": sql})


def ask_aws(args, session, source):
    categories, _ = source.fetch(CATEGORIES_SQL)
    names = tuple(row["category"] for row in categories)
    runtime = session.client("bedrock-runtime", region_name=args.region)
    request = bedrock_intent(runtime, args.model, args.question, names)
    sql = query(request, "athena")
    rows, evidence = source.fetch(sql)
    highlighted = bedrock_evidence(runtime, args.model, args.question, rows)
    return answer(request, rows, {**evidence, "model": args.model, "sql": sql,
                                  "highlighted_row_ids": highlighted})


def forecast(args, session=None, source=None):
    from .forecast import INPUT_FIELDS, PANEL_MONTHS, train_file

    destination = args.out.resolve()
    if destination.exists():
        raise FileExistsError(f"Choose a new forecast output directory: {destination}")
    destination.parent.mkdir(parents=True, exist_ok=True)
    if source is None:
        with sqlite_source(args.baseline) as (db, evidence):
            monthly = [dict(row) for row in db.execute(MONTHLY_SQL)]
        expected = evidence.pop("checks")
    else:
        monthly, evidence = source.fetch(MONTHLY_SQL)
        expected = {"monthly_rows": source.checks["checks"]["monthly_rows"],
                    "reconciled_units": source.checks["monthly"]["units"]}
    if len(monthly) != expected["monthly_rows"] or sum(row["units"] for row in monthly) != expected["reconciled_units"]:
        raise ValueError("Monthly forecast input disagrees with published row or unit counts")

    with TemporaryDirectory(dir=destination.parent) as directory:
        scratch = Path(directory)
        input_csv = scratch / "monthly.csv"
        with input_csv.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=INPUT_FIELDS)
            writer.writeheader()
            writer.writerows(monthly)
        stage = scratch / "forecast"
        stage.mkdir()
        if source is None:
            report = train_file(input_csv, stage, evidence["batch_id"])
        else:
            from .cloud import train_cloud

            client = session.client("sagemaker", region_name=args.region)
            report, training = train_cloud(source.pipeline, client, args, source.batch_id, input_csv, stage)
            evidence.update(training)
        evidence["sql"] = MONTHLY_SQL
        evidence["input_sha256"] = digest(input_csv.read_bytes())
        if report["forecast_rows"] * PANEL_MONTHS != expected["monthly_rows"]:
            raise ValueError("Training did not produce one forecast per SKU and region")
        (stage / "source.json").write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")
        stage.rename(destination)
    return {**report, "output": str(destination), "source": evidence}


def cloud_arguments(command):
    aws_arguments(command)
    command.add_argument("--batch", required=True, help="Published Phase 2 batch ID")
    command.add_argument("--workgroup", required=True, help="Athena engine 3 workgroup")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    subcommands = parser.add_subparsers(dest="command", required=True)
    local_analyst = subcommands.add_parser("ask", help="Answer a historical question from verified SQLite")
    cloud_analyst = subcommands.add_parser("ask-aws", help="Classify with Bedrock and answer from Athena")
    for command in (local_analyst, cloud_analyst):
        command.add_argument("question")
    cloud_arguments(cloud_analyst)
    cloud_analyst.add_argument("--model", required=True, help="Enabled Bedrock Converse model or inference profile")
    local_forecast = subcommands.add_parser("forecast", help="Train and evaluate locally")
    cloud_forecast = subcommands.add_parser("forecast-aws", help="Train a published Athena batch in SageMaker")
    for command in (local_forecast, cloud_forecast):
        command.add_argument("--out", type=Path, required=True, help="New directory for forecast artifacts")
    cloud_arguments(cloud_forecast)
    cloud_forecast.add_argument("--role", required=True, help="Existing SageMaker execution role ARN")
    cloud_forecast.add_argument("--image", required=True, help="Regional SageMaker scikit-learn training image URI")
    cloud_forecast.add_argument("--instance", default="ml.m5.large", help="SageMaker training instance type")
    for command in (local_analyst, local_forecast):
        command.add_argument("--baseline", type=Path, default=Path("sample"))
    args = parser.parse_args()

    if hasattr(args, "question") and not 0 < len(args.question.strip()) <= 2000:
        parser.error("Use a question between 1 and 2,000 characters")
    if args.command.endswith("-aws"):
        if not re.fullmatch(r"[0-9]{12}", args.account) or not re.fullmatch(r"[a-z0-9-]+-[0-9]+", args.region):
            parser.error("Provide the confirmed AWS account ID and region")
        import boto3
        from phase2.aws import Pipeline

        session = boto3.Session(profile_name=args.profile, region_name=args.region)
        source = PublishedAthena(Pipeline(session, args), args.batch)
        result = ask_aws(args, session, source) if args.command == "ask-aws" else forecast(args, session, source)
    else:
        result = ask_local(args) if args.command == "ask" else forecast(args)
    print(json.dumps(result, indent=2, ensure_ascii=True))


if __name__ == "__main__":
    main()
