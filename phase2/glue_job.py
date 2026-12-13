"""AWS Glue Spark job for a single PriceIntel batch attempt."""

import base64
import json
import sys
from urllib.parse import urlparse

from phase2.batch import input_paths, raw_prefix, verify_manifest
from phase2.contract import CURATED, DETAIL, MONTHLY, SCHEMAS, audit, fields, source_checks


def transform(spark, batch, paths, output):
    spark.conf.set("spark.sql.ansi.enabled", "true")
    spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")
    spark.conf.set("spark.sql.csv.parser.columnPruning.enabled", "false")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.parquet.compression.codec", "snappy")
    for table, schema in SCHEMAS.items():
        ddl = ", ".join(f"`{name}` {kind}" for name, kind in fields(schema))
        source = spark.read.schema(ddl).options(
            header=True, enforceSchema=False, mode="FAILFAST", dateFormat="yyyy-MM-dd",
            quote='"', escape='"',
        ).csv(paths[table])
        source.cache().createOrReplaceTempView(table)

    audit(source_checks(batch["expected"]), lambda sql: tuple(spark.sql(sql).first()))

    spark.sql(DETAIL).createOrReplaceTempView("sale_fact")
    spark.sql(MONTHLY).createOrReplaceTempView("monthly_pricing")
    for table in CURATED:
        data = spark.table("sale_fact" if table == "sales" else table)
        destination = f"{output}/{table}"
        if table == "sales":
            (data.repartition("sale_year", "sale_month").write.mode("errorifexists")
             .partitionBy("sale_year", "sale_month").parquet(destination))
        else:
            data.coalesce(1).write.mode("errorifexists").parquet(destination)


def main():
    import boto3
    from awsglue.utils import getResolvedOptions
    from pyspark.sql import SparkSession

    args = getResolvedOptions(sys.argv, ["manifest_uri", "output_uri", "account_id"])
    raw = urlparse(args["manifest_uri"])
    s3 = boto3.client("s3")
    owner = {"ExpectedBucketOwner": args["account_id"]}
    response = s3.get_object(Bucket=raw.netloc, Key=raw.path.lstrip("/"), **owner)
    with response["Body"] as body:
        batch = json.loads(body.read())
    verify_manifest(batch)
    prefix = raw_prefix(batch)
    if raw.scheme != "s3" or raw.path != f"/{prefix}/manifest.json":
        raise ValueError("Manifest is outside its batch prefix")
    output = urlparse(args["output_uri"])
    if (output.scheme != "s3" or output.netloc != raw.netloc
            or not output.path.startswith(f"/curated/{batch['version']}/{batch['batch_id']}/")):
        raise ValueError("Output is outside its batch prefix")
    for entry in batch["inputs"].values():
        metadata = s3.head_object(Bucket=raw.netloc, Key=f"{prefix}/{entry['name']}",
                                  ChecksumMode="ENABLED", **owner)
        checksum = base64.b64encode(bytes.fromhex(entry["sha256"])).decode()
        if metadata["ContentLength"] != entry["bytes"] or metadata.get("ChecksumSHA256") != checksum:
            raise ValueError(f"S3 input checksum or length mismatch: {entry['name']}")
    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.shuffle.partitions", "48")
    transform(spark, batch, input_paths(batch, f"s3://{raw.netloc}/{prefix}"), args["output_uri"])


if __name__ == "__main__":
    main()
