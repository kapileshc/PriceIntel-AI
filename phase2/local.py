"""Run a local Parquet round trip and compare the full monthly view to SQLite's export."""

import csv
from decimal import Decimal
import gzip
from math import isclose
from pathlib import Path
from tempfile import TemporaryDirectory

from .batch import input_paths
from .contract import CURATED, DETAIL, MONTHLY, SCHEMAS, audit, fields, reconcile, source_checks


def literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def compare_monthly(db, reference):
    columns = fields(CURATED["monthly_pricing"])
    projection = ", ".join(name for name, _ in columns)
    rows = db.execute(f"SELECT {projection} FROM monthly_pricing ORDER BY sku, region, month").fetchall()
    with gzip.open(reference, "rt", encoding="utf-8", newline="") as stream:
        expected = sorted(csv.DictReader(stream), key=lambda r: (r["sku"], r["region"], r["month"]))
    for row, baseline in zip(rows, expected, strict=True):
        for (name, kind), value in zip(columns, row, strict=True):
            target = baseline[name]
            if value is None:
                matches = target == ""
            elif kind == "double":
                matches = bool(target) and isclose(value, float(target), rel_tol=0, abs_tol=1e-8)
            elif kind.startswith("decimal"):
                matches = bool(target) and value == Decimal(target)
            else:
                matches = str(value) == target
            if not matches:
                key = tuple(baseline[field] for field in ("sku", "region", "month"))
                raise ValueError(f"Monthly reference {key}, {name}: expected {target!r}, got {value!r}")
    return len(rows)


def duckdb_transform(db, batch, paths, output):
    for table, schema in SCHEMAS.items():
        columns = dict(fields(schema))
        db.execute(f"""
            CREATE TABLE {table} AS SELECT * FROM read_csv({literal(paths[table])},
                header=true, auto_detect=false, columns={columns}, delim=',', quote='"',
                escape='"', dateformat='%Y-%m-%d')
        """)
    audit(source_checks(batch["expected"]), lambda sql: db.execute(sql).fetchone())
    db.execute(f"CREATE TABLE sale_fact AS {DETAIL}")
    db.execute(f"CREATE VIEW monthly_pricing AS {MONTHLY}")
    for table in CURATED:
        source = "sale_fact" if table == "sales" else table
        path = output / table
        if table == "sales":
            db.execute(f"COPY {source} TO {literal(path.as_posix())} (FORMAT PARQUET, PARTITION_BY (sale_year, sale_month))")
        else:
            path.mkdir()
            db.execute(f"COPY {source} TO {literal((path / 'data.parquet').as_posix())} (FORMAT PARQUET)")


def local_check(batch, exports, engine):
    import duckdb

    paths = input_paths(batch, exports.resolve().as_posix())
    with TemporaryDirectory(prefix="phase2-", dir=Path.cwd() / "build") as directory:
        output = Path(directory).resolve()
        if engine == "spark":
            from pyspark.sql import SparkSession
            from .glue_job import transform

            spark = (SparkSession.builder.master("local[2]").appName("PriceIntel local check")
                     .config("spark.sql.shuffle.partitions", "12").getOrCreate())
            try:
                transform(spark, batch, paths, output.as_posix())
            finally:
                spark.stop()
        else:
            with duckdb.connect() as db:
                duckdb_transform(db, batch, paths, output)
        with duckdb.connect() as db:
            for table in CURATED:
                glob = (output / table / "**" / "*.parquet").as_posix()
                db.execute(f"CREATE VIEW {table} AS SELECT * FROM read_parquet({literal(glob)}, hive_partitioning=true)")

            def one_row(sql):
                return db.execute(sql).fetchone()

            checks = audit(source_checks(batch["expected"]), one_row)
            report = reconcile(batch, one_row)
            reference_rows = compare_monthly(db, exports / "monthly_pricing.csv.gz")
            return {"status": "PASS", "engine": engine, "batch_id": batch["batch_id"],
                    "source_checks": checks, **report, "monthly_reference_rows": reference_rows}
