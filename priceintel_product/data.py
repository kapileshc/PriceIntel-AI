"""Access the verified SQLite baseline or the explicitly published Athena batch."""

from contextlib import contextmanager
import json
import re
import sqlite3
import uuid

from phase2.batch import VERSION, digest, encode
from priceintel.quality import validate


MONTHLY_SQL = "SELECT sku, region, category, month, units FROM monthly_pricing ORDER BY sku, region, month"
CATEGORIES_SQL = "SELECT DISTINCT category FROM products ORDER BY category"
LABELS = {"sku", "region", "category", "month", "market_basket_cents"}


def typed_rows(rows):
    return [{key: str(value) if key in LABELS else int(value) for key, value in row.items()}
            for row in rows]


@contextmanager
def sqlite_source(path):
    quality = json.loads((path / "quality.json").read_text(encoding="utf-8"))
    uri = (path / "pricing.sqlite").resolve().as_uri() + "?mode=ro"
    db = sqlite3.connect(uri, uri=True)
    db.row_factory = sqlite3.Row
    try:
        db.execute("BEGIN")
        if (quality["status"] != "PASS" or not quality["synthetic"]
                or validate(db, quality["transactions"]) != quality["checks"]):
            raise ValueError("SQLite source differs from its saved validation")
        yield db, {"engine": "sqlite", "source": str(path / "pricing.sqlite"),
                   "batch_id": f"sqlite-{digest(encode(quality))}", "checks": quality["checks"]}
    finally:
        db.close()


class PublishedAthena:
    def __init__(self, pipeline, batch_id):
        if not re.fullmatch(r"[0-9a-f]{64}", batch_id):
            raise ValueError("Use the 64-character batch ID from Phase 2")
        key = f"published/{VERSION}/{batch_id}.json"
        publication = pipeline.published(key, {"batch_id": batch_id})
        if publication is None:
            raise ValueError(f"Batch {batch_id} has no passing publication")
        self.pipeline = pipeline
        self.batch_id = batch_id
        self.checks = publication["validation"]
        self.database = publication["database"]
        self.results = f"{pipeline.uri}/athena-results/{VERSION}/{batch_id}/product-{uuid.uuid4().hex}/"
        self.reference = f"{pipeline.uri}/{key}"

    def fetch(self, sql):
        query_id = self.pipeline.execute_query(self.database, self.results, sql)
        paginator = self.pipeline.athena.get_paginator("get_query_results")
        data = []
        for page_number, page in enumerate(paginator.paginate(QueryExecutionId=query_id)):
            result = page["ResultSet"]
            names = [column["Name"] for column in result["ResultSetMetadata"]["ColumnInfo"]]
            rows = result["Rows"][1:] if page_number == 0 else result["Rows"]
            data.extend(dict(zip(names, (value.get("VarCharValue") for value in row["Data"]), strict=True))
                        for row in rows)
        return typed_rows(data), {"engine": "athena", "database": self.database, "query_id": query_id,
                                  "batch_id": self.batch_id, "publication": self.reference}
