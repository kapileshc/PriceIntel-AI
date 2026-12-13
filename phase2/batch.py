"""Construct an immutable batch manifest from the exports and SQLite baseline."""

import csv
import gzip
import hashlib
import json
import sqlite3
from contextlib import closing

from .contract import SCHEMAS, SLICE_TOTALS, fields

VERSION = "v1"


def encode(value):
    return (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode()


def digest(data):
    return hashlib.sha256(data).hexdigest()


def manifest(exports, baseline):
    quality = json.loads((baseline / "quality.json").read_text(encoding="utf-8"))
    if quality["status"] != "PASS" or not quality["synthetic"] or quality["currency"] != "USD":
        raise ValueError("Expected a passing synthetic USD baseline")
    if quality["transactions"] != quality["checks"]["sales"]:
        raise ValueError("Baseline transaction counts disagree")

    uri = (baseline / "pricing.sqlite").resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.row_factory = sqlite3.Row
        dashboard = dict(db.execute(f"""
            SELECT {SLICE_TOTALS} FROM sale_detail
            WHERE region = 'IN' AND category = 'Hydraulics'
              AND sale_date BETWEEN '2025-01-01' AND '2025-12-31'
        """).fetchone())

    files = {}
    for table, schema in SCHEMAS.items():
        path = exports / f"{table}.csv.gz"
        with gzip.open(path, "rt", encoding="utf-8", newline="") as stream:
            if next(csv.reader(stream), None) != [name for name, _ in fields(schema)]:
                raise ValueError(f"Unexpected CSV header: {path}")
        data = path.read_bytes()
        files[table] = {
            "name": path.name, "sha256": digest(data), "bytes": len(data),
            "expected_rows": quality["checks"][table],
        }

    batch = {"version": VERSION, "seed": quality["seed"], "inputs": files,
             "expected": quality["checks"], "sqlite_slice": dashboard}
    return {**batch, "batch_id": digest(encode(batch))}


def raw_prefix(batch):
    return f"raw/{batch['version']}/{batch['batch_id']}"


def verify_manifest(batch):
    identity = digest(encode({k: v for k, v in batch.items() if k != "batch_id"}))
    if batch["batch_id"] != identity or batch["version"] != VERSION or batch["inputs"].keys() != SCHEMAS.keys():
        raise ValueError("Invalid batch manifest")
    for table, entry in batch["inputs"].items():
        if entry["name"] != f"{table}.csv.gz" or entry["expected_rows"] != batch["expected"][table]:
            raise ValueError(f"Invalid manifest entry for {table}")


def input_paths(batch, root):
    return {table: f"{root}/{entry['name']}" for table, entry in batch["inputs"].items()}
