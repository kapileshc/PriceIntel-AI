"""Fit and evaluate one-month demand forecasts locally or in SageMaker."""

import argparse
import csv
from datetime import date, timedelta
from itertools import groupby
import json
import math
import os
from pathlib import Path

import numpy as np


INPUT_FIELDS = ("sku", "region", "category", "month", "units")
TRAIN_END = date(2024, 12, 1)
VALID_END = date(2025, 6, 1)
TEST_END = date(2025, 12, 1)
PANEL_MONTHS = (TEST_END.year - 2023) * 12 + TEST_END.month
MODEL_VERSION = "demand-v1"
ALPHAS = (0.1, 1.0, 10.0, 100.0)


def next_month(month):
    return (month.replace(day=28) + timedelta(days=4)).replace(day=1)


def read_panel(rows):
    panel = {}
    for key, series in groupby(sorted(rows, key=lambda r: (r["sku"], r["region"], r["month"])),
                               key=lambda r: (r["sku"], r["region"])):
        series = list(series)
        months = [date.fromisoformat(row["month"]) for row in series]
        units = [int(row["units"]) for row in series]
        categories = {row["category"] for row in series}
        if (not key[0] or not key[1] or len(categories) != 1 or "" in categories
                or any(u < 0 for u in units) or months[0] != date(2023, 1, 1)
                or months[-1] != TEST_END or any(m.day != 1 for m in months)
                or any(next_month(a) != b for a, b in zip(months, months[1:]))):
            raise ValueError(f"Invalid monthly demand series for {key}")
        panel[key] = (categories.pop(), months, units)
    if not panel:
        raise ValueError("Forecast input has no monthly series")
    return panel


def features(history, month, region, category, groups):
    # History stops at the month before the target. Scale each series using its own trailing year.
    scale = max(sum(history[-12:]) / 12, 1)
    theta = math.tau * (month.month - 1) / 12
    signals = [1, *(history[-lag] / scale for lag in (1, 2, 3, 12)),
               sum(history[-3:]) / (3 * scale), sum(history[-6:]) / (6 * scale),
               math.sin(theta), math.cos(theta), math.sin(2 * theta), math.cos(2 * theta)]
    for label, values in ((region, groups["regions"]), (category, groups["categories"])):
        for group in values:
            match = float(label == group)
            signals.extend((match, match * math.sin(theta), match * math.cos(theta)))
    return signals, scale


def examples(panel, groups):
    rows = []
    for (sku, region), (category, months, units) in panel.items():
        for i, target in enumerate([*months, next_month(months[-1])]):
            if i >= 12:
                signals, scale = features(units[:i], target, region, category, groups)
                rows.append((target, sku, region, units[i] if i < len(units) else None,
                             units[i - 12], signals, scale))
    return rows


def fit(rows, alpha):
    matrix = np.asarray([row[5] for row in rows])
    actual = np.asarray([row[3] / row[6] for row in rows])
    penalty = np.eye(matrix.shape[1]) * alpha
    penalty[0, 0] = 0
    return np.linalg.solve(matrix.T @ matrix + penalty, matrix.T @ actual)


def predict(rows, weights):
    matrix = np.asarray([row[5] for row in rows])
    scale = np.asarray([row[6] for row in rows])
    return np.maximum(matrix @ weights, 0) * scale


def seasonal_naive(rows):
    return [row[4] for row in rows]


def metrics(rows, forecast):
    actual = np.asarray([row[3] for row in rows])
    error = np.asarray(forecast) - actual
    demand = actual.sum()
    return {"rows": len(rows), "units": int(demand), "mae": float(np.abs(error).mean()),
            "wape": float(np.abs(error).sum() / demand) if demand else None,
            "bias_units": float(error.sum())}


def experiment(rows, batch_id):
    panel = read_panel(rows)
    groups = {"regions": sorted({region for _, region in panel}),
              "categories": sorted({category for category, _, _ in panel.values()})}
    data = examples(panel, groups)
    train = [row for row in data if row[0] <= TRAIN_END]
    validation = [row for row in data if TRAIN_END < row[0] <= VALID_END]
    test = [row for row in data if VALID_END < row[0] <= TEST_END]
    upcoming = [row for row in data if TEST_END < row[0]]
    # Select alpha and champion with validation alone. The test is evaluated once.
    candidates = []
    for alpha in ALPHAS:
        scores = metrics(validation, predict(validation, fit(train, alpha)))
        candidates.append((scores["mae"], alpha, scores))
    _, alpha, validation_model = min(candidates)
    validation_naive = metrics(validation, seasonal_naive(validation))
    champion = "ridge" if validation_model["mae"] < validation_naive["mae"] else "seasonal_naive"
    weights = fit(train + validation, alpha)
    test_model = metrics(test, predict(test, weights))
    test_naive = metrics(test, seasonal_naive(test))

    production_weights = fit(train + validation + test, alpha)
    forecast = predict(upcoming, production_weights) if champion == "ridge" else seasonal_naive(upcoming)
    predictions = [
        {"model_version": MODEL_VERSION, "sku": row[1], "region": row[2],
         "as_of": (row[0] - timedelta(days=1)).isoformat(), "target_month": row[0].isoformat(),
         "forecast_units": round(float(units), 6)}
        for row, units in zip(upcoming, forecast, strict=True)
    ]
    report = {
        "synthetic": True, "batch_id": batch_id, "model_version": MODEL_VERSION,
        "series": len(panel), "training_rows": len(train), "selection_metric": "validation_mae",
        "alpha": alpha, "champion": champion,
        "validation": {"ridge": validation_model, "seasonal_naive": validation_naive},
        "test": {"ridge": test_model, "seasonal_naive": test_naive},
        "forecast_rows": len(predictions), "forecast_month": predictions[0]["target_month"],
        "training_end": TRAIN_END.isoformat(), "validation_end": VALID_END.isoformat(),
        "test_end": TEST_END.isoformat(),
    }
    model = {"version": MODEL_VERSION, "champion": champion, "alpha": alpha,
             "groups": groups, "ridge_weights": production_weights.tolist(),
             "trained_through": TEST_END.isoformat(), "batch_id": batch_id}
    return report, model, predictions


def train_file(source, destination, batch_id):
    with source.open(encoding="utf-8", newline="") as stream:
        reader = csv.DictReader(stream)
        if reader.fieldnames != list(INPUT_FIELDS):
            raise ValueError(f"Forecast CSV requires {INPUT_FIELDS}")
        report, model, predictions = experiment(reader, batch_id)
    for name, content in (("metrics.json", report), ("model.json", model)):
        (destination / name).write_text(json.dumps(content, indent=2) + "\n", encoding="utf-8")
    with (destination / "predictions.csv").open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(predictions[0]))
        writer.writeheader()
        writer.writerows(predictions)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch-id", required=True)
    args = parser.parse_args()
    source = Path(os.environ["SM_CHANNEL_MONTHLY"]) / "monthly.csv"
    destination = Path(os.environ["SM_MODEL_DIR"])
    print(json.dumps(train_file(source, destination, args.batch_id), indent=2))


if __name__ == "__main__":
    main()
