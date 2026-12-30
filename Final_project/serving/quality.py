"""Evaluate the running candidate on labeled holdout transactions."""
import argparse
import csv
import math
import os
from pathlib import Path

from sklearn.metrics import f1_score, precision_score, recall_score, roc_auc_score

from serving.smoke_test import call


def evaluate(labels, predictions, limits):
    if set(labels) != {0, 1}:
        raise ValueError("Holdout must include both classes, labeled 0 and 1")
    classes = [row["prediction"] for row in predictions]
    scores = [row["fraud_probability"] for row in predictions]
    if not set(classes) <= {0, 1} or not all(0 <= score <= 1 for score in scores):
        raise ValueError("Invalid prediction or probability")
    metrics = {
        "roc_auc": roc_auc_score(labels, scores),
        "f1": f1_score(labels, classes),
        "recall": recall_score(labels, classes),
        "precision": precision_score(labels, classes, zero_division=0),
    }
    report = [f"### Holdout: {len(labels)} transactions, {sum(labels)} fraud cases"]
    report.extend(["", "| Metric | Value | Minimum | Result |", "|---|---:|---:|---|"])
    failed = []
    for name, value in metrics.items():
        limit = limits[name]
        passed = 0 <= limit <= value <= 1
        status = "✅ Pass" if passed else "❌ Fail"
        report.append(f"| {name} | {value:.5f} | {limit} | {status} |")
        if not passed:
            failed.append(name)
    print("\n".join(report))
    if os.getenv("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as output:
            print("\n".join(report), file=output)
    if os.getenv("GITHUB_OUTPUT"):
        with open(os.environ["GITHUB_OUTPUT"], "a") as output:
            print("passed=false" if failed else "passed=true", file=output)
    if failed:
        raise SystemExit("Quality check failed: " + ", ".join(failed))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", type=Path, required=True)
    parser.add_argument("--url", required=True)
    args = parser.parse_args()
    path = args.dataset
    if not path.is_file():
        raise SystemExit(f"Missing labeled holdout {path}")
    url = args.url
    model = call(url, "/model")
    with path.open(encoding="utf-8-sig", newline="") as stream:
        rows = list(csv.DictReader(stream))
    labels = [int(row["tx_fraud"]) for row in rows]
    predictions = []
    size = min(1000, model["max_batch_size"])
    for start in range(0, len(rows), size):
        batch = [{key: float(row[key]) for key in model["features"]}
                 for row in rows[start:start + size]]
        if not all(math.isfinite(x) for row in batch for x in row.values()):
            raise ValueError("Non-finite transaction feature")
        result = call(url, "/predict", {"instances": batch})
        if len(result["predictions"]) != len(batch):
            raise ValueError("Unexpected prediction count")
        predictions.extend(result["predictions"])
    evaluate(labels, predictions, {
        name: float(os.environ["MIN_" + name.upper()])
        for name in ("roc_auc", "f1", "recall", "precision")
    })


if __name__ == "__main__":
    main()
