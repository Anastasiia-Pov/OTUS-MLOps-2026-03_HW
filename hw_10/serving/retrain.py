"""Internal training endpoint, called by the Airflow scheduler."""
import hashlib
import os
import sys
import tempfile
from pathlib import Path
from threading import Lock

import mlflow
import pandas as pd
from fastapi import FastAPI, HTTPException, Response
from prometheus_client import CONTENT_TYPE_LATEST, Gauge, generate_latest
from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import SparkSession
from sklearn.metrics import f1_score, precision_score, recall_score, roc_auc_score

from serving.smoke_test import call

app = FastAPI()
lock = Lock()
quality = Gauge("fraud_quality", "Labeled sample metrics", ["model", "metric"])
last_success = Gauge("fraud_training_last_success_seconds", "Last successful training")
FEATURES = ["tx_amount", "tx_time_seconds", "tx_time_days"]


def scores(y, classes, probabilities):
    return {
        "roc_auc": roc_auc_score(y, probabilities),
        "precision": precision_score(y, classes, zero_division=0),
        "recall": recall_score(y, classes),
        "f1": f1_score(y, classes),
    }


def train():
    data = Path(os.getenv("DATA_DIR", "/data"))
    training = pd.read_csv(data / "train.csv")
    test = pd.read_csv(data / "evaluation.csv")
    if training.tx_time_seconds.max() >= test.tx_time_seconds.min():
        raise ValueError("Train and evaluation periods overlap")
    if any(set(frame.tx_fraud) != {0, 1} for frame in (training, test)):
        raise ValueError("Both classes required")
    base = os.getenv("FRAUD_URL", "http://fraud-api")
    version = call(base, "/model")["model_version"]
    live = []
    for i in range(0, len(test), 1000):
        batch = test[FEATURES].iloc[i:i + 1000].to_dict("records")
        result = call(base, "/predict", {"instances": batch})
        if result["model_version"] != version:
            raise RuntimeError("Deployment changed during evaluation")
        live.extend(result["predictions"])
    baseline = scores(test.tx_fraud, [p["prediction"] for p in live],
                      [p["fraud_probability"] for p in live])
    os.environ["PYSPARK_PYTHON"] = sys.executable
    spark = (SparkSession.builder.master("local[2]").appName("hw10")
             .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
             .config("spark.sql.warehouse.dir", "/tmp/warehouse").getOrCreate())
    try:
        assembler = VectorAssembler(inputCols=FEATURES, outputCol="features")
        forest = RandomForestClassifier(labelCol="tx_fraud", numTrees=40, maxDepth=7, seed=42)
        model = Pipeline(stages=[assembler, forest]).fit(spark.createDataFrame(training))
        rows = model.transform(spark.createDataFrame(test)).select(
            "tx_fraud", "prediction", "probability").collect()
        candidate = scores([r.tx_fraud for r in rows], [r.prediction for r in rows],
                           [r.probability[1] for r in rows])
        mlflow.set_experiment("hw10-fraud")
        with mlflow.start_run() as run, tempfile.TemporaryDirectory() as tmp:
            mlflow.log_params({"numTrees": 40, "maxDepth": 7, "seed": 42,
                               "served_version": version, "train_rows": len(training)})
            for path in ("train.csv", "evaluation.csv"):
                mlflow.log_param(path, hashlib.sha256((data / path).read_bytes()).hexdigest())
            mlflow.log_metrics(candidate)
            mlflow.log_metrics({"served_" + k: v for k, v in baseline.items()})
            model.save(tmp + "/pipeline")
            mlflow.log_artifacts(tmp + "/pipeline", artifact_path="spark-model")
            run_id = run.info.run_id
    finally:
        spark.stop()
    for name, values in [("served", baseline), ("candidate", candidate)]:
        for metric, value in values.items():
            quality.labels(name, metric).set(value)
    last_success.set_to_current_time()
    return {"run_id": run_id, "served": baseline, "candidate": candidate}


@app.post("/train")
def run_training():
    if not lock.acquire(blocking=False):
        raise HTTPException(409, "Already running")
    try:
        return train()
    finally:
        lock.release()


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})
