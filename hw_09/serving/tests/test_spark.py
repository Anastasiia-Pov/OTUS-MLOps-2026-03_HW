"""Acceptance tests use an actual saved Spark pipeline, without cloud credentials."""

import json

import mlflow.spark
import pytest
from fastapi.testclient import TestClient
from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import SparkSession

from serving.api import create_app
from serving.predictor import SparkPredictor


@pytest.fixture(scope="module")
def bundle(tmp_path_factory):
    root = tmp_path_factory.mktemp("spark-bundle")
    spark = (SparkSession.builder.master("local[2]").appName("serving-acceptance")
             .config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.driver.host", "127.0.0.1")
             .config("spark.driver.bindAddress", "127.0.0.1").getOrCreate())
    try:
        training = spark.createDataFrame([
            (float(amount), float(index), float(amount > 500))
            for index in range(20) for amount in (10, 1000)
        ], ["tx_amount", "tx_time_seconds", "tx_fraud"])
        pipeline = Pipeline(stages=[
            VectorAssembler(inputCols=["tx_amount", "tx_time_seconds"], outputCol="features"),
            RandomForestClassifier(labelCol="tx_fraud", numTrees=5, maxDepth=2,
                                   featureSubsetStrategy="all", seed=42),
        ]).fit(training)
        mlflow.spark.save_model(pipeline, str(root / "spark-model"), pip_requirements=[])
        (root / "metadata.json").write_text(json.dumps({
            "model_name": "test_fraud_model", "model_version": "test-only",
        }))
    finally:
        spark.stop()
    return root


def test_saved_model_predictions_through_http(bundle):
    with TestClient(create_app(lambda: SparkPredictor(bundle))) as client:
        assert client.get("/health/ready").status_code == 200
        assert client.get("/model").json()["features"] == ["tx_amount", "tx_time_seconds"]
        instances = [
            {"tx_amount": 1000.0, "tx_time_seconds": 4.0},
            {"tx_amount": 10.0, "tx_time_seconds": 4.0},
            {"tx_amount": 1000.0, "tx_time_seconds": 8.0},
        ]
        response = client.post("/predict", json={"instances": instances})
        assert response.status_code == 200, response.text
        result = response.json()
        assert result["model_version"] == "test-only"
        assert [row["prediction"] for row in result["predictions"]] == [1, 0, 1]
        assert all(0 <= row["fraud_probability"] <= 1 for row in result["predictions"])
        assert client.post("/predict", json={"instances": instances}).json() == result


def test_empty_model_directory_is_an_error(tmp_path):
    with pytest.raises(ValueError, match="Expected a Spark PipelineModel"):
        SparkPredictor(tmp_path)
