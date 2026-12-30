"""Exercise a real Spark pipeline through the MLflow export and API contract."""

from types import SimpleNamespace
from unittest.mock import patch

import mlflow.spark
import pytest
from fastapi.testclient import TestClient
from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import SparkSession

from serving.api import create_app
from serving.export_model import export_model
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
        downloaded = root / "downloaded"
        mlflow.spark.save_model(pipeline, str(downloaded), pip_requirements=[])
    finally:
        spark.stop()
    model = SimpleNamespace(version="17", run_id="spark-acceptance")
    packaged = root / "bundle"
    with patch("mlflow.tracking.MlflowClient") as registry, patch("mlflow.set_tracking_uri"), \
            patch("mlflow.artifacts.download_artifacts", return_value=str(downloaded)):
        registry.return_value.get_model_version_by_alias.return_value = model
        export_model("http://mlflow.internal", "fraud_detection_model", "champion", None, packaged)
    return packaged


def test_saved_model_predictions_through_http(bundle, monkeypatch):
    monkeypatch.setenv("MODEL_DIR", str(bundle))
    with TestClient(create_app()) as client:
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
        assert result["model_version"] == "17"
        assert [row["prediction"] for row in result["predictions"]] == [1, 0, 1]
        assert all(0 <= row["fraud_probability"] <= 1 for row in result["predictions"])
        assert client.post("/predict", json={"instances": instances}).json() == result


def test_empty_model_directory_is_an_error(tmp_path):
    with pytest.raises(FileNotFoundError, match="exported MLflow bundle"):
        SparkPredictor(tmp_path)
