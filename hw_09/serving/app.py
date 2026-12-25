"""Serve the existing MLflow Spark pipeline through a JSON API."""
from __future__ import annotations

import math
import os
from typing import Dict, List
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, ConfigDict, Field
from starlette.concurrency import run_in_threadpool


class PredictionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    instances: List[Dict[str, float]] = Field(min_length=1, max_length=1000)


class SparkPredictor:
    def __init__(self):
        import mlflow
        import mlflow.spark
        from mlflow.tracking import MlflowClient
        from pyspark.sql import SparkSession

        self.spark = SparkSession.builder.master("local[2]").appName("fraud-api").getOrCreate()
        mlflow.set_tracking_uri(os.environ["MLFLOW_TRACKING_URI"])
        name = os.environ.get("MODEL_NAME", "fraud_detection_model")
        alias = os.environ.get("MODEL_ALIAS", "champion")
        self.version = MlflowClient().get_model_version_by_alias(name, alias).version
        self.model = mlflow.spark.load_model(f"models:/{name}/{self.version}")
        self.features = next(stage.getInputCols() for stage in self.model.stages
                             if hasattr(stage, "getInputCols"))

    def predict(self, instances):
        from pyspark.sql.types import DoubleType, StructField, StructType

        schema = StructType([StructField(name, DoubleType(), False) for name in self.features])
        predictions = []
        # Spark DataFrames have no ordering guarantee. Predict one request row at a
        # time to preserve the external API's input/output ordering contract.
        for instance in instances:
            frame = self.spark.createDataFrame(
                [tuple(float(instance[name]) for name in self.features)], schema)
            predictions.append(float(self.model.transform(frame).select("prediction").first()[0]))
        return predictions

    def close(self):
        self.spark.stop()


def create_app(predictor_factory=SparkPredictor):
    @asynccontextmanager
    async def lifespan(app):
        app.state.predictor = await run_in_threadpool(predictor_factory)
        try:
            yield
        finally:
            await run_in_threadpool(app.state.predictor.close)

    app = FastAPI(title="Fraud detection API", lifespan=lifespan)

    @app.get("/health")
    def health():
        return {"status": "ok"}

    @app.get("/ready")
    def ready():
        return {"status": "ready", "model_version": app.state.predictor.version}

    @app.get("/model")
    def model():
        predictor = app.state.predictor
        return {"model_version": predictor.version, "features": predictor.features}

    @app.post("/predict")
    def predict(request: PredictionRequest):
        predictor = app.state.predictor
        for index, instance in enumerate(request.instances):
            if set(instance) != set(predictor.features):
                raise HTTPException(422, f"Row {index}: expected features {predictor.features}")
            if not all(math.isfinite(value) for value in instance.values()):
                raise HTTPException(422, f"Row {index}: features must be finite")
        return {"predictions": predictor.predict(request.instances),
                "model_version": predictor.version}

    return app


app = create_app()
