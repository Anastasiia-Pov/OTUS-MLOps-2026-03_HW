"""Run with: uvicorn serving.api:app --host 0.0.0.0 --port 8000 --workers 1."""

import logging
import time
import math
import os
from pathlib import Path
from contextlib import asynccontextmanager
from typing import Annotated

from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from pydantic import BaseModel, ConfigDict, Field, StrictFloat, StrictInt, field_validator

requests_total = Counter("fraud_requests", "Prediction calls", ["status"])
latency = Histogram("fraud_duration_seconds", "Prediction latency")
predicted = Counter("fraud_predictions", "Scored transactions", ["label"])

logger = logging.getLogger(__name__)
Number = StrictInt | StrictFloat


class PredictionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    instances: Annotated[list[dict[str, Number]], Field(min_length=1, max_length=1000)]

    @field_validator("instances")
    @classmethod
    def finite_values(cls, instances):
        try:
            valid = all(math.isfinite(value) for row in instances for value in row.values())
        except OverflowError:
            valid = False
        if not valid:
            raise ValueError("All features must be finite numbers")
        return instances


class Prediction(BaseModel):
    prediction: int = Field(ge=0, le=1)
    fraud_probability: float = Field(ge=0, le=1)


class PredictionResponse(BaseModel):
    model_name: str
    model_version: str
    predictions: list[Prediction]


def create_app(predictor_factory=None):
    """Inject a factory in tests; production always loads the packaged Spark model."""
    @asynccontextmanager
    async def lifespan(app):
        if predictor_factory is None:
            from serving.predictor import SparkPredictor

            serving_dir = Path(__file__).resolve().parent
            default_model = serving_dir / "model"
            if not default_model.is_dir():
                default_model = serving_dir / "artifacts" / "fraud-model"
            predictor = SparkPredictor(os.getenv("MODEL_DIR", str(default_model)))
        else:
            predictor = predictor_factory()
        app.state.predictor = predictor
        try:
            yield
        finally:
            app.state.predictor = None
            predictor.close()

    app = FastAPI(title="Fraud detection API", version="1.0.0", lifespan=lifespan)

    @app.exception_handler(RequestValidationError)
    async def invalid_request(_request, error):
        # Do not echo NaN/Infinity (invalid JSON) or entire submitted batches.
        return JSONResponse(status_code=422, content={"detail": [
            {"loc": list(item["loc"]), "msg": item["msg"], "type": item["type"]}
            for item in error.errors()
        ]})

    def loaded_predictor(request):
        predictor = getattr(request.app.state, "predictor", None)
        if predictor is None:
            raise HTTPException(status_code=503, detail="Model is not ready")
        return predictor

    @app.get("/metrics", include_in_schema=False)
    def metrics():
        return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})

    @app.middleware("http")
    async def observe(request, call_next):
        if request.url.path != "/predict":
            return await call_next(request)
        started = time.monotonic()
        status = 500
        try:
            response = await call_next(request)
            status = response.status_code
            return response
        finally:
            latency.observe(time.monotonic() - started)
            requests_total.labels(str(status)).inc()

    @app.get("/health/live")
    def live():
        return {"status": "alive"}

    @app.get("/health/ready")
    def ready(request: Request):
        predictor = loaded_predictor(request)
        if not predictor.healthy():
            raise HTTPException(status_code=503, detail="Spark is unavailable")
        return {"status": "ready", "model_version": predictor.model_version}

    @app.get("/model")
    def model_info(request: Request):
        predictor = loaded_predictor(request)
        return {
            "model_name": predictor.model_name,
            "model_version": predictor.model_version,
            "features": predictor.features,
            "max_batch_size": 1000,
        }

    @app.post("/predict", response_model=PredictionResponse)
    def predict(payload: PredictionRequest, request: Request):
        predictor = loaded_predictor(request)
        expected = set(predictor.features)
        for index, row in enumerate(payload.instances):
            if set(row) != expected:
                raise HTTPException(status_code=422, detail={
                    "row": index,
                    "missing_features": sorted(expected - set(row)),
                    "unexpected_features": sorted(set(row) - expected),
                })
        try:
            predictions = predictor.predict(payload.instances)
        except Exception:
            logger.exception("Model inference failed")
            raise HTTPException(status_code=503, detail="Model inference failed") from None
        for item in predictions:
            predicted.labels(str(item["prediction"])).inc()
        return PredictionResponse(
            model_name=predictor.model_name,
            model_version=predictor.model_version,
            predictions=predictions,
        )

    return app


app = create_app()
