import pytest
from fastapi.testclient import TestClient

from serving.api import create_app


class Predictor:
    model_name = "fraud_detection_model"
    model_version = "7"
    features = ["tx_amount", "tx_time_seconds"]

    def __init__(self):
        self.closed = False
        self.available = True

    def healthy(self):
        return self.available

    def predict(self, instances):
        return [{"prediction": 0, "fraud_probability": 0.1} for _ in instances]

    def close(self):
        self.closed = True


@pytest.fixture
def client():
    predictor = Predictor()
    app = create_app(lambda: predictor)
    with TestClient(app) as client:
        yield client, predictor
    assert predictor.closed


def test_model_metadata_health_and_ordered_batch(client):
    http, _ = client
    assert http.get("/health/live").status_code == 200
    assert http.get("/health/ready").json()["model_version"] == "7"
    assert http.get("/model").json()["features"] == Predictor.features
    result = http.post("/predict", json={"instances": [
        {"tx_amount": 10.0, "tx_time_seconds": 1},
        {"tx_amount": 20, "tx_time_seconds": 2.0},
    ]})
    assert result.status_code == 200
    assert result.json() == {
        "model_name": "fraud_detection_model", "model_version": "7",
        "predictions": [{"prediction": 0, "fraud_probability": 0.1}] * 2,
    }


@pytest.mark.parametrize("body", [
    {}, {"instances": []}, {"instances": [{}]},
    {"instances": [{"tx_amount": 1}]},
    {"instances": [{"tx_amount": 1, "tx_time_seconds": 2, "tx_fraud": 1}]},
    {"instances": [{"tx_amount": "1", "tx_time_seconds": 2}]},
    {"instances": [{"tx_amount": True, "tx_time_seconds": 2}]},
    {"instances": [{"tx_amount": None, "tx_time_seconds": 2}]},
    {"instances": [{"tx_amount": 10**400, "tx_time_seconds": 2}]},
    {"instances": [{"tx_amount": 1, "tx_time_seconds": 2}], "unknown": 1},
    {"instances": [{"tx_amount": 1, "tx_time_seconds": 2}] * 1001},
])
def test_invalid_requests_are_rejected(client, body):
    http, _ = client
    assert http.post("/predict", json=body).status_code == 422


def test_nonfinite_json_is_rejected(client):
    http, _ = client
    response = http.post("/predict", content='{"instances":[{"tx_amount":1e999,"tx_time_seconds":2}]}',
                         headers={"Content-Type": "application/json"})
    assert response.status_code == 422


def test_unavailable_spark_and_inference_failure(client):
    http, predictor = client
    predictor.available = False
    assert http.get("/health/ready").status_code == 503
    assert http.get("/health/live").status_code == 200

    def fail(_):
        raise RuntimeError("private internal detail")

    predictor.predict = fail
    response = http.post("/predict", json={"instances": [{"tx_amount": 1, "tx_time_seconds": 2}]})
    assert response.status_code == 503
    assert "private internal detail" not in response.text


def test_missing_model_fails_startup():
    def fail():
        raise FileNotFoundError("Missing model")

    with pytest.raises(FileNotFoundError), TestClient(create_app(fail)):
        pass
