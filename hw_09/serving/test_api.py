import unittest
from fastapi.testclient import TestClient
from serving.app import create_app


class FakePredictor:
    version = "test-version"
    features = ["amount"]
    closed = False

    def predict(self, instances):
        return [float(row["amount"] > 100) for row in instances]

    def close(self):
        self.closed = True


class AcceptanceTests(unittest.TestCase):
    def test_api_contract(self):
        predictor = FakePredictor()
        with TestClient(create_app(lambda: predictor)) as client:
            self.assertEqual(client.get("/health").status_code, 200)
            self.assertEqual(client.get("/model").json()["features"], ["amount"])
            self.assertEqual(client.get("/ready").json()["model_version"], "test-version")
            response = client.post("/predict", json={"instances": [{"amount": 200}, {"amount": 5}]})
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json()["predictions"], [1.0, 0.0])
            for payload in ({"instances": []}, {"instances": [{}]},
                            {"instances": [{"amount": "bad"}]},
                            {"instances": [{"amount": 1, "unexpected": 2}]}):
                self.assertEqual(client.post("/predict", json=payload).status_code, 422)
        self.assertTrue(predictor.closed)
