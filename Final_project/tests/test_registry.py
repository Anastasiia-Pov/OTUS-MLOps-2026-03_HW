from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from src.train import register_candidate


@pytest.mark.parametrize(("aliases", "expected"), [({}, "champion"), ({"champion": "2"}, "challenger")])
def test_training_only_replaces_the_challenger_after_bootstrap(aliases, expected):
    with patch("src.train.mlflow.register_model", return_value=SimpleNamespace(version="3")), \
            patch("src.train.MlflowClient") as factory:
        client = Mock()
        factory.return_value = client
        client.get_registered_model.return_value = SimpleNamespace(aliases=aliases)
        register_candidate({"run_id": "test-run"}, "fraud_detection")
    client.set_registered_model_alias.assert_called_once_with("fraud_detection_model", expected, "3")
