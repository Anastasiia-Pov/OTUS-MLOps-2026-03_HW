from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from serving.export_model import export_model


def test_export_resolves_alias_to_immutable_version(tmp_path):
    source = tmp_path / "download"
    source.mkdir()
    (source / "MLmodel").write_text("flavors:\n  spark:\n    model_data: sparkml\n")
    (source / "weights").write_text("test artifact")
    version = SimpleNamespace(version="17", run_id="run-123")
    destination = tmp_path / "bundle"
    with patch("mlflow.tracking.MlflowClient") as client, \
            patch("mlflow.set_tracking_uri"), \
            patch("mlflow.artifacts.download_artifacts", return_value=str(source)) as download:
        client.return_value.get_model_version_by_alias.return_value = version
        export_model("http://test", "fraud", "champion", None, destination)
        client.return_value.get_model_version_by_alias.assert_called_once_with("fraud", "champion")
        assert download.call_args.kwargs["artifact_uri"] == "models:/fraud/17"
    import json

    metadata = json.loads((destination / "metadata.json").read_text())
    assert metadata["model_version"] == "17"
    assert (destination / "spark-model" / "weights").read_text() == "test artifact"
    with pytest.raises(FileExistsError):
        export_model("http://test", "fraud", "champion", None, destination)


def test_wrong_model_flavor_leaves_no_partial_bundle(tmp_path):
    source = tmp_path / "download"
    source.mkdir()
    (source / "MLmodel").write_text("flavors:\n  sklearn: {}\n")
    destination = tmp_path / "bundle"
    with patch("mlflow.tracking.MlflowClient"), patch("mlflow.set_tracking_uri"), \
            patch("mlflow.artifacts.download_artifacts", return_value=str(source)), \
            pytest.raises(ValueError, match="Spark flavor"):
        export_model("http://test", "fraud", "champion", None, destination)
    assert not destination.exists()
