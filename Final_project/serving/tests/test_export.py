import json
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from serving.export_model import export_model
from serving.model_bundle import resolve_model


def test_export_resolves_alias_to_immutable_version(tmp_path):
    source = tmp_path / "download"
    source.mkdir()
    (source / "MLmodel").write_text("flavors:\n  spark:\n    model_data: sparkml\n")
    pipeline_metadata = source / "sparkml/metadata"
    stage_metadata = source / "sparkml/stages/0_test/metadata"
    pipeline_metadata.mkdir(parents=True)
    stage_metadata.mkdir(parents=True)
    (pipeline_metadata / "part-00000").write_text(json.dumps({
        "class": "org.apache.spark.ml.PipelineModel", "paramMap": {"stageUids": ["test"]},
    }))
    (stage_metadata / "part-00000").write_text(json.dumps({
        "class": "org.apache.spark.ml.feature.VectorAssembler", "uid": "test",
    }))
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
    artifact, metadata = resolve_model(destination)
    assert metadata["model_version"] == "17"
    assert (artifact / "weights").read_text() == "test artifact"
    with pytest.raises(FileExistsError):
        export_model("http://test", "fraud", "champion", None, destination)
    (artifact / "weights").write_text("changed after export")
    with pytest.raises(ValueError, match="checksum mismatch"):
        resolve_model(destination)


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
