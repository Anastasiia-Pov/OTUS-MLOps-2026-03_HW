import json
from pathlib import Path
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient

from serving.api import create_app
from serving.export_model import import_local_model, main
from serving.model_bundle import artifact_fingerprint, resolve_model


@pytest.fixture
def raw_model(tmp_path):
    source = tmp_path / "raw model"
    (source / "metadata").mkdir(parents=True)
    (source / "stages" / "0_TestStage").mkdir(parents=True)
    (source / "metadata" / "part-00000").write_text(json.dumps({
        "class": "org.apache.spark.ml.PipelineModel", "uid": "pipeline-1",
        "sparkVersion": "3.0.3", "paramMap": {"stageUids": ["TestStage"]},
    }))
    (source / "stages" / "0_TestStage" / "data").write_bytes(b"model weights")
    (source / "stages" / "0_TestStage" / "metadata").mkdir()
    (source / "stages" / "0_TestStage" / "metadata" / "part-00000").write_text(json.dumps({
        "class": "org.apache.spark.ml.feature.VectorAssembler", "uid": "TestStage",
        "paramMap": {"inputCols": ["tx_amount"], "outputCol": "features"},
    }))
    (source / ".DS_Store").write_bytes(b"Finder metadata")
    return source


def test_native_model_import_preserves_artifact_and_content_identity(raw_model, tmp_path):
    destination = tmp_path / "bundle"
    metadata = import_local_model(raw_model, destination)
    artifact, model_format, loaded = resolve_model(destination)
    assert model_format == "spark"
    assert metadata == loaded
    assert metadata["spark_version"] == "3.0.3"
    assert metadata["model_version"] == "local-" + artifact_fingerprint(raw_model)[:12]
    assert artifact_fingerprint(artifact) == artifact_fingerprint(raw_model)
    assert not (artifact / ".DS_Store").exists()
    assert (raw_model / ".DS_Store").exists()
    with pytest.raises(FileExistsError):
        import_local_model(raw_model, destination)


def test_fingerprint_ignores_finder_metadata_but_changes_with_weights(raw_model):
    initial = artifact_fingerprint(raw_model)
    (raw_model / ".DS_Store").write_bytes(b"different Finder metadata")
    assert artifact_fingerprint(raw_model) == initial
    (raw_model / "stages" / "0_TestStage" / "data").write_bytes(b"updated weights")
    assert artifact_fingerprint(raw_model) != initial


def test_local_cli_needs_no_mlflow_configuration(raw_model, tmp_path, monkeypatch):
    destination = tmp_path / "output"
    monkeypatch.delenv("MLFLOW_TRACKING_URI", raising=False)
    monkeypatch.setattr("sys.argv", [
        "export_model", "--local-model", str(raw_model), "--output", str(destination),
    ])
    with patch("mlflow.set_tracking_uri") as tracking:
        main()
        tracking.assert_not_called()
    assert (destination / "metadata.json").is_file()


def test_import_rejects_recursive_output_and_invalid_artifact(raw_model, tmp_path):
    with pytest.raises(ValueError, match="outside"):
        import_local_model(raw_model, raw_model / "bundle")
    with pytest.raises(ValueError, match="Expected a Spark PipelineModel"):
        import_local_model(tmp_path, tmp_path.parent / "invalid-bundle")
    with pytest.raises(FileNotFoundError):
        resolve_model(tmp_path / "absent")


def test_model_bundle_format_mismatch_is_rejected(raw_model, tmp_path):
    destination = tmp_path / "bundle"
    metadata = import_local_model(raw_model, destination)
    metadata["model_format"] = "mlflow"
    (destination / "metadata.json").write_text(json.dumps(metadata))
    with pytest.raises(ValueError, match="model_format"):
        resolve_model(destination)


@pytest.mark.parametrize("metadata_path", [
    "metadata/part-00000", "stages/0_TestStage/metadata/part-00000",
])
def test_pretty_printed_spark_metadata_is_rejected_before_java(raw_model, tmp_path, metadata_path):
    path = raw_model / metadata_path
    path.write_text(json.dumps(json.loads(path.read_text()), indent=2))
    destination = tmp_path / "bundle"
    with pytest.raises(ValueError, match="single-line JSON"):
        import_local_model(raw_model, destination)
    assert not destination.exists()


def test_modified_bundle_is_rejected_before_java(raw_model, tmp_path):
    destination = tmp_path / "bundle"
    import_local_model(raw_model, destination)
    (destination / "spark-model" / "stages" / "0_TestStage" / "data").write_bytes(b"changed weights")
    with pytest.raises(ValueError, match="checksum mismatch"):
        resolve_model(destination)


def test_validation_command_reports_success_and_invalid_bundle(raw_model, tmp_path, capsys):
    from serving.validate_model import main as validate

    destination = tmp_path / "bundle"
    import_local_model(raw_model, destination)
    validate([str(destination)])
    assert "Validated fraud_detection_model version local-" in capsys.readouterr().out
    path = destination / "spark-model" / "stages" / "0_TestStage" / "metadata" / "part-00000"
    path.write_text(json.dumps(json.loads(path.read_text()), indent=2))
    with pytest.raises(SystemExit) as error:
        validate([str(destination)])
    assert error.value.code == 1
    assert "single-line JSON" in capsys.readouterr().err


def test_shipped_fraud_model_works_raw_and_packaged(tmp_path, monkeypatch):
    # This is the user's actual Spark 3.0.3 model, checked into the project for CI.
    source = Path(__file__).resolve().parents[1] / "artifacts" / "fraud-model"
    assert source.is_dir(), "The real fraud model must be committed with the serving code"
    destination = tmp_path / "serving-model"
    metadata = import_local_model(source, destination)
    instances = [
        {"tx_amount": 42.5, "tx_time_seconds": 3600, "tx_time_days": 2},
        {"tx_amount": 100000, "tx_time_seconds": 7200, "tx_time_days": 10},
    ]
    responses = []
    for model_dir in [source, destination]:
        monkeypatch.setenv("MODEL_DIR", str(model_dir))
        with TestClient(create_app()) as client:
            assert client.get("/health/ready").status_code == 200
            info = client.get("/model").json()
            assert info["features"] == ["tx_amount", "tx_time_seconds", "tx_time_days"]
            assert info["model_version"] == metadata["model_version"]
            result = client.post("/predict", json={"instances": instances})
            assert result.status_code == 200, result.text
            result = result.json()
            assert len(result["predictions"]) == len(instances)
            assert all(row["prediction"] in [0, 1] and 0 <= row["fraud_probability"] <= 1
                       for row in result["predictions"])
            responses.append(result)
    assert responses[0] == responses[1]
