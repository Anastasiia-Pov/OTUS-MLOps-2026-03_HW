"""Package a local Spark model or export a fixed version from MLflow."""

import argparse
import json
import os
import shutil
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from serving.model_bundle import local_metadata


def import_local_model(source, output, model_name="fraud_detection_model"):
    """Copy a native Spark/MLflow artifact into a self-contained serving bundle."""
    source = Path(source).expanduser().resolve()
    root = Path(output).expanduser().resolve()
    if root.exists():
        raise FileExistsError(f"Output already exists: {root}; choose a new directory")
    if root.is_relative_to(source):
        raise ValueError("The output must be outside the source model directory")
    metadata = local_metadata(source, model_name)
    root.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="model-import-", dir=root.parent) as temp:
        bundle = Path(temp) / "bundle"
        bundle.mkdir()
        shutil.copytree(
            source, bundle / "spark-model",
            ignore=shutil.ignore_patterns(".DS_Store", "._*", "__MACOSX"),
        )
        metadata["exported_at"] = datetime.now(timezone.utc).isoformat()
        (bundle / "metadata.json").write_text(json.dumps(metadata, indent=2) + "\n")
        bundle.rename(root)
    print(f"Packaged {metadata['model_version']} ({metadata['model_format']}) at {root}")
    return metadata


def export_model(tracking_uri, model_name, alias, version, output):
    import mlflow
    from mlflow.tracking import MlflowClient

    root = Path(output).resolve()
    if root.exists():
        raise FileExistsError(f"Output already exists: {root}; choose a new directory")
    mlflow.set_tracking_uri(tracking_uri)
    client = MlflowClient()
    model = (
        client.get_model_version(model_name, str(version)) if version
        else client.get_model_version_by_alias(model_name, alias)
    )
    uri = f"models:/{model_name}/{model.version}"
    root.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="model-export-", dir=root.parent) as temp:
        downloads = Path(temp) / "downloads"
        downloads.mkdir()
        artifact = Path(mlflow.artifacts.download_artifacts(artifact_uri=uri, dst_path=str(downloads)))
        import yaml

        config = yaml.safe_load((artifact / "MLmodel").read_text())
        if "spark" not in config.get("flavors", {}):
            raise ValueError("The registered model has no Spark flavor")
        bundle = Path(temp) / "bundle"
        bundle.mkdir()
        shutil.copytree(artifact, bundle / "spark-model")
        (bundle / "metadata.json").write_text(json.dumps({
            "model_name": model_name,
            "model_version": str(model.version),
            "model_uri": uri,
            "run_id": model.run_id,
            "model_format": "mlflow",
            "source_kind": "mlflow",
            "exported_at": datetime.now(timezone.utc).isoformat(),
        }, indent=2) + "\n")
        bundle.rename(root)
    print(f"Exported {uri} to {root}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--local-model", help="Local saved Spark PipelineModel or MLflow Spark artifact")
    parser.add_argument("--tracking-uri", default=os.getenv("MLFLOW_TRACKING_URI"))
    parser.add_argument("--model-name", default="fraud_detection_model")
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument("--alias", default="champion")
    selection.add_argument("--version")
    parser.add_argument("--output", default="serving/model")
    args = parser.parse_args()
    if args.local_model:
        if args.version:
            parser.error("--version is for MLflow; local models get a content-based version")
        import_local_model(args.local_model, args.output, args.model_name)
        return
    if not args.tracking_uri:
        parser.error("Set MLFLOW_TRACKING_URI or pass --tracking-uri")
    export_model(args.tracking_uri, args.model_name, args.alias, args.version, args.output)


if __name__ == "__main__":
    main()
