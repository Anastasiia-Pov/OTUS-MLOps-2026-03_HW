"""Export an immutable Spark model version from the Yandex Cloud MLflow registry."""

import argparse
import json
import os
import shutil
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit

from serving.model_bundle import artifact_fingerprint, inspect_mlflow_artifact


def export_model(tracking_uri, model_name, alias, version, output):
    import mlflow
    from mlflow.tracking import MlflowClient

    tracking = urlsplit(tracking_uri)
    if tracking.scheme not in {"http", "https"} or not tracking.hostname:
        raise ValueError("MLflow tracking URI must be an HTTP(S) server")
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
        inspect_mlflow_artifact(artifact)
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
            "model_sha256": artifact_fingerprint(bundle / "spark-model"),
            "exported_at": datetime.now(timezone.utc).isoformat(),
        }, indent=2) + "\n")
        bundle.rename(root)
    print(f"Exported {uri} to {root}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tracking-uri", default=os.getenv("MLFLOW_TRACKING_URI"))
    parser.add_argument("--model-name", default="fraud_detection_model")
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument("--alias", default="champion")
    selection.add_argument("--version")
    parser.add_argument("--output", default="serving/model")
    args = parser.parse_args()
    if not args.tracking_uri:
        parser.error("Set MLFLOW_TRACKING_URI or pass --tracking-uri")
    export_model(args.tracking_uri, args.model_name, args.alias, args.version, args.output)


if __name__ == "__main__":
    main()
