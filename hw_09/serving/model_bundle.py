"""Identify native Spark pipelines, MLflow artifacts, and packaged model bundles."""

import hashlib
import json
from pathlib import Path


def ignored_artifact_path(path):
    return any(part in {".DS_Store", "__MACOSX"} or part.startswith("._") for part in path.parts)


def artifact_fingerprint(directory):
    """Version local models by their content, ignoring macOS Finder metadata."""
    root = Path(directory)
    digest = hashlib.sha256()
    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root)
        if not path.is_file() or ignored_artifact_path(relative):
            continue
        name = relative.as_posix().encode()
        digest.update(len(name).to_bytes(8, "big"))
        digest.update(name)
        digest.update(path.stat().st_size.to_bytes(8, "big"))
        with path.open("rb") as source:
            for block in iter(lambda: source.read(1024 * 1024), b""):
                digest.update(block)
    return digest.hexdigest()


def read_spark_metadata(directory):
    """Spark's text reader expects one JSON record on the first line."""
    directory = Path(directory)
    parts = sorted(path for path in directory.glob("part-*") if path.is_file())
    if len(parts) != 1:
        raise ValueError(f"Expected exactly one Spark metadata part file in {directory}")
    path = parts[0]
    text = path.read_text()
    if len(text.splitlines()) != 1:
        raise ValueError(
            f"Spark metadata must be a single-line JSON object: {path}. "
            "Do not pretty-print Spark part files; rebuild the bundle from the original model."
        )
    try:
        metadata = json.loads(text)
    except json.JSONDecodeError as error:
        raise ValueError(f"Invalid Spark metadata JSON in {path}: {error.msg}") from error
    if not isinstance(metadata, dict) or not isinstance(metadata.get("class"), str):
        raise ValueError(f"Spark metadata must be an object with a class field: {path}")
    return metadata


def inspect_native_pipeline(directory):
    root = Path(directory)
    metadata = read_spark_metadata(root / "metadata")
    if metadata["class"] != "org.apache.spark.ml.PipelineModel":
        raise ValueError("The local model must be a saved Spark PipelineModel")
    stages = metadata.get("paramMap", {}).get("stageUids")
    if not isinstance(stages, list) or not stages:
        raise ValueError("The Spark pipeline has no stages")
    for index, uid in enumerate(stages):
        stage = root / "stages" / f"{index}_{uid}"
        stage_metadata = read_spark_metadata(stage / "metadata")
        if stage_metadata.get("uid") != uid:
            raise ValueError(f"Spark stage UID does not match the pipeline manifest: {stage}")
        if stage_metadata["class"] == "org.apache.spark.ml.PipelineModel":
            inspect_native_pipeline(stage)
    return metadata


def inspect_artifact(directory):
    root = Path(directory)
    if not root.is_dir():
        raise FileNotFoundError(f"Model directory does not exist: {root}")
    if (root / "MLmodel").is_file():
        import yaml

        config = yaml.safe_load((root / "MLmodel").read_text())
        spark = config.get("flavors", {}).get("spark")
        if spark is None:
            raise ValueError("The local MLflow artifact has no Spark flavor")
        inspect_native_pipeline(root / spark.get("model_data", "sparkml"))
        return "mlflow", {"spark_version": spark.get("pyspark_version")}

    metadata_files = sorted((root / "metadata").glob("part-*"))
    if len(metadata_files) != 1 or not (root / "stages").is_dir():
        raise ValueError(
            f"Expected a Spark PipelineModel (metadata/ and stages/) or MLflow "
            f"Spark artifact (MLmodel) at {root}"
        )
    metadata = inspect_native_pipeline(root)
    return "spark", {"spark_version": metadata.get("sparkVersion"), "pipeline_uid": metadata.get("uid")}


def local_metadata(directory, model_name="fraud_detection_model"):
    model_format, details = inspect_artifact(directory)
    fingerprint = artifact_fingerprint(directory)
    return {
        "model_name": model_name,
        "model_version": f"local-{fingerprint[:12]}",
        "model_format": model_format,
        "model_sha256": fingerprint,
        "source_kind": "local",
        **details,
    }


def resolve_model(directory):
    """Return the artifact path, format, and metadata for any supported layout."""
    root = Path(directory).expanduser().resolve()
    if not root.is_dir():
        raise FileNotFoundError(f"Model directory does not exist: {root}")
    if (root / "metadata.json").is_file():
        metadata = json.loads((root / "metadata.json").read_text())
        artifact = root / "spark-model"
        model_format, _details = inspect_artifact(artifact)
        if metadata.get("model_format", model_format) != model_format:
            raise ValueError("Bundle model_format does not match the saved artifact")
        expected_hash = metadata.get("model_sha256")
        if expected_hash and artifact_fingerprint(artifact) != expected_hash:
            raise ValueError(
                f"Model artifact checksum mismatch in {artifact}. "
                "The bundle changed after packaging; rebuild it from the original model."
            )
        return artifact, model_format, metadata
    metadata = local_metadata(root)
    return root, metadata["model_format"], metadata
