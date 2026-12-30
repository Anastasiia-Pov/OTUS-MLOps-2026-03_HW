"""Validate an exported MLflow model bundle before Spark starts."""

import hashlib
import json
import re
from pathlib import Path


def artifact_fingerprint(directory):
    """Hash the files that make up an exported model artifact."""
    root = Path(directory)
    digest = hashlib.sha256()
    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root)
        if not path.is_file():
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
        raise ValueError("The artifact must contain a saved Spark PipelineModel")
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


def inspect_mlflow_artifact(directory):
    import yaml

    root = Path(directory).resolve()
    manifest = root / "MLmodel"
    if not manifest.is_file():
        raise ValueError(f"Expected an exported MLflow Spark artifact at {root}")
    config = yaml.safe_load(manifest.read_text())
    flavors = config.get("flavors", {}) if isinstance(config, dict) else {}
    spark = flavors.get("spark") if isinstance(flavors, dict) else None
    if not isinstance(spark, dict):
        raise ValueError("The registered model has no Spark flavor")
    model_data = spark.get("model_data", "sparkml")
    if not isinstance(model_data, str):
        raise ValueError("Invalid Spark model_data in MLflow manifest")
    pipeline = (root / model_data).resolve()
    if not pipeline.is_relative_to(root):
        raise ValueError("Spark model_data must stay inside the MLflow artifact")
    inspect_native_pipeline(pipeline)


def resolve_model(directory):
    """Return the validated Spark artifact and the registered model metadata."""
    root = Path(directory).resolve()
    manifest = root / "metadata.json"
    if not manifest.is_file():
        raise FileNotFoundError(f"Expected an exported MLflow bundle with metadata.json at {root}")
    metadata = json.loads(manifest.read_text())
    if not isinstance(metadata, dict) or metadata.get("model_format") != "mlflow":
        raise ValueError("The model bundle must use the MLflow format")
    version = metadata.get("model_version")
    name = metadata.get("model_name")
    checksum = metadata.get("model_sha256")
    if (not isinstance(name, str) or not name or not isinstance(version, str)
            or not re.fullmatch(r"[1-9][0-9]*", version)
            or not isinstance(checksum, str) or not re.fullmatch(r"[a-f0-9]{64}", checksum)):
        raise ValueError("The model bundle must contain a registered MLflow version and checksum")

    artifact = root / "spark-model"
    inspect_mlflow_artifact(artifact)
    if artifact_fingerprint(artifact) != checksum:
        raise ValueError(f"Model artifact checksum mismatch in {artifact}")
    return artifact, metadata
