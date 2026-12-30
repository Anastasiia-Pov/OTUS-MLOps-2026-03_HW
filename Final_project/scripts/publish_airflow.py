"""Publish release artifacts, shared Airflow utilities and the four project DAGs."""

import argparse
import os
from pathlib import Path
import re

import boto3

PROJECT = Path(__file__).resolve().parents[1]
JOBS = ("clean_data.py", "train.py", "ab_test.py", "stream_inference.py", "replay.py", "measure_lag.py")
DAG_FILES = (
    "ab_test_pipeline.py",
    "data_cleaning_pipeline.py",
    "streaming_pipeline.py",
    "training_pipeline.py",
)
SUPPORT_FILES = ("final_fraud_support/__init__.py", "final_fraud_support/dataproc.py")
LEGACY_DAG = "fraud_project.py"


def publish(client, bucket, release, runtime):
    dag_sources = {}
    for name in (*SUPPORT_FILES, *DAG_FILES):
        source = (PROJECT / "dags" / name).read_text(encoding="utf-8")
        source = source.replace("__PROJECT_RELEASE__", release)
        compile(source, name, "exec")
        dag_sources[name] = source.encode("utf-8")

    prefix = f"final-project/releases/{release}"
    for name in JOBS:
        client.upload_file(str(PROJECT / "src" / name), bucket, f"{prefix}/src/{name}")
    client.upload_file(str(runtime), bucket, f"{prefix}/spark-runtime.tar.gz")

    def upload_dag(name, body):
        client.put_object(Bucket=bucket, Key=f"dags/{name}", Body=body, ContentType="text/x-python")

    for name in SUPPORT_FILES:
        upload_dag(name, dag_sources[name])
    # Some code synchronizers retain deleted files. Replace the legacy definitions
    # before uploading entry points that reuse the same DAG IDs.
    upload_dag(LEGACY_DAG, b'"""Replaced by the separate final project pipeline files."""\n')
    for name in DAG_FILES:
        upload_dag(name, dag_sources[name])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release", required=True, help="Git commit SHA, optionally with a run suffix")
    parser.add_argument("--runtime", required=True, type=Path)
    args = parser.parse_args()
    if not re.fullmatch(r"[a-f0-9]{40}(?:-[0-9]+-[0-9]+)?", args.release):
        parser.error("Use a full commit SHA or SHA-run-id-run-attempt")
    if not args.runtime.is_file():
        parser.error("Missing Data Proc runtime archive")

    bucket = os.environ["FINAL_S3_BUCKET"]
    client = boto3.client(
        "s3", endpoint_url=os.environ.get("S3_ENDPOINT_URL", "https://storage.yandexcloud.net"),
        region_name="ru-central1",
    )
    publish(client, bucket, args.release, args.runtime)
    print(f"Published final project {args.release} to {bucket}")


if __name__ == "__main__":
    main()
