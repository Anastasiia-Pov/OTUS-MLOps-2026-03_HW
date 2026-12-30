"""Compare the newly trained model with the current champion."""

from datetime import timedelta

from airflow import DAG

from dags.final_fraud_support.dataproc import (
    AB_TEST_DAG_ID, MODEL, S3, TRACKING, WEEKLY_START, create_cluster, finish, spark_job,
)

RELEASE = "__PROJECT_RELEASE__"  # Replaced by the Airflow publisher.


with DAG(
    AB_TEST_DAG_ID, start_date=WEEKLY_START, schedule=None,
    catchup=False, max_active_runs=1, is_paused_upon_creation=False,
    default_args={"execution_timeout": timedelta(hours=2)}, tags=["final-project", "mlops", "validation"],
) as comparison:
    cluster = create_cluster("ab-test")
    compare = spark_job("ab_test", [
        "--input", f"{S3}/validation_data", "--tracking-uri", TRACKING,
        "--model-name", MODEL, "--sample-size",
        "{{ var.value.get('AB_TEST_SAMPLE_SIZE', '100000') }}",
        "--use-all-files", "--sample-fraction", "1", "--sample-seed", "42",
        "--bootstrap-iterations", "1000",
        "{{ '--auto-promote' if var.value.get('AB_TEST_AUTO_PROMOTE', 'false') | lower == 'true' else '--report-only' }}",
    ], cluster, release=RELEASE)
    cluster >> compare
    finish(cluster, compare)
