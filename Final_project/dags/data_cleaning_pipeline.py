"""Clean transaction data on a weekly schedule."""

from datetime import timedelta

from airflow import DAG

from dags.final_fraud_support.dataproc import (
    S3, WEEKLY_START, WEEKLY_SCHEDULE, create_cluster, finish, spark_job,
)

RELEASE = "__PROJECT_RELEASE__"  # Replaced by the Airflow publisher.


with DAG(
    "final_fraud_cleaning",
    start_date=WEEKLY_START, schedule=WEEKLY_SCHEDULE,
    catchup=False, max_active_runs=1, is_paused_upon_creation=True,
    default_args={"execution_timeout": timedelta(hours=2)}, tags=["final-project", "etl"],
) as cleaning:
    cluster = create_cluster("clean")
    clean = spark_job("clean_data", [
        "--input", f"{S3}/unprocessed", "--output", f"{S3}/final-project/cleaned_data",
    ], cluster, release=RELEASE)
    cluster >> clean
    finish(cluster, clean)
