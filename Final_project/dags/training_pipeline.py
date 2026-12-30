"""Train a model and start comparison after the training cluster is released."""

from datetime import timedelta

from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

from dags.final_fraud_support.dataproc import (
    AB_TEST_DAG_ID, S3, TRACKING, WEEKLY_START, WEEKLY_SCHEDULE, create_cluster, finish, spark_job,
)

RELEASE = "__PROJECT_RELEASE__"  # Replaced by the Airflow publisher.


with DAG(
    "final_fraud_training", start_date=WEEKLY_START, schedule=WEEKLY_SCHEDULE,
    catchup=False, max_active_runs=1, is_paused_upon_creation=True,
    default_args={"execution_timeout": timedelta(hours=2)}, tags=["final-project", "mlops"],
) as training:
    cluster = create_cluster("train")
    train = spark_job("train", [
        "--input", f"{S3}/input_data", "--output", f"{S3}/final-project/models",
        "--tracking-uri", TRACKING, "--sample-size",
        "{{ var.value.get('TRAIN_SAMPLE_SIZE', '100000') }}", "--auto-register",
    ], cluster, release=RELEASE)
    cluster >> train
    cleanup = finish(cluster, train)
    trigger_comparison = TriggerDagRunOperator(
        task_id="trigger_ab_test",
        trigger_dag_id=AB_TEST_DAG_ID,
        trigger_run_id="training__{{ run_id }}",
        logical_date="{{ dag_run.logical_date.isoformat() }}",
        wait_for_completion=True,
        poke_interval=60,
        execution_timeout=timedelta(hours=4),
    )
    [train, cleanup] >> trigger_comparison
