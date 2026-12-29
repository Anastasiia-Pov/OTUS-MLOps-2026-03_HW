from datetime import datetime, timedelta, timezone

import requests
from airflow import DAG
from airflow.operators.python import PythonOperator


def retrain():
    response = requests.post("http://trainer.fraud-api.svc:8000/train", timeout=(10, 1500))
    response.raise_for_status()
    return response.json()


with DAG(
    dag_id="hw10_daily_fraud",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule="0 3 * * *",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
) as dag:
    PythonOperator(task_id="fit_and_log", python_callable=retrain,
                   execution_timeout=timedelta(minutes=27), retries=1,
                   retry_delay=timedelta(minutes=5))
