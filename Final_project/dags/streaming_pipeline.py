"""Run bounded Kafka inference on Data Proc."""

from datetime import timedelta

from airflow import DAG

from dags.final_fraud_support.dataproc import (
    MODEL, S3, START, TRACKING, create_cluster, finish, job_properties, spark_job,
)

RELEASE = "__PROJECT_RELEASE__"  # Replaced by the Airflow publisher.


with DAG(
    "final_fraud_stream", start_date=START, schedule=None, catchup=False,
    max_active_runs=1, is_paused_upon_creation=True,
    default_args={"execution_timeout": timedelta(hours=2)}, tags=["final-project", "streaming"],
) as streaming:
    cluster = create_cluster("stream")
    properties = job_properties(RELEASE, {
        "KAFKA_PASSWORD": "{{ var.value.KAFKA_PASSWORD }}",
        "KAFKA_TRUSTSTORE_PASSWORD": "{{ var.value.KAFKA_TRUSTSTORE_PASSWORD }}",
    })
    properties.update({
        "spark.jars.packages": "org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.2",
        "spark.yarn.dist.files": "{{ var.value.KAFKA_TRUSTSTORE_URI }}#kafka-truststore.jks",
    })
    score = spark_job("stream_inference", [
        "--bootstrap", "{{ var.value.KAFKA_BOOTSTRAP }}",
        "--username", "{{ var.value.KAFKA_USERNAME }}", "--tracking-uri", TRACKING,
        "--truststore", "./kafka-truststore.jks", "--model-name", MODEL,
        "--checkpoint", f"{S3}/final-project/checkpoints/stream/{{{{ ts_nodash }}}}",
        "--duration", "{{ var.value.get('STREAM_DURATION_SECONDS', '900') }}",
    ], cluster, release=RELEASE, properties=properties)
    cluster >> score
    finish(cluster, score)
