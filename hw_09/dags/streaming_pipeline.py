"""Run a bounded Spark streaming experiment on a temporary Data Proc cluster."""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.providers.yandex.operators.dataproc import (
    DataprocCreateClusterOperator, DataprocCreatePysparkJobOperator, DataprocDeleteClusterOperator,
)
from airflow.utils.trigger_rule import TriggerRule


class StreamingCreateClusterOperator(DataprocCreateClusterOperator):
    template_fields = (*DataprocCreateClusterOperator.template_fields, 'cluster_name')


class StreamingCreatePysparkJobOperator(DataprocCreatePysparkJobOperator):
    template_fields = (*DataprocCreatePysparkJobOperator.template_fields, 'args')


def v(name, default=None):
    return Variable.get(name, default_var=default)


bucket = v('S3_BUCKET_NAME')
kafka_jars = Variable.get(
    'SPARK_KAFKA_JAR_URIS',
    default_var=[
        f's3a://{bucket}/jars/spark-kafka-3.0.3/{filename}'
        for filename in (
            'spark-sql-kafka-0-10_2.12-3.0.3.jar',
            'spark-token-provider-kafka-0-10_2.12-3.0.3.jar',
            'kafka-clients-2.4.1.jar',
            'commons-pool2-2.6.2.jar',
            'zstd-jni-1.4.4-3.jar',
            'lz4-java-1.7.1.jar',
            'slf4j-api-1.7.30.jar',
            'unused-1.0.0.jar',
            'snappy-java-1.1.8.2.jar',
        )
    ],
    deserialize_json=True,
)
kafka_package = {} if kafka_jars else {
    'spark.jars.packages': v('SPARK_KAFKA_PACKAGE', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.0.3'),
}
with DAG('streaming_inference_pipeline', start_date=datetime(2025, 1, 1), schedule_interval=None,
         catchup=False, max_active_runs=1, default_args={'retries': 0, 'execution_timeout': timedelta(hours=2)},
         tags=['mlops', 'streaming']) as dag:
    create = StreamingCreateClusterOperator(
        task_id='create_cluster', folder_id=v('YC_FOLDER_ID'),
        cluster_name='stream-{{ ts_nodash | lower | replace("t", "-") }}',
        cluster_description='Temporary Spark streaming cluster', subnet_id=v('YC_SUBNET_ID'),
        s3_bucket=bucket, service_account_id=v('DP_SA_ID'), ssh_public_keys=v('YC_SSH_PUBLIC_KEY'),
        security_group_ids=[v('DP_SECURITY_GROUP_ID')], zone=v('YC_ZONE'), cluster_image_version='2.0',
        masternode_resource_preset='s3-c2-m8', masternode_disk_type='network-ssd', masternode_disk_size=50,
        datanode_resource_preset='s3-c4-m16', datanode_disk_type='network-ssd', datanode_disk_size=50,
        datanode_count=1, computenode_count=0, services=['YARN', 'SPARK', 'HDFS', 'MAPREDUCE'],
        properties={
            'yarn:yarn.log-aggregation-enable': 'true',
            'yarn:yarn.nodemanager.remote-app-log-dir': f's3a://{bucket}/yarn-logs/',
            'yarn:yarn.log-aggregation.retain-seconds': '-1',
        },
        connection_id='yc-sa')
    job = StreamingCreatePysparkJobOperator(
        task_id='stream_inference', connection_id='yc-sa',
        main_python_file_uri=f's3a://{bucket}/src/stream_inference.py',
        jar_file_uris=kafka_jars,
        args=['--bootstrap', v('KAFKA_BOOTSTRAP'), '--username', v('KAFKA_USERNAME'),
              '--tracking-uri', v('MLFLOW_TRACKING_URI'), '--truststore', './kafka-truststore.jks',
              '--checkpoint', f's3a://{bucket}/checkpoints/stream/{{{{ ts_nodash }}}}',
              '--duration', v('STREAM_DURATION_SECONDS', '900'),
              '--model-name', v('STREAM_MODEL_NAME', 'fraud_detection_model')],
        properties={'spark.submit.deployMode': 'cluster',
            'spark.yarn.dist.files': v('KAFKA_TRUSTSTORE_URI') + '#kafka-truststore.jks',
            'spark.yarn.dist.archives': f's3a://{bucket}/venvs/venv.tar.gz#.venv',
            'spark.yarn.appMasterEnv.PYSPARK_PYTHON': './.venv/bin/python3',
            'spark.yarn.appMasterEnv.PYSPARK_DRIVER_PYTHON': './.venv/bin/python3',
            'spark.executorEnv.PYSPARK_PYTHON': './.venv/bin/python3',
            'spark.yarn.appMasterEnv.KAFKA_PASSWORD': v('KAFKA_PASSWORD'),
            'spark.yarn.appMasterEnv.KAFKA_TRUSTSTORE_PASSWORD': v('KAFKA_TRUSTSTORE_PASSWORD'),
            'spark.yarn.appMasterEnv.AWS_ACCESS_KEY_ID': v('S3_ACCESS_KEY'),
            'spark.yarn.appMasterEnv.AWS_SECRET_ACCESS_KEY': v('S3_SECRET_KEY'),
            'spark.yarn.appMasterEnv.MLFLOW_S3_ENDPOINT_URL': v('S3_ENDPOINT_URL'),
            **kafka_package})
    delete = DataprocDeleteClusterOperator(task_id='delete_cluster', connection_id='yc-sa',
                                          trigger_rule=TriggerRule.ALL_DONE)
    def fail_run():
        raise RuntimeError('Cluster creation or streaming job failed; cleanup was attempted')

    failure = PythonOperator(task_id='propagate_failure', python_callable=fail_run,
                             trigger_rule=TriggerRule.ONE_FAILED)
    create >> job >> delete
    [create, job] >> failure


