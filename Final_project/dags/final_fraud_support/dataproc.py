"""Shared configuration and Data Proc tasks for the final project."""

from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from airflow.exceptions import AirflowSkipException
from airflow.operators.python import PythonOperator
from airflow.providers.yandex.operators.dataproc import (
    DataprocCreateClusterOperator,
    DataprocCreatePysparkJobOperator,
    DataprocDeleteClusterOperator,
)
from airflow.utils.trigger_rule import TriggerRule

START = datetime(2026, 1, 1, tzinfo=timezone.utc)
WEEKLY_START = datetime(2026, 1, 4, tzinfo=ZoneInfo("Europe/Moscow"))
WEEKLY_SCHEDULE = "0 0 * * 0"
BUCKET = "{{ var.value.S3_BUCKET_NAME }}"
S3 = f"s3a://{BUCKET}"
TRACKING = "{{ var.value.MLFLOW_TRACKING_URI }}"
MODEL = "fraud_detection_model"
AB_TEST_DAG_ID = "final_fraud_ab_test"
CONNECTION = "yc-sa"


class CreateCluster(DataprocCreateClusterOperator):
    template_fields = tuple(dict.fromkeys((*DataprocCreateClusterOperator.template_fields,
        "folder_id", "cluster_name", "subnet_id", "s3_bucket", "zone",
        "service_account_id", "ssh_public_keys", "security_group_ids", "properties")))


class SparkJob(DataprocCreatePysparkJobOperator):
    template_fields = tuple(dict.fromkeys((*DataprocCreatePysparkJobOperator.template_fields,
        "args", "main_python_file_uri", "properties", "jar_file_uris")))


class DeleteCluster(DataprocDeleteClusterOperator):
    def execute(self, context):
        if not self.cluster_id or self.cluster_id == "None":
            raise AirflowSkipException("Cluster creation did not return an ID")
        return super().execute(context)


def create_cluster(kind):
    return CreateCluster(
        task_id="create_cluster",
        connection_id=CONNECTION,
        folder_id="{{ var.value.YC_FOLDER_ID }}",
        cluster_name=f"final-{kind}-" + "{{ ts_nodash | lower | replace('t', '-') }}",
        cluster_image_version="2.1",
        subnet_id="{{ var.value.YC_SUBNET_ID }}",
        service_account_id="{{ var.value.DP_SA_ID }}",
        zone="{{ var.value.YC_ZONE }}",
        ssh_public_keys="{{ var.value.YC_SSH_PUBLIC_KEY }}",
        security_group_ids=["{{ var.value.DP_SECURITY_GROUP_ID }}"],
        s3_bucket=BUCKET,
        services=["HDFS", "YARN", "SPARK"],
        masternode_resource_preset="s3-c2-m8",
        masternode_disk_type="network-ssd",
        masternode_disk_size=50,
        datanode_resource_preset="s3-c4-m16",
        datanode_disk_type="network-ssd",
        datanode_disk_size=50,
        datanode_count=1,
        computenode_count=0,
    )


def release_root(release):
    return f"{S3}/final-project/releases/{release}"


def job_properties(release, extra_environment=None):
    environment = {
        "PYSPARK_PYTHON": "./runtime/run-python",
        "PYSPARK_DRIVER_PYTHON": "./runtime/run-python",
        "AWS_ACCESS_KEY_ID": "{{ var.value.S3_ACCESS_KEY }}",
        "AWS_SECRET_ACCESS_KEY": "{{ var.value.S3_SECRET_KEY }}",
        "MLFLOW_S3_ENDPOINT_URL": "{{ var.value.S3_ENDPOINT_URL }}",
        "MLFLOW_TRACKING_USERNAME": "{{ var.value.get('MLFLOW_TRACKING_USERNAME', '') }}",
        "MLFLOW_TRACKING_PASSWORD": "{{ var.value.get('MLFLOW_TRACKING_PASSWORD', '') }}",
        **(extra_environment or {}),
    }
    return {
        "spark.submit.deployMode": "cluster",
        "spark.yarn.dist.archives": f"{release_root(release)}/spark-runtime.tar.gz#runtime",
        "spark.pyspark.python": "./runtime/run-python",
        "spark.redaction.regex": "(?i)secret|password|token|access[.]?key|AWS_ACCESS_KEY_ID|sasl[.]jaas",
        **{f"spark.yarn.appMasterEnv.{key}": value for key, value in environment.items()},
    }


def spark_job(script, args, cluster, *, release, properties=None):
    return SparkJob(
        task_id=script,
        main_python_file_uri=f"{release_root(release)}/src/{script}.py",
        args=args,
        properties=properties or job_properties(release),
        cluster_id=cluster.output,
        connection_id=CONNECTION,
    )


def fail_run():
    raise RuntimeError("Data Proc cluster creation or Spark job failed")


def finish(cluster, *jobs):
    cleanup = DeleteCluster(
        task_id="delete_cluster",
        cluster_id="{{ ti.xcom_pull(task_ids='create_cluster') or '' }}",
        connection_id=CONNECTION,
        trigger_rule=TriggerRule.ALL_DONE,
        retries=1,
    )
    failure = PythonOperator(
        task_id="propagate_failure",
        python_callable=fail_run,
        trigger_rule=TriggerRule.ONE_FAILED,
    )
    jobs[-1] >> cleanup
    [cluster, *jobs] >> failure
    return cleanup
