"""Clean new Parquet datasets using the ETL rules from hw_05."""

import argparse
import logging
import os

from pyspark.sql import SparkSession, functions as F


LOGGER = logging.getLogger(__name__)
INTEGER_COLUMNS = (
    "transaction_id", "customer_id", "terminal_id", "tx_time_seconds",
    "tx_time_days", "tx_fraud", "tx_fraud_scenario",
)


def clean_transactions(frame):
    if "tranaction_id" in frame.columns and "transaction_id" not in frame.columns:
        frame = frame.withColumnRenamed("tranaction_id", "transaction_id")

    types = dict(frame.dtypes)
    if types.get("tx_datetime") == "string":
        normalized = F.regexp_replace("tx_datetime", " 24:00:00$", " 00:00:00")
        frame = frame.withColumn("tx_datetime", F.to_timestamp(normalized, "yyyy-MM-dd HH:mm:ss"))
    if types.get("terminal_id") == "string":
        frame = frame.withColumn(
            "terminal_id",
            F.when(F.col("terminal_id") == "Err", F.lit(-1)).otherwise(F.col("terminal_id")),
        )

    for name in INTEGER_COLUMNS:
        if name in frame.columns:
            frame = frame.withColumn(name, F.col(name).cast("int"))
    if "tx_amount" in frame.columns:
        frame = frame.withColumn("tx_amount", F.col("tx_amount").cast("double"))
    return frame


def process(spark, source, destination):
    source, destination = source.rstrip("/"), destination.rstrip("/")
    if source == destination or destination.startswith(source + "/") or source.startswith(destination + "/"):
        raise ValueError("Input and output must use separate locations")

    path = spark._jvm.org.apache.hadoop.fs.Path
    config = spark._jsc.hadoopConfiguration()
    raw = path(source)
    raw_store = raw.getFileSystem(config)
    output_store = path(destination).getFileSystem(config)
    if not raw_store.exists(raw):
        raise FileNotFoundError(f"Missing input directory: {source}")

    for item in raw_store.globStatus(path(f"{source}/*.parquet")) or ():
        name = item.getPath().getName()
        output = f"{destination}/{name}"
        if output_store.exists(path(f"{output}/_SUCCESS")):
            LOGGER.info("Already processed: %s", name)
            continue

        frame = clean_transactions(spark.read.parquet(item.getPath().toString()))
        if {"tx_fraud", "tx_fraud_scenario"} <= set(frame.columns):
            inconsistent = frame.where((F.col("tx_fraud") == 0) & (F.col("tx_fraud_scenario") != 0))
            count = inconsistent.count()
            if count:
                LOGGER.warning("%s: %d inconsistent fraud labels", name, count)
        frame.write.mode("overwrite").option("compression", "snappy").parquet(output)
        LOGGER.info("Cleaned: %s", name)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)

    if any(not uri.startswith("s3a://") for uri in (args.input, args.output)):
        parser.error("--input and --output must be s3a:// URIs in Object Storage")
    spark = (
        SparkSession.builder.appName("FraudDataCleaning")
        .config("spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs", "true")
        .config("spark.hadoop.fs.s3a.endpoint", os.environ["MLFLOW_S3_ENDPOINT_URL"])
        .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "true")
        .getOrCreate()
    )
    try:
        process(spark, args.input, args.output)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
