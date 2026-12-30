"""Measure Managed Kafka lag against Spark checkpoints in Yandex Object Storage."""

import argparse
import json
import os
import time
from urllib.parse import urlsplit


def checkpoint_offsets(client, bucket, prefix, topic):
    """Read the latest committed microbatch's offsets for the requested topic."""
    commits = f"{prefix}/commits/"
    batches = (
        key
        for page in client.get_paginator("list_objects_v2").paginate(
            Bucket=bucket, Prefix=commits, Delimiter="/",
        )
        for item in page.get("Contents", [])
        if (key := item["Key"][len(commits):]).isdigit()
    )
    batch = max(batches, key=int, default=None)
    if batch is None:
        return None

    response = client.get_object(Bucket=bucket, Key=f"{prefix}/offsets/{batch}")
    with response["Body"] as stream:
        lines = stream.read().decode("utf-8").splitlines()
    offsets = json.loads(lines[-1]).get(topic, {})
    if not offsets:
        raise ValueError("Topic offsets not found in checkpoint; verify source and path")
    return int(batch), offsets


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("bootstrap", "username", "ca-file", "topic", "checkpoint-offsets"):
        parser.add_argument("--" + name, required=True)
    parser.add_argument("--interval", type=float, default=10)
    parser.add_argument("--samples", type=int, default=30)
    args = parser.parse_args()
    if args.interval <= 0 or args.samples <= 0:
        parser.error("interval and samples must be positive")

    uri = urlsplit(args.checkpoint_offsets)
    key = uri.path.strip("/")
    if uri.scheme not in {"s3", "s3a"} or not uri.netloc or not key.endswith("/offsets"):
        parser.error("--checkpoint-offsets must point to s3://bucket/checkpoint/offsets")
    prefix = key.rsplit("/", 1)[0]

    import boto3
    from kafka import KafkaConsumer, TopicPartition

    storage = boto3.client(
        "s3", region_name="ru-central1",
        endpoint_url=os.environ.get("S3_ENDPOINT_URL", "https://storage.yandexcloud.net"),
    )
    consumer = KafkaConsumer(
        bootstrap_servers=args.bootstrap.split(","), security_protocol="SASL_SSL",
        sasl_mechanism="SCRAM-SHA-512", sasl_plain_username=args.username,
        sasl_plain_password=os.environ["KAFKA_PASSWORD"], ssl_cafile=args.ca_file,
    )
    try:
        for index in range(args.samples):
            checkpoint = checkpoint_offsets(storage, uri.netloc, prefix, args.topic)
            if checkpoint is None:
                print(json.dumps({"status": "waiting_for_checkpoint"}), flush=True)
            else:
                batch, offsets = checkpoint
                partitions = [TopicPartition(args.topic, int(partition)) for partition in offsets]
                ends = consumer.end_offsets(partitions)
                lag = sum(max(0, ends[part] - offsets[str(part.partition)]) for part in partitions)
                print(json.dumps({
                    "time": time.time(), "batch": batch, "lag_upper_bound": lag,
                    "broker_end": sum(ends.values()), "spark_batch_end": sum(offsets.values()),
                }), flush=True)
            if index < args.samples - 1:
                time.sleep(args.interval)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
