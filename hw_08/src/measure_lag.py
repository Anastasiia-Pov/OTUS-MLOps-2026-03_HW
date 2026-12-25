"""Compare Spark's checkpointed Kafka offsets to current broker end offsets."""
import argparse
import json
import os
import time


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for arg in ('bootstrap', 'username', 'ca-file', 'topic', 'checkpoint-offsets'):
        p.add_argument('--' + arg, required=True)
    p.add_argument('--interval', type=float, default=10)
    p.add_argument('--samples', type=int, default=30)
    args = p.parse_args()
    if args.interval <= 0 or args.samples <= 0:
        p.error('interval and samples must be positive')
    from kafka import KafkaConsumer, TopicPartition
    import fsspec
    options = {}
    if args.checkpoint_offsets.startswith(('s3://', 's3a://')):
        options['endpoint_url'] = os.environ.get('S3_ENDPOINT_URL', 'https://storage.yandexcloud.net')
        # Spark adds a commit file after each batch; don't reuse an old listing.
        options['use_listings_cache'] = False
    fs, path = fsspec.core.url_to_fs(args.checkpoint_offsets, **options)
    consumer = KafkaConsumer(bootstrap_servers=args.bootstrap.split(','), security_protocol='SASL_SSL',
        sasl_mechanism='SCRAM-SHA-512', sasl_plain_username=args.username,
        sasl_plain_password=os.environ['KAFKA_PASSWORD'], ssl_cafile=args.ca_file)
    try:
        for _ in range(args.samples):
            commits_path = path.rstrip('/').rsplit('/', 1)[0] + '/commits'
            files = [x for x in fs.ls(commits_path, detail=False) if x.rsplit('/', 1)[-1].isdigit()] if fs.exists(commits_path) else []
            if not files:
                print(json.dumps({'status': 'waiting_for_checkpoint'}), flush=True)
                time.sleep(args.interval)
                continue
            latest = max(files, key=lambda x: int(x.rsplit('/', 1)[-1]))
            latest = path.rstrip('/') + '/' + latest.rsplit('/', 1)[-1]
            with fs.open(latest, 'rt') as f:
                lines = f.read().splitlines()
            offsets = json.loads(lines[-1]).get(args.topic, {})
            if not offsets:
                raise ValueError('Topic offsets not found in checkpoint; verify source and path')
            partitions = [TopicPartition(args.topic, int(part)) for part in offsets]
            ends = consumer.end_offsets(partitions)
            lag = sum(max(0, ends[tp] - offsets[str(tp.partition)]) for tp in partitions)
            print(json.dumps({'time': time.time(), 'batch': int(latest.rsplit('/', 1)[-1]),
                              'lag_upper_bound': lag, 'broker_end': sum(ends.values()),
                              'spark_batch_end': sum(offsets.values())}), flush=True)
            time.sleep(args.interval)
    finally:
        consumer.close()


if __name__ == '__main__':
    main()
