"""Replay local or Yandex Object Storage Parquet/CSV files to Kafka."""
import argparse
import fnmatch
import glob
import json
import math
import os
import time
import uuid
from datetime import datetime, timezone
from urllib.parse import urlparse
import pyarrow.fs as fs
import pyarrow.csv as csv
import pyarrow.parquet as parquet
from kafka import KafkaProducer

def _files(pattern):
    """Return (Arrow filesystem, path) pairs for a file, directory or glob."""

    if pattern.startswith(('s3://', 's3a://')):
        path = pattern.split('://', 1)[1].rstrip('/')
        endpoint = urlparse(os.environ.get('S3_ENDPOINT_URL', 'https://storage.yandexcloud.net'))
        if endpoint.scheme not in ('http', 'https') or not endpoint.netloc:
            raise ValueError('S3_ENDPOINT_URL must be an http(s) URL')
        store = fs.S3FileSystem(region=os.environ.get('AWS_DEFAULT_REGION', 'ru-central1'),
                                scheme=endpoint.scheme, endpoint_override=endpoint.netloc)
        wildcard = min((path.find(c) for c in '*?[' if c in path), default=-1)
        if wildcard >= 0:
            root = path[:wildcard].rsplit('/', 1)[0]
            candidates = store.get_file_info(fs.FileSelector(root, recursive=True, allow_not_found=True))
            selected = [item.path for item in candidates if item.type == fs.FileType.File
                        and fnmatch.fnmatchcase(item.path, path)]
        else:
            info = store.get_file_info(path)
            if info.type == fs.FileType.Directory:
                selected = [item.path for item in store.get_file_info(fs.FileSelector(path, recursive=True))
                            if item.type == fs.FileType.File]
            elif info.type == fs.FileType.File:
                selected = [path]
            else:
                selected = []
        return [(store, item) for item in sorted(selected) if item.lower().endswith(('.parquet', '.csv'))]
    local = fs.LocalFileSystem()
    selected = []
    for match in sorted(glob.glob(pattern, recursive=True)):
        if os.path.isdir(match):
            selected.extend(item.path for item in local.get_file_info(fs.FileSelector(match, recursive=True))
                            if item.type == fs.FileType.File)
        elif os.path.isfile(match):
            selected.append(match)
    return [(local, item) for item in sorted(set(selected)) if item.lower().endswith(('.parquet', '.csv'))]


def records(paths, batch_size=1000):

    seen = set()
    for pattern in paths:
        files = _files(pattern)
        if not files:
            raise ValueError(f'No CSV or Parquet files found for {pattern}')
        for filesystem, path in files:
            key = (filesystem.type_name, path)
            if key in seen:
                continue
            seen.add(key)
            with filesystem.open_input_file(path) as source:
                batches = (parquet.ParquetFile(source).iter_batches(batch_size=batch_size)
                           if path.lower().endswith('.parquet') else csv.open_csv(source))
                for batch in batches:
                    yield from batch.to_pylist()


def json_safe(value):
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, dict):
        return {key: json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_safe(item) for item in value]
    if isinstance(value, datetime):
        return value.isoformat()
    return value


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--input', nargs='+', required=True, help='Local or s3:// file, directory or glob')
    p.add_argument('--bootstrap', required=True)
    p.add_argument('--topic', default='transactions-input')
    p.add_argument('--username', required=True)
    p.add_argument('--ca-file', required=True)
    p.add_argument('--rate', type=float, required=True, help='Target events per second')
    p.add_argument('--limit', type=int, default=0, help='0 means all rows')
    args = p.parse_args()
    if not math.isfinite(args.rate) or args.rate <= 0 or args.limit < 0:
        p.error('rate must be finite and positive and limit must be non-negative')
    password = os.environ['KAFKA_PASSWORD']
    producer = KafkaProducer(bootstrap_servers=args.bootstrap.split(','), security_protocol='SASL_SSL',
        sasl_mechanism='SCRAM-SHA-512', sasl_plain_username=args.username,
        sasl_plain_password=password, ssl_cafile=args.ca_file, acks='all', retries=5,
        value_serializer=lambda value: json.dumps(json_safe(value), allow_nan=False).encode())
    start = time.monotonic()
    sent = 0
    try:
        for row in records(args.input):
            if args.limit and sent >= args.limit:
                break
            delay = start + sent / args.rate - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            event = {'event_id': str(uuid.uuid4()), 'sent_at': datetime.now(timezone.utc).isoformat(), 'data': row}
            producer.send(args.topic, value=event).get(timeout=60)
            sent += 1
    finally:
        producer.flush(timeout=60)
        producer.close()
    elapsed = time.monotonic() - start
    print(json.dumps({'sent': sent, 'seconds': elapsed, 'actual_events_per_second': sent / elapsed if elapsed else 0}))


if __name__ == '__main__':
    main()
