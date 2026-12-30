"""Bounded Kafka streaming inference with an MLflow Spark pipeline."""
import argparse
import json
import math
import os
import sys
import traceback
from urllib.parse import quote, urlsplit


def save_failure_log(checkpoint):
    location = urlsplit(checkpoint)
    if location.scheme not in ('s3', 's3a') or not location.netloc:
        return

    details = traceback.format_exc()
    for name in ('KAFKA_PASSWORD', 'KAFKA_TRUSTSTORE_PASSWORD',
                 'AWS_ACCESS_KEY_ID', 'AWS_SECRET_ACCESS_KEY', 'AWS_SESSION_TOKEN'):
        value = os.environ.get(name)
        if value:
            for form in (value, quote(value, safe=''), json.dumps(value)[1:-1]):
                details = details.replace(form, '[redacted]')

    run_name = location.path.rstrip('/').rsplit('/', 1)[-1]
    attempt = os.environ.get('CONTAINER_ID', 'driver')
    try:
        import boto3

        client = boto3.client('s3', region_name='ru-central1',
                              endpoint_url=os.environ.get('MLFLOW_S3_ENDPOINT_URL'))
        client.put_object(Bucket=location.netloc,
                          Key=f'diagnostics/stream/{run_name}/{attempt}.txt',
                          Body=details.encode('utf-8'), ContentType='text/plain')
    except Exception as error:
        print(f'Could not save streaming diagnostics: {type(error).__name__}', file=sys.stderr)


def progress_rates(progress):
    rates = {}
    for metric, field in (('input_rows_per_second', 'inputRowsPerSecond'),
                          ('processed_rows_per_second', 'processedRowsPerSecond')):
        value = progress.get(field)
        if value is None:
            source_rates = [source.get(field) for source in progress.get('sources', ())]
            if source_rates and all(rate is not None for rate in source_rates):
                value = sum(source_rates)
        if value is not None and math.isfinite(value):
            rates[metric] = value
    return rates


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for arg in ('bootstrap', 'username', 'tracking-uri', 'checkpoint', 'truststore'):
        p.add_argument('--' + arg, required=True)
    p.add_argument('--model-name', default='fraud_detection_model')
    p.add_argument('--model-alias', default='champion')
    p.add_argument('--input-topic', default='transactions-input')
    p.add_argument('--output-topic', default='predictions-output')
    p.add_argument('--duration', type=int, default=900)
    p.add_argument('--starting-offsets', choices=['earliest', 'latest'], default='earliest')
    p.add_argument('--trigger', default='10 seconds')
    args = p.parse_args()
    if not args.checkpoint.startswith("s3a://"):
        p.error("--checkpoint must be an s3a:// URI in Object Storage")
    if not args.tracking_uri.startswith(("http://", "https://")):
        p.error("--tracking-uri must point to an HTTP(S) MLflow server")
    if args.duration <= 0:
        p.error('duration must be positive')
    try:
        run(args)
    except Exception:
        save_failure_log(args.checkpoint)
        raise


def run(args):
    import mlflow
    import mlflow.spark
    from mlflow.tracking import MlflowClient
    from pyspark.sql import SparkSession, functions as F, types as T

    password = os.environ['KAFKA_PASSWORD']
    trust_password = os.environ['KAFKA_TRUSTSTORE_PASSWORD']
    mlflow.set_tracking_uri(args.tracking_uri)
    mlflow.set_experiment('fraud_detection_streaming')
    version = MlflowClient().get_model_version_by_alias(args.model_name, args.model_alias).version
    model_uri = f'models:/{args.model_name}/{version}'
    spark = SparkSession.builder.appName('fraud-stream-inference').getOrCreate()
    model = mlflow.spark.load_model(model_uri)
    assembler = next(stage for stage in model.stages if hasattr(stage, 'getInputCols'))
    features = assembler.getInputCols()
    fields = [T.StructField(name, T.DoubleType()) for name in features]
    if 'tx_fraud' not in features:
        fields.append(T.StructField('tx_fraud', T.DoubleType()))
    schema = T.StructType([T.StructField('event_id', T.StringType()), T.StructField('sent_at', T.StringType()),
                           T.StructField('data', T.StructType(fields))])
    def escape(value):
        return value.replace('\\', '\\\\').replace('"', '\\"')
    jaas = ('org.apache.kafka.common.security.scram.ScramLoginModule required '
            f'username="{escape(args.username)}" password="{escape(password)}";')
    kafka = {'kafka.bootstrap.servers': args.bootstrap, 'kafka.security.protocol': 'SASL_SSL',
             'kafka.sasl.mechanism': 'SCRAM-SHA-512', 'kafka.sasl.jaas.config': jaas,
             'kafka.ssl.truststore.location': args.truststore,
             'kafka.ssl.truststore.password': trust_password}
    source = (spark.readStream.format('kafka').options(**kafka)
              .option('subscribe', args.input_topic).option('startingOffsets', args.starting_offsets).load())
    parsed = source.select(F.from_json(F.col('value').cast('string'), schema).alias('event'))
    rows = parsed.select('event.event_id', 'event.sent_at', 'event.data.*')
    valid = rows.filter(F.col('event_id').isNotNull())
    for feature in features:
        valid = valid.filter(F.col('`' + feature.replace('`', '``') + '`').isNotNull())
    predictions = model.transform(valid).select('event_id', 'sent_at', 'tx_fraud', 'prediction')
    mlflow.start_run(run_name='stream-inference')
    mlflow.log_params({'model_name': args.model_name, 'model_alias': args.model_alias, 'model_version': version,
                       'duration_seconds': args.duration, 'input_topic': args.input_topic, 'trigger': args.trigger})
    def write_batch(batch, batch_id):
        batch = batch.cache()
        try:
            metrics = batch.agg(F.count('*').alias('count'),
                F.sum(F.when(F.col('tx_fraud').isNotNull(), 1).otherwise(0)).alias('labelled'),
                F.sum(F.when(F.col('tx_fraud') == F.col('prediction'), 1).otherwise(0)).alias('correct'),
                F.avg(F.current_timestamp().cast('double') -
                      F.to_timestamp('sent_at').cast('double')).alias('latency')).first()
            if not metrics['count']:
                return
            output = batch.withColumn('model_version', F.lit(str(version)))
            (output.select(F.col('event_id').cast('string').alias('key'), F.to_json(F.struct('*')).alias('value'))
                .write.format('kafka').options(**kafka).option('topic', args.output_topic).save())
            values = {'events': metrics['count'], 'labelled': metrics['labelled']}
            if metrics['labelled']:
                values['accuracy'] = metrics['correct'] / metrics['labelled']
            if metrics['latency'] is not None:
                values['mean_latency_seconds'] = metrics['latency']
            mlflow.log_metrics(values, step=batch_id)
        finally:
            batch.unpersist()
    query = None
    try:
        query = (predictions.writeStream.foreachBatch(write_batch).option('checkpointLocation', args.checkpoint)
                 .trigger(processingTime=args.trigger).start())
        query.awaitTermination(args.duration)
        if query.exception():
            raise RuntimeError(str(query.exception()))
        for progress in query.recentProgress:
            print('STREAM_PROGRESS ' + json.dumps(progress))
            batch_id = progress.get('batchId')
            rates = progress_rates(progress)
            if batch_id is not None and rates:
                mlflow.log_metrics(rates, step=batch_id)
    except Exception:
        mlflow.end_run(status='FAILED')
        raise
    finally:
        if query is not None:
            query.stop()
        mlflow.end_run()
        spark.stop()


if __name__ == '__main__':
    main()
