"""Bounded lab replay. Only talks to the three fixed in-cluster services."""
import csv
import json
import time
from concurrent.futures import ThreadPoolExecutor
from itertools import cycle
from urllib.parse import urlencode
from urllib.request import urlopen

from kafka import KafkaConsumer, KafkaProducer, TopicPartition

from serving.smoke_test import call

BROKER = "kafka.fraud-api.svc:9092"
TOPIC = "transactions-input"
PROM = "http://obs-kube-prometheus-stack-prometheus.monitoring.svc:9090/api/v1"
READY_CPU = (
    'fraud:cpu_request_percent{namespace="fraud-api"} '
    'and on(namespace,pod) (kube_pod_status_ready{namespace="fraud-api",condition="true"} == 1)'
)


def prometheus(path):
    with urlopen(f"{PROM}/{path}", timeout=5) as response:
        payload = json.load(response)
    if payload["status"] != "success":
        raise RuntimeError("Prometheus query failed")
    return payload["data"]


def check_status(initial=False):
    alerts = [a for a in prometheus("alerts")["alerts"]
              if a["labels"].get("alertname") == "FraudSixHot"
              and a["labels"].get("namespace") == "fraud-api"]
    if initial and alerts:
        raise RuntimeError("Previous FraudSixHot still pending or firing")
    for alert in alerts:
        print(f"FraudSixHot {alert['state']} pod={alert['labels']['pod']} "
              f"activeSince={alert['activeAt']}", flush=True)
    if any(a["state"] == "firing" for a in alerts):
        return True
    samples = prometheus("query?" + urlencode({"query": READY_CPU}))["result"]
    cpu = {item["metric"]["pod"]: round(float(item["value"][1]), 2) for item in samples}
    print(f"ready_cpu_percent={cpu}", flush=True)
    if initial and len(cpu) != 4:
        raise RuntimeError("Expected CPU metrics for four ready replicas before replay")
    return False


def predict(record):
    result = call("http://fraud-api.fraud-api.svc", "/predict", json.loads(record.value))
    return len(result["predictions"])


def main():
    check_status(initial=True)
    with open("/data/evaluation.csv") as source:
        rows = cycle([{k: float(v) for k, v in row.items() if k != "tx_fraud"}
                      for row in csv.DictReader(source)])
    producer = KafkaProducer(bootstrap_servers=BROKER, acks="all")
    consumer = KafkaConsumer(bootstrap_servers=BROKER, group_id=None, enable_auto_commit=False)
    try:
        # Ensure topic creation before seeking to the end of earlier runs.
        producer.send(TOPIC, json.dumps({"instances": [next(rows)]}).encode()).get(timeout=30)
        partitions = [TopicPartition(TOPIC, i) for i in producer.partitions_for(TOPIC)]
        consumer.assign(partitions)
        for partition, offset in consumer.end_offsets(partitions).items():
            consumer.seek(partition, offset)
        start = time.monotonic()
        next_check = start
        scored = 0
        with ThreadPoolExecutor(max_workers=8) as pool:
            while time.monotonic() - start < 1080:
                now = time.monotonic()
                if now >= next_check:
                    print(f"elapsed={int(now-start)} scored={scored}", flush=True)
                    if check_status():
                        print("FraudSixHot firing, replay stopped")
                        return
                    next_check = now + 15
                width = min(8, 1 + 2 * int((now - start) // 60))
                for _ in range(width):
                    payload = {"instances": [next(rows) for _ in range(250)]}
                    producer.send(TOPIC, json.dumps(payload).encode())
                producer.flush(timeout=15)
                records = []
                while len(records) < width:
                    batches = consumer.poll(timeout_ms=10000, max_records=width - len(records))
                    if not batches:
                        raise TimeoutError("No Kafka input")
                    records.extend(record for batch in batches.values() for record in batch)
                scored += sum(pool.map(predict, records))
                time.sleep(max(0, 0.25 - (time.monotonic() - now)))
    finally:
        consumer.close()
        producer.close(timeout=5)
    raise SystemExit("Time limit reached without FraudSixHot")


if __name__ == "__main__":
    main()
