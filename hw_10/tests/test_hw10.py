import json
from pathlib import Path

import pandas as pd
import pytest
import yaml

from scripts import prepare_data
from serving import kafka_replay

ROOT = Path(__file__).resolve().parents[1]


def resources(name):
    return [doc for doc in yaml.safe_load_all((ROOT / name).read_text())]


def test_demo_data(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("sys.argv", ["prepare_data", "--synthetic"])
    prepare_data.main()
    train, test = [pd.read_csv(tmp_path / "data" / name) for name in ("train.csv", "evaluation.csv")]
    for frame in (train, test):
        assert list(frame) == prepare_data.COLUMNS
        assert set(frame.tx_fraud) == {0, 1}
        assert len(frame) == 10000
    assert train.tx_time_seconds.max() < test.tx_time_seconds.min()
    (tmp_path / "data/train.csv").write_text("private")
    with pytest.raises(SystemExit):
        prepare_data.main()
    assert (tmp_path / "data/train.csv").read_text() == "private"


def test_monitoring_contract():
    deployment, = resources("k8s/deployment.yaml")
    hpa = resources("k8s/hpa.yaml")[0]["spec"]
    assert (hpa["minReplicas"], hpa["maxReplicas"]) == (4, 6)
    assert hpa["scaleTargetRef"]["name"] == deployment["metadata"]["name"]
    assert "replicas" not in deployment["spec"]
    assert hpa["metrics"][0]["resource"]["target"]["averageUtilization"] == 60
    container = deployment["spec"]["template"]["spec"]["containers"][0]
    assert container["resources"]["requests"]["cpu"] == "500m"
    monitor, rule = resources("monitoring/rules.yaml")
    for path in ["k8s/service.yaml", "k8s/trainer.yaml"]:
        svc = resources(path)[0]
        assert monitor["spec"]["selector"]["matchLabels"].items() <= svc["metadata"]["labels"].items()
        assert monitor["spec"]["endpoints"][0]["port"] == svc["spec"]["ports"][0]["name"]
    recording, alert = rule["spec"]["groups"][0]["rules"]
    assert recording["record"] in kafka_replay.READY_CPU
    assert alert["for"] == "5m"
    config = resources("monitoring/values.yaml")[0]["alertmanager"]["config"]
    route = config["route"]["routes"][0]
    assert route["matchers"] == [f'alertname="{alert["alert"]}"']
    receiver = next(r for r in config["receivers"] if r["name"] == route["receiver"])
    assert receiver["telegram_configs"][0]["send_resolved"]
    dashboard = json.loads(resources("monitoring/dashboard.yaml")[0]["data"]["fraud.json"])
    assert any("fraud_quality" in t["expr"] for p in dashboard["panels"] for t in p["targets"])


def test_replay_checks_metrics_and_current_alert(monkeypatch):
    alerts = []
    samples = [{"metric": {"pod": f"fraud-api-{i}"}, "value": [1, "20"]} for i in range(4)]
    monkeypatch.setattr(kafka_replay, "prometheus", lambda path:
                        {"alerts": alerts} if path == "alerts" else {"result": samples})
    assert not kafka_replay.check_status(initial=True)
    samples.pop()
    with pytest.raises(RuntimeError, match="four ready"):
        kafka_replay.check_status(initial=True)
    alerts.append({"labels": {"alertname": "FraudSixHot", "namespace": "other", "pod": "api"},
                   "state": "firing", "activeAt": "2026-01-01T00:00:00Z"})
    assert not kafka_replay.check_status()
    alerts[0]["labels"]["namespace"] = "fraud-api"
    alerts[0]["state"] = "pending"
    with pytest.raises(RuntimeError, match="Previous"):
        kafka_replay.check_status(initial=True)
    assert not kafka_replay.check_status()
    alerts[0]["state"] = "firing"
    assert kafka_replay.check_status()


def test_cloud_apply_independent_of_dag_and_isolated_context(tmp_path, monkeypatch):
    import os
    import subprocess
    import shutil

    project = tmp_path / "hw_10"
    project.mkdir()
    for folder in ("git-dags", "k8s", "scripts"):
        shutil.copytree(ROOT / folder, project / folder)
    (project / "infra").mkdir()

    # No real cloud clients or external network access in this test.
    log = tmp_path / "calls"
    monkeypatch.setenv("PATH", str(tmp_path) + os.pathsep + os.environ["PATH"])
    monkeypatch.setenv("YC_TOKEN", "test")
    monkeypatch.setenv("CLUSTER_ID", "stale-cluster")
    monkeypatch.delenv("HW10_CLUSTER_ID", raising=False)
    monkeypatch.setenv("HW10_CONTEXT", "test-context")
    monkeypatch.setenv("KUBECONFIG", str(project / ".hw10-kubeconfig"))
    monkeypatch.setenv("CALL_LOG", str(log))
    for client in ("yc", "kubectl", "terraform", "curl"):
        path = tmp_path / client
        command = 'echo "$0 $*" >> "$CALL_LOG"'
        if client == "terraform":
            command += '\nif [ "$2" = output ]; then echo test-cluster; fi'
        if client == "curl":
            command = 'cat "$DAG_COPY"'
        path.write_text("#!/bin/sh\n" + command + "\n")
        path.chmod(0o700)

    def invoke(action):
        return subprocess.run(["bash", "scripts/yc_hw10.sh", action], cwd=project, capture_output=True)

    monkeypatch.setenv("DAG_COPY", "/dev/null")
    assert invoke("check-dag").returncode != 0
    assert not log.exists()
    assert invoke("apply").returncode == 0
    assert "terraform -chdir=infra apply tfplan.hw10" in log.read_text()
    monkeypatch.setenv("DAG_COPY", str(ROOT / "git-dags/hw10_training.py"))
    assert invoke("check-dag").returncode == 0
    assert invoke("connect").returncode != 0
    monkeypatch.setenv("HW10_CLUSTER_ID", "cloud-shell-cluster")
    assert invoke("connect").returncode == 0
    assert "--id cloud-shell-cluster --external" in log.read_text()
    (project / "infra/terraform.tfstate").touch()
    assert invoke("connect").returncode == 0
    assert "stale-cluster" not in log.read_text()
    assert "--id test-cluster --external" in log.read_text()
    assert "kubectl config use-context test-context" in log.read_text()
    monkeypatch.setenv("KUBECONFIG", "/tmp/unrelated-config")
    assert invoke("connect").returncode != 0
