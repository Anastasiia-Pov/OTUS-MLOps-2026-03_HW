"""Check the exact production alert with promtool on synthetic CPU time series."""
import subprocess
import tempfile
from pathlib import Path

import yaml


def scenario(ready, cores, fires, *, desired=6, pod_ready="1x32", alternate=False):
    namespace = 'namespace="fraud-api"'
    deployment = namespace + ',deployment="fraud-api"'
    pod = namespace + ',pod="fraud-api-example"'
    container = pod + ',container="api"'
    series = {
        'container_cpu_usage_seconds_total{' + container + ',metrics_path="/metrics/cadvisor"}': f'0+{cores*15}x32',
        'kube_pod_container_resource_requests{' + container + ',resource="cpu",unit="core"}': '0.5x32',
        'kube_pod_status_ready{' + pod + ',condition="true"}': pod_ready,
        'kube_deployment_status_replicas_ready{' + deployment + '}': f'{ready}x32',
        'kube_deployment_spec_replicas{' + deployment + '}': f'{desired}x32',
    }
    if alternate:
        # Six ready replicas, but the hot pod changes halfway through the interval.
        cpu = next(key for key in series if key.startswith("container_cpu_"))
        series[cpu] = "0+7.5x16 120x15"
        for key, value in list(series.items()):
            if "fraud-api-example" in key:
                series[key.replace("fraud-api-example", "fraud-api-second")] = (
                    "0x16 7.5+7.5x15" if key == cpu else value
                )
    return {
        "interval": "15s",
        "input_series": [{"series": key, "values": value} for key, value in series.items()],
        "promql_expr_test": [
            {"expr": 'count(ALERTS{alertname="FraudSixHot",alertstate="firing"})',
             "eval_time": at, "exp_samples": [{"labels": "{}", "value": 1}] if expected else []}
            for at, expected in [("5m", False), ("5m30s", False), ("5m45s", False), ("6m", fires)]
        ],
    }


if __name__ == "__main__":
    path = Path(__file__).resolve().parents[1] / "monitoring/rules.yaml"
    _, rule = yaml.safe_load_all(path.read_text())
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        (root / "rules.yml").write_text(yaml.safe_dump(rule["spec"]))
        tests = [
            scenario(6, 0.45, True),
            scenario(5, 0.45, False),
            scenario(6, 0.4, False),
            scenario(6, 0.45, False, desired=5),
            scenario(6, 0.45, False, pod_ready="0x32"),
            scenario(6, 0.45, False, pod_ready="1x12 0 1x18"),
            scenario(6, 0.5, False, alternate=True),
        ]
        (root / "test.yml").write_text(yaml.safe_dump({
            "rule_files": ["rules.yml"], "evaluation_interval": "15s", "tests": tests,
        }))
        subprocess.run(["promtool", "test", "rules", "test.yml"], cwd=root, check=True)
