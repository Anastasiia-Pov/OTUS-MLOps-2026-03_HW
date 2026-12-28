"""Update only the api image in the existing fraud-api deployment."""
import ipaddress
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

SMOKE = Path(__file__).resolve().parents[1] / "serving/smoke_test.py"


def kubectl(*args, timeout=60):
    return subprocess.check_output(
        ["kubectl", "-n", "fraud-api", *args], text=True, timeout=timeout
    ).strip()


def current():
    deployment = json.loads(kubectl("get", "deployment/fraud-api", "-o", "json"))
    containers = deployment["spec"]["template"]["spec"]["containers"]
    index = next(i for i, item in enumerate(containers) if item["name"] == "api")
    return index, containers[index]["image"]


def replace(index, old, new):
    path = f"/spec/template/spec/containers/{index}"
    patch = [
        {"op": "test", "path": path + "/name", "value": "api"},
        {"op": "test", "path": path + "/image", "value": old},
        {"op": "replace", "path": path + "/image", "value": new},
    ]
    kubectl("patch", "deployment/fraud-api", "--type=json", "-p", json.dumps(patch))


def ready():
    print(kubectl("rollout", "status", "deployment/fraud-api", "--timeout=900s", timeout=930))


def smoke(address, version=None):
    command = [sys.executable, str(SMOKE), "--url", f"http://{address}"]
    if version:
        command.extend(["--expected-version", version])
    for attempt in range(3):
        try:
            subprocess.run(command, check=True, timeout=150)
            return
        except subprocess.SubprocessError:
            if attempt == 2:
                raise
            time.sleep(10)


def main():
    candidate = os.environ["IMAGE"]
    version = os.environ["EXPECTED_VERSION"]
    if not version or not re.fullmatch(r"cr\.yandex/[a-z0-9]+/fraud-api@sha256:[0-9a-f]{64}", candidate):
        raise ValueError("Expected published digest and model version")
    ready()
    index, previous = current()
    address = ipaddress.IPv4Address(kubectl(
        "get", "service/fraud-api", "-o", "jsonpath={.status.loadBalancer.ingress[0].ip}"
    ))
    if previous == candidate:
        smoke(address, version)
        return
    smoke(address)
    print(f"Updating {previous} to {candidate}", flush=True)
    try:
        replace(index, previous, candidate)
        ready()
        if current() != (index, candidate):
            raise RuntimeError("Deployment changed during rollout")
        smoke(address, version)
    except Exception:
        if current() == (index, candidate):
            print("Restoring previous image", flush=True)
            replace(index, candidate, previous)
            ready()
            smoke(address)
            print("Rollback verified")
        raise


if __name__ == "__main__":
    main()
