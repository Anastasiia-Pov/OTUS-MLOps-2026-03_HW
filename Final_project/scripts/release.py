"""Update only the api image in the existing fraud-api deployment."""
from contextlib import contextmanager
import json
import queue
import os
from pathlib import Path
import re
import subprocess
import sys
from threading import Thread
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


@contextmanager
def forwarded_api():
    """Forward an ephemeral loopback port to the ready service."""
    command = ["kubectl", "-n", "fraud-api", "port-forward",
               "--address=127.0.0.1", "service/fraud-api", ":80"]
    with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True) as process:
        lines = queue.Queue()

        def read_output():
            for line in process.stdout:
                lines.put(line.strip())
            lines.put(None)

        reader = Thread(target=read_output, daemon=True)
        reader.start()
        try:
            deadline = time.monotonic() + 40
            while time.monotonic() < deadline:
                line = lines.get(timeout=max(0.1, deadline - time.monotonic()))
                if line is None:
                    raise RuntimeError("kubectl port-forward exited before startup")
                match = re.match(r"Forwarding from 127\.0\.0\.1:(\d+) ->", line)
                if match:
                    yield f"http://127.0.0.1:{match[1]}"
                    return
                print(line, flush=True)
            raise RuntimeError("kubectl port-forward did not become ready")
        finally:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
            reader.join(timeout=5)


def smoke(version=None):
    for attempt in range(3):
        try:
            with forwarded_api() as url:
                command = [sys.executable, str(SMOKE), "--url", url]
                if version:
                    command.extend(["--expected-version", version])
                subprocess.run(command, check=True, timeout=150)
            return
        except (subprocess.SubprocessError, RuntimeError, queue.Empty):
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
    if previous == candidate:
        smoke(version)
        return
    smoke()
    print(f"Updating {previous} to {candidate}", flush=True)
    try:
        replace(index, previous, candidate)
        ready()
        if current() != (index, candidate):
            raise RuntimeError("Deployment changed during rollout")
        smoke(version)
    except Exception:
        if current() == (index, candidate):
            print("Restoring previous image", flush=True)
            replace(index, candidate, previous)
            ready()
            smoke()
            print("Rollback verified")
        raise


if __name__ == "__main__":
    main()
