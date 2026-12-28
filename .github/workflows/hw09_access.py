"""Manage only temporary Kubernetes API rules belonging to this repository."""
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
from urllib.request import urlopen

GROUP = "enp53o2s0hotc6u5uie2"
URL = "https://storage.yandexcloud.net/yandexcloud-yc/release/1.55.1/linux/amd64/yc"
SHA256 = "7c8110eec77e7d78ffb745b1048632d1fbb2cacd19fce4da5f84e5731c1b8781"


def install():
    binary = Path(os.environ["RUNNER_TEMP"]) / "yc-hw09"
    if not binary.exists():
        subprocess.run(["curl", "-fsSL", "--retry", "3", "--max-time", "120",
                        URL, "-o", str(binary)], check=True)
    with binary.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != SHA256:
            raise RuntimeError("Unexpected yc binary checksum")
    binary.chmod(0o700)


def manage(action, yc):
    prefix = "hw09-" + os.environ["GITHUB_REPOSITORY_ID"] + "-"
    marker = prefix + os.environ["GITHUB_RUN_ID"] + "-" + os.environ["GITHUB_RUN_ATTEMPT"]

    def rules():
        return json.loads(yc("get", GROUP, "--format", "json")).get("rules", [])

    def owned(rule):
        match = re.fullmatch(re.escape(prefix) + r"(\d+-\d+)-(\d+)", rule.get("description", ""))
        if not match:
            return False
        if action == "sweep":
            return int(match[2]) < time.time() - 7200
        return prefix + match[1] == marker

    existing = rules()
    if action == "open":
        with urlopen("https://api.ipify.org", timeout=15) as response:
            ip = ipaddress.IPv4Address(response.read(64).decode().strip())
        if not ip.is_global:
            raise ValueError("Expected a public IPv4 address")
        if any(owned(rule) for rule in existing):
            raise RuntimeError("Rule for this attempt already exists")
        description = f"{marker}-{int(time.time())}"
        rule = f"direction=ingress,protocol=tcp,port=443,v4-cidrs={ip}/32,description={description}"
        yc("update-rules", GROUP, "--add-rule", rule)
        if not any(owned(rule) for rule in rules()):
            raise RuntimeError("Rule creation was not confirmed")
        print("Temporary TCP 443 rule created:", description)
    else:
        for rule in existing:
            if owned(rule):
                yc("update-rules", GROUP, "--delete-rule-id", rule["id"])
                print("Removed", rule["id"])
        if any(owned(rule) for rule in rules()):
            raise RuntimeError("Temporary access rule still present")


def main(action):
    if action == "install":
        install()
        return
    if action not in ("open", "close", "sweep"):
        raise ValueError(action)
    key = os.environ.pop("YC_REGISTRY_SA_JSON", "")
    if not key:
        raise SystemExit("Set YC_REGISTRY_SA_JSON in repository Actions secrets")
    binary = Path(os.environ["RUNNER_TEMP"]) / "yc-hw09"
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "key.json"
        path.write_text(key)
        command = [str(binary), "--config", directory + "/config.yaml"]

        def yc(*args):
            return subprocess.check_output(command + ["vpc", "security-group", *args],
                                           timeout=120, text=True)

        subprocess.run(command + ["config", "set", "service-account-key", str(path)], check=True)
        manage(action, yc)


if __name__ == "__main__":
    main(sys.argv[1])
