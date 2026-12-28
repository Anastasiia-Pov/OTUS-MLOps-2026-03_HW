"""Exercise the public API, discovering actual model features from /model."""

import argparse
import json
from urllib.error import HTTPError
from urllib.request import Request, urlopen


def call(base, path, payload=None):
    request = Request(
        base.rstrip("/") + path,
        data=json.dumps(payload).encode() if payload is not None else None,
        headers={"Content-Type": "application/json"},
    )
    with urlopen(request, timeout=120) as response:
        return json.load(response)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://localhost:8000")
    parser.add_argument("--instances", help="JSON file with an instances array")
    parser.add_argument("--expected-version")
    args = parser.parse_args()
    assert call(args.url, "/health/live")["status"] == "alive"
    assert call(args.url, "/health/ready")["status"] == "ready"
    info = call(args.url, "/model")
    if args.expected_version:
        assert info["model_version"] == args.expected_version, info
    if args.instances:
        with open(args.instances) as source:
            payload = json.load(source)
    else:
        payload = {"instances": [{name: 0.0 for name in info["features"]}]}
    result = call(args.url, "/predict", payload)
    assert result["model_version"] == info["model_version"]
    assert len(result["predictions"]) == len(payload["instances"])
    for row in result["predictions"]:
        assert row["prediction"] in (0, 1)
        assert 0 <= row["fraud_probability"] <= 1
    try:
        call(args.url, "/predict", {"instances": [{}]})
    except HTTPError as error:
        assert error.code == 422, error.code
    else:
        raise AssertionError("Invalid features must return HTTP 422")
    print(json.dumps({"model": info, "result": result, "status": "passed"}, indent=2))


if __name__ == "__main__":
    main()
