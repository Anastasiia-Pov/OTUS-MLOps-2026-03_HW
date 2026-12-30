#!/usr/bin/env bash
# Verify the MLflow release candidate on the Yandex Cloud CI runner.
set -euo pipefail

image=${1:?Usage: check_image.sh IMAGE EXPECTED_VERSION EVALUATION_CSV}
version=${2:?Expected MLflow version is required}
dataset=${3:?An Object Storage holdout CSV is required}
container=$(docker run -d --cpus=2 --memory=3g --read-only \
  --tmpfs /tmp:rw,exec,nosuid,size=2g --cap-drop ALL --security-opt no-new-privileges \
  -p 127.0.0.1::8000 "$image")
cleanup() {
  status=$?
  if [[ $status != 0 ]]; then docker logs "$container" >&2 || true; fi
  docker rm -f "$container" >/dev/null || true
}
trap cleanup EXIT
address=$(docker port "$container" 8000/tcp)
url="http://$address"

for _ in $(seq 1 90); do
  if curl --connect-timeout 2 --max-time 3 -fsS "$url/health/ready" >/dev/null; then
    python -m serving.smoke_test --url "$url" --expected-version "$version"
    python -m serving.quality --url "$url" --dataset "$dataset"
    exit 0
  fi
  if [[ "$(docker inspect -f '{{.State.Running}}' "$container")" != true ]]; then break; fi
  sleep 2
done
echo "Container failed to become ready" >&2
exit 1
