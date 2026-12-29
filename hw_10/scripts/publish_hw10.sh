#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
registry="$(terraform -chdir=infra output -raw registry_url)"
image="$registry:hw10-$(date -u +%Y%m%d%H%M%S)"
if [[ ! -d serving/model ]]; then
  python3 -m serving.export_model --local-model serving/artifacts/fraud-model
fi
python3 -m serving.validate_model serving/model
yc iam create-token | docker login cr.yandex --username iam --password-stdin
# Keep layer references isolated from deleted registries (e.g. HW09).
registry_id="${registry#cr.yandex/}"
builder="hw10-${registry_id%%/*}"
if ! docker buildx inspect "$builder" >/dev/null 2>&1; then
  docker buildx create --name "$builder" --driver docker-container
fi
docker buildx build --builder "$builder" --platform linux/amd64 --provenance=false --sbom=false \
  -f serving/Dockerfile -t "$image" --output type=registry,oci-mediatypes=false .
docker buildx imagetools inspect "$image"
printf 'export IMAGE=%q\n' "$image"
