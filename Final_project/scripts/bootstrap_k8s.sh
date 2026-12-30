#!/usr/bin/env bash
# Run once as an administrator on the intended cluster, with a released digest.
set -euo pipefail

image=${1:?Usage: bootstrap_k8s.sh cr.yandex/REGISTRY/fraud-api@sha256:DIGEST}
if [[ ! "$image" =~ ^cr\.yandex/[a-z0-9]+/fraud-api@sha256:[a-f0-9]{64}$ ]]; then
  echo "Use a published fraud-api image digest" >&2
  exit 1
fi

if kubectl -n fraud-api get deployment fraud-api -o name --ignore-not-found | grep -q '^deployment'; then
  echo "The deployment already exists. Use the CI release to update its image." >&2
  exit 1
fi

project=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
kubectl apply -f "$project/k8s/namespace.yaml"
kubectl apply -f "$project/k8s/service.yaml" -f "$project/k8s/ci-rbac.yaml"
kubectl set image --local -f "$project/k8s/deployment.yaml" "api=$image" -o yaml \
  | kubectl apply -f -
kubectl -n fraud-api rollout status deployment/fraud-api --timeout=900s
