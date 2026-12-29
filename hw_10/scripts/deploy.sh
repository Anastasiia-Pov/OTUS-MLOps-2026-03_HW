#!/usr/bin/env bash
set -Eeuo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
: "${IMAGE:?Set IMAGE to the image tag or digest published by CI}"

if [[ "${SKIP_NAMESPACE:-false}" != true ]]; then
    kubectl apply -f "${PROJECT_DIR}/k8s/namespace.yaml"
fi
kubectl apply -f "${PROJECT_DIR}/k8s/hpa.yaml"
# Render locally to avoid starting pods with the placeholder image.
kubectl set image --local -f "${PROJECT_DIR}/k8s/deployment.yaml" \
    "api=${IMAGE}" -o yaml | kubectl apply -f -
kubectl apply -f "${PROJECT_DIR}/k8s/service.yaml"
kubectl -n fraud-api rollout status deployment/fraud-api --timeout=900s
for attempt in {1..60}; do
  ready="$(kubectl -n fraud-api get deployment fraud-api -o jsonpath='{.status.readyReplicas}')"
  if [[ "${ready:-0}" -ge 4 ]]; then break; fi
  if [[ "$attempt" == 60 ]]; then
    kubectl -n fraud-api describe hpa fraud-api
    exit 1
  fi
  sleep 10
done
kubectl -n fraud-api get pods -o wide
kubectl -n fraud-api get service fraud-api
