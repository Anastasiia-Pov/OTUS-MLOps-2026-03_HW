#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
: "${HW10_CONTEXT:?Set HW10_CONTEXT}"
[[ "$(kubectl config current-context)" == "$HW10_CONTEXT" ]] || exit 1
image="$(kubectl -n fraud-api get deployment fraud-api -o jsonpath='{.spec.template.spec.containers[0].image}')"
kubectl -n fraud-api get hpa fraud-api
kubectl -n fraud-api top pods -l app=fraud-api
kubectl apply -f load/kafka.yaml
kubectl -n fraud-api rollout status deployment/kafka --timeout=5m
sed "s|image: hw10:local|image: $image|" load/job.yaml | kubectl create -f -
kubectl -n fraud-api logs -f job/fraud-replay --pod-running-timeout=3m
kubectl -n fraud-api wait --for=condition=complete job/fraud-replay --timeout=60s
