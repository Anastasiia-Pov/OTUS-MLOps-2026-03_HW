#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
: "${IMAGE:?Set IMAGE to the published HW10 image}"
: "${HW10_CONTEXT:?Set HW10_CONTEXT to the HW10 Kubernetes context}"
if [[ "$(kubectl config current-context)" != "$HW10_CONTEXT" ]]; then
  echo "Unexpected kubectl context" >&2
  exit 1
fi
if ! [[ "${TELEGRAM_CHAT_ID:-}" =~ ^-?[1-9][0-9]*$ ]]; then
  echo "Set numeric TELEGRAM_CHAT_ID" >&2
  exit 1
fi
if [[ ! -s data/train.csv || ! -s data/evaluation.csv ]]; then
  echo "Missing data/train.csv or data/evaluation.csv. See README or run make demo-data." >&2
  exit 1
fi
kubectl get storageclass yc-network-ssd
if ! kubectl get apiservice v1beta1.metrics.k8s.io >/dev/null 2>&1; then
  helm upgrade --install metrics-server metrics-server \
    --repo https://kubernetes-sigs.github.io/metrics-server/ -n kube-system --version 3.13.0 --wait
fi
kubectl wait --for=condition=Available apiservice/v1beta1.metrics.k8s.io --timeout=180s
kubectl get --raw /apis/metrics.k8s.io/v1beta1/nodes >/dev/null
kubectl apply -f k8s/namespace.yaml
kubectl create namespace monitoring --dry-run=client -o yaml | kubectl apply -f -
if ! kubectl -n monitoring get secret hw10-notify >/dev/null 2>&1 || [[ ${ROTATE_TOKEN:-0} == 1 ]]; then
  read -rsp 'Telegram bot token: ' token
  echo
  test -n "$token"
  printf '%s' "$token" | kubectl -n monitoring create secret generic hw10-notify \
    --from-file=token=/dev/stdin --dry-run=client -o yaml | kubectl apply --server-side -f -
  unset token
fi
values="$(mktemp)"
trap 'rm -f "$values"' EXIT
sed "s/chat_id: 0$/chat_id: $TELEGRAM_CHAT_ID/" monitoring/values.yaml > "$values"
helm upgrade --install obs kube-prometheus-stack \
  --repo https://prometheus-community.github.io/helm-charts --version 96.11.1 \
  -n monitoring -f "$values" --wait --timeout 15m
kubectl apply -f monitoring/rules.yaml -f monitoring/dashboard.yaml
kubectl -n fraud-api create configmap fraud-data --from-file=data/train.csv \
  --from-file=data/evaluation.csv --dry-run=client -o yaml | kubectl apply --server-side -f -
bash scripts/deploy.sh
for component in mlflow trainer; do
  sed "s|image: hw10:local|image: $IMAGE|" "k8s/$component.yaml" | kubectl apply -f -
  kubectl -n fraud-api rollout status "deployment/$component" --timeout=10m
done
kubectl apply -f k8s/airflow.yaml
kubectl -n fraud-api rollout status deployment/airflow --timeout=10m
# HTTP readiness alone does not guarantee that git-sync delivered a parseable DAG.
for attempt in {1..18}; do
  if kubectl -n fraud-api exec deploy/airflow -c airflow -- \
      airflow dags list --output plain | awk '$1 == "hw10_daily_fraud" {found=1} END {exit !found}'; then
    kubectl -n fraud-api get pods,hpa
    exit 0
  fi
  sleep 10
done
echo "DAG hw10_daily_fraud missing. Check the published Git branch and DAG imports." >&2
kubectl -n fraud-api logs deploy/airflow -c git-sync --tail=10
kubectl -n fraud-api exec deploy/airflow -c airflow -- airflow dags list-import-errors
exit 1
