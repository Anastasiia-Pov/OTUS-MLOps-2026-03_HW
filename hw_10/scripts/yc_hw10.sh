#!/usr/bin/env bash
# Run from a checkout on the machine that owns the Terraform state.
set -euo pipefail
cd "$(dirname "$0")/.."
umask 077

check_dag() {
  local repo ref folder url tmp
  repo=$(awk -F'--repo=' '/--repo=/{print $2}' k8s/airflow.yaml)
  ref=$(awk -F'--ref=' '/--ref=/{print $2}' k8s/airflow.yaml)
  folder=$(sed -n 's|.*AIRFLOW__CORE__DAGS_FOLDER, value: /git/current/\([^}]*\).*|\1|p' k8s/airflow.yaml)
  if [[ ! "$repo" =~ ^https://github.com/[a-zA-Z0-9_.-]+/[a-zA-Z0-9_.-]+$ || -z "$ref" || -z "$folder" ]]; then
    echo "Expected public GitHub repository, ref and DAG path in k8s/airflow.yaml" >&2
    return 1
  fi
  repo=${repo#https://github.com/}
  url="https://raw.githubusercontent.com/${repo%.git}/$ref/$folder/hw10_training.py"
  tmp=$(mktemp)
  if ! curl -fsS --max-time 30 "$url" > "$tmp" || ! cmp -s git-dags/hw10_training.py "$tmp"; then
    rm -f "$tmp"
    echo "Publish git-dags/hw10_training.py and verify that the same file is available at $url" >&2
    return 1
  fi
  rm -f "$tmp"
  echo "Published DAG matches local file ($ref)"
}

case "${1:-}" in
  check-dag) check_dag ;;
  plan|apply)
    if [[ -z "${YC_TOKEN:-}" && -z "${YC_SERVICE_ACCOUNT_KEY_FILE:-}" ]]; then
      YC_TOKEN=$(yc iam create-token)
      export YC_TOKEN
    fi
    if [[ "$1" == plan ]]; then
      terraform -chdir=infra init -input=false
      terraform -chdir=infra validate
      terraform -chdir=infra plan -input=false -out=tfplan.hw10
    else
      terraform -chdir=infra apply tfplan.hw10
    fi
    ;;
  connect)
    : "${HW10_CONTEXT:?Export HW10_CONTEXT}"
    if [[ "${KUBECONFIG:-}" != "$PWD/.hw10-kubeconfig" ]]; then
      echo 'Run export KUBECONFIG="$PWD/.hw10-kubeconfig" from hw_10 first' >&2
      exit 1
    fi
    if [[ -f infra/terraform.tfstate ]]; then
      cluster=$(terraform -chdir=infra output -raw cluster_id)
    else
      cluster="${HW10_CLUSTER_ID:?Without local state, export HW10_CLUSTER_ID from terraform output}"
    fi
    echo "Connecting to HW10 cluster $cluster"
    yc managed-kubernetes cluster get-credentials --id "$cluster" --external \
      --context-name "$HW10_CONTEXT" --kubeconfig "$KUBECONFIG" --force
    kubectl config use-context "$HW10_CONTEXT"
    if ! kubectl --request-timeout=10s get --raw=/version >/dev/null; then
      echo "Cannot access Kubernetes API for $cluster. For timeouts check TCP 443, VPN and admin_cidrs. For access errors check yc profile and permissions." >&2
      exit 1
    fi
    kubectl wait --for=condition=Ready nodes --all --timeout=5m
    kubectl get nodes -o wide
    ;;
  *) echo "Usage: $0 check-dag|plan|apply|connect" >&2; exit 2 ;;
esac
