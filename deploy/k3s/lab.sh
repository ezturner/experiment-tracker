#!/usr/bin/env bash
# Provision one of the private k3s labs on the current kubectl context.
set -euo pipefail
cd "$(dirname "$0")"

case ${1:-} in
    file|local|cluster) profile=$1; shift ;;
    *) echo "Usage: $0 file|local|cluster [Helm options]" >&2; exit 2 ;;
esac

namespace="trk-$profile"
context=$(kubectl config current-context)
echo "Installing $namespace on $context"
existing=$(kubectl get namespace "$namespace" --ignore-not-found -o name)
if [[ -z $existing ]]; then
    kubectl create namespace "$namespace"
    kubectl label namespace "$namespace" experiment-tracker-lab="$profile"
elif [[ $(kubectl get namespace "$namespace" -o jsonpath='{.metadata.labels.experiment-tracker-lab}') != "$profile" ]]; then
    echo "Refusing to modify an unrelated namespace $namespace" >&2
    exit 1
fi

# Generate once. Keep credentials out of Helm history, command arguments and files.
secret=$(kubectl -n "$namespace" get secret trk-credentials --ignore-not-found -o name)
if [[ -z $secret ]]; then
    token=$(openssl rand -hex 32)
    credentials=("TRK_TOKEN=$token")
    if [[ $profile != file ]]; then
        db=$(kubectl -n "$namespace" get pvc database-postgres-0 --ignore-not-found -o name)
        if [[ -n $db ]]; then
            echo "Existing database in $namespace. Restore trk-credentials before reinstalling." >&2
            exit 1
        fi
        password=$(openssl rand -hex 24)
        # Lab PostgreSQL pod runs in-cluster without TLS; remote production databases default to sslmode=verify-full.
        credentials+=("POSTGRES_PASSWORD=$password" "TRK_DATABASE_URL=postgres://trk:$password@postgres:5432/trk?sslmode=disable")
    fi
    if [[ $profile == cluster ]]; then
        access=$(openssl rand -hex 10)
        key=$(openssl rand -hex 24)
        credentials+=(
            "TRK_S3_ENDPOINT=http://rustfs:9000" "TRK_S3_BUCKET=trk" "TRK_S3_REGION=us-east-1"
            "TRK_S3_ACCESS_KEY=$access" "TRK_S3_SECRET_KEY=$key"
        )
    fi
    printf '%s\n' "${credentials[@]}" | kubectl -n "$namespace" create secret generic trk-credentials --from-env-file=/dev/stdin
fi

start_store() {
    kubectl -n "$namespace" apply -f "$1.yaml"
    kubectl -n "$namespace" rollout status "statefulset/$1" --timeout=5m
}
if [[ $profile != file ]]; then start_store postgres; fi
if [[ $profile == cluster ]]; then start_store rustfs; fi

helm upgrade --install tracker ../../charts/experiment-tracker \
    --namespace "$namespace" --values "$profile.yaml" --wait --timeout 5m "$@"
echo "Connect with kubectl -n $namespace port-forward svc/tracker 8080:8080"
