#!/usr/bin/env bash
# Local Kubernetes in one command: kind cluster, image, dependencies, Helm release.
#   ./scripts/kind-deploy.sh            (make deploy)
set -euo pipefail
cd "$(dirname "$0")/.."
CLUSTER="${CLUSTER:-go-notify}"

kind get clusters | grep -qx "$CLUSTER" || kind create cluster --name "$CLUSTER" --wait 120s
docker build -t go-notify:dev .
kind load docker-image go-notify:dev --name "$CLUSTER"

kubectl apply -f deploy/kind/deps.yaml
kubectl rollout status deploy/postgres deploy/kafka deploy/webhook-sink --timeout=180s

# Topics are created explicitly: the partition count is the consumer's maximum parallelism.
for topic in events:6 events.dlq:1; do
  kubectl exec deploy/kafka -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --create --if-not-exists --topic "${topic%%:*}" --partitions "${topic##*:}" --replication-factor 1
done

helm upgrade --install go-notify deploy/helm/go-notify -f deploy/helm/go-notify/values-dev.yaml \
  --wait --timeout 3m
kubectl get pods -o wide
