#!/usr/bin/env bash
# After kind-deploy.sh: subscriptions, 300 events, delivery check, then a
# rolling update and a helm rollback. Output goes to results/ for the README.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p results

kubectl port-forward svc/go-notify 18080:8080 >/dev/null 2>&1 &
pf_api=$!
kubectl port-forward svc/webhook-sink 18090:8090 >/dev/null 2>&1 &
pf_sink=$!
trap 'kill $pf_api $pf_sink 2>/dev/null || true' EXIT
for _ in $(seq 1 30); do curl -sf localhost:18080/readyz >/dev/null && break; sleep 1; done

echo "== subscriptions: one webhook per video_0..video_9"
for i in $(seq 0 9); do
  curl -sf localhost:18080/v1/subscriptions -d "{\"user_id\":\"demo\",\"video_id\":\"video_$i\",\"channel\":\"webhook\",\"target\":\"http://webhook-sink:8090/hook\"}" >/dev/null
done

echo "== 300 events through Kafka"
kubectl run producer --rm -i --restart=Never --image=go-notify:dev --image-pull-policy=Never \
  --command -- /producer -brokers kafka:9092 -n 300 -videos 10

expected=300
for _ in $(seq 1 60); do
  stats=$(curl -sf localhost:18090/stats || echo '{}')
  unique=$(echo "$stats" | sed -n 's/.*"unique":\([0-9]*\).*/\1/p')
  [[ "$unique" == "$expected" ]] && break
  sleep 2
done
echo "$stats" | tee results/sink-stats.json

echo "== pods"
kubectl get pods -o wide | tee results/pods.txt

echo "== rolling update: 2 replicas, new pod template"
helm upgrade go-notify deploy/helm/go-notify -f deploy/helm/go-notify/values-dev.yaml \
  --set replicaCount=2 --set podAnnotations.rollout=v2 --wait --timeout 3m
kubectl rollout status deploy/go-notify
kubectl get pods -l app.kubernetes.io/name=go-notify | tee results/pods-after-upgrade.txt

echo "== rollback to revision 1"
helm rollback go-notify 1 --wait --timeout 3m
helm history go-notify | tee results/helm-history.txt
kubectl get pods -l app.kubernetes.io/name=go-notify | tee results/pods-after-rollback.txt
