#!/usr/bin/env bash
# docker compose demo: 10 webhook subscriptions, 500 events, delivery check.
set -euo pipefail
cd "$(dirname "$0")/.."
for _ in $(seq 1 60); do curl -sf localhost:8080/readyz >/dev/null && break; sleep 1; done
for i in $(seq 0 9); do
  curl -sf localhost:8080/v1/subscriptions -d "{\"user_id\":\"demo\",\"video_id\":\"video_$i\",\"channel\":\"webhook\",\"target\":\"http://webhook-sink:8090/hook\"}" >/dev/null
done
docker compose --profile demo run --rm producer
for _ in $(seq 1 60); do
  stats=$(curl -sf localhost:8090/stats)
  [[ "$stats" == *'"unique":500'* ]] && break
  sleep 1
done
echo "webhook sink: $stats"
curl -s localhost:8080/metrics | grep -E '^notify_(notifications_total|send_attempts_(sum|count)|dead_letters_total)'
echo "traces: http://localhost:16686 (service go-notify)"
