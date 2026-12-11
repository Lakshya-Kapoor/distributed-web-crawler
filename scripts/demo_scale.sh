#!/usr/bin/env bash
# Demos 2 + 3: KEDA scales workers up on Kafka consumer lag and back down when it drains.
# Tip: run `kubectl -n crawler get hpa keda-hpa-crawler-worker -w` in a second terminal.
source "$(dirname "$0")/lib.sh"
COUNT="${1:-5000}"
banner "Before: workers $(workers), lag $(get queue | jq .total_lag)"
post loadgen "{\"count\": $COUNT}" | jq -c '{total}'
banner "Scale up (lagThreshold 20 per replica, max 8 = partitions)"
for i in $(seq 1 30); do
  sleep 10
  lag=$(get queue | jq .total_lag)
  printf 't=%3ss lag=%-5s workers(ready/desired)=%-5s completed=%s\n' $((i*10)) "$lag" "$(workers)" "$(get stats | jq .by_status.COMPLETED)"
  [[ "$lag" == "0" && "$(kubectl -n "$NS" get deploy crawler-worker -o jsonpath='{.spec.replicas}')" == "1" ]] && break
done
banner "Scaling events"
kubectl -n "$NS" get events --field-selector involvedObject.name=keda-hpa-crawler-worker --sort-by=.lastTimestamp | tail -8
