#!/usr/bin/env bash
# Demo 1 (+7): a large batch is distributed across several workers.
source "$(dirname "$0")/lib.sh"
COUNT="${1:-2000}"
banner "Submitting $COUNT test-site URLs"
post loadgen "{\"count\": $COUNT}" | jq -c '{submission_id, total, chunks}'
for i in $(seq 1 12); do
  sleep 10
  printf 'lag=%-5s workers=%-5s completed=%s\n' "$(get queue | jq .total_lag)" "$(workers)" "$(get stats | jq .by_status.COMPLETED)"
done
banner "Work done per worker pod (last 10 min)"
get workers | jq -r '.[] | [.pod_name, .status, .jobs_completed] | @tsv' | column -t
