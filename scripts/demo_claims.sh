#!/usr/bin/env bash
# Demo 6: safe concurrent claiming. Already-finished jobs are re-published to Kafka 5 times
# each; every redelivery hits the atomic claim, loses, and is acknowledged - no double work.
source "$(dirname "$0")/lib.sh"
ids=$(psql_q "select id from crawl_jobs where status='COMPLETED' order by id desc limit 20" | tr '\n' ' ')
[[ -n "$ids" ]] || { echo "run demo_batch.sh first"; exit 1; }
before=$(psql_q "select count(*) from crawl_results")
banner "Re-publishing 20 completed jobs x5 = 100 duplicate messages"
msgs=""
for id in $ids; do for k in 1 2 3 4 5; do
  msgs+="$id-$k|{\"job_id\": $id, \"url\": \"http://testsite:8000/dup\", \"depth\": 0, \"enqueued_at\": \"$(date -u +%FT%TZ)\"}"$'\n'
done; done
printf '%s' "$msgs" | kubectl -n "$NS" exec -i kafka-0 -- /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic crawl.jobs \
  --property parse.key=true --property key.separator='|' >/dev/null
sleep 10
banner "claim_conflict log events in the last minute"
for p in $(kubectl -n "$NS" get pods -l app=crawler-worker -o name); do
  printf '%-50s %s\n' "$p" "$(kubectl -n "$NS" logs "$p" --since=1m | grep -c '"claim_conflict"' || true)"
done
banner "Result rows before/after: $before / $(psql_q "select count(*) from crawl_results")  (unchanged)"
banner "Race test: 50 concurrent claimers for one job (integration test)"
echo "make itest  ->  test_job_state.py::test_exactly_one_concurrent_claim_wins"
