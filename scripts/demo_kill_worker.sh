#!/usr/bin/env bash
# Demo 4: a worker crashes mid-job (SIGKILL, no graceful shutdown); its leased jobs are
# recovered by the scheduler's lease reaper and finished by other workers.
#   scripts/demo_kill_worker.sh            # hard crash (SIGKILL)
#   scripts/demo_kill_worker.sh graceful   # kubectl delete: SIGTERM -> drain -> no lost work
source "$(dirname "$0")/lib.sh"
MODE="${1:-crash}"
post loadgen '{"count": 1500}' | jq -c '{total}'
echo "waiting for work to be in flight..."; sleep 15
victim=$(kubectl -n "$NS" get pods -l app=crawler-worker -o jsonpath='{.items[0].metadata.name}')
held=$(psql_q "select count(*) from crawl_jobs where status='PROCESSING' and worker_id='$victim'")
if [[ "$MODE" == "graceful" ]]; then
  banner "Deleting $victim (SIGTERM, drains $held in-flight job(s))"
  kubectl -n "$NS" delete pod "$victim" --wait=false
else
  banner "SIGKILL $victim while it holds $held PROCESSING job(s)"
  cid=$(minikube ssh -- docker ps -q --filter "label=io.kubernetes.pod.name=$victim" --filter "label=io.kubernetes.container.name=worker" 2>/dev/null | tr -d '\r')
  minikube ssh -- docker kill -s KILL "$cid" >/dev/null 2>&1
fi
for i in $(seq 1 9); do
  sleep 10
  printf 't=%3ss processing-by-victim=%s queued=%s completed=%s\n' $((i*10)) \
    "$(psql_q "select count(*) from crawl_jobs where status='PROCESSING' and worker_id='$victim' and started_at < now() - interval '15 seconds'")" \
    "$(get stats | jq .by_status.QUEUED)" "$(get stats | jq .by_status.COMPLETED)"
done
banner "Recovered by the lease reaper"
kubectl -n "$NS" logs deploy/scheduler --since=3m | grep '"lease_reaped"' | jq -c '{job_id, outcome, error}' || echo "(none - graceful shutdown finished its jobs)"
banner "Duplicate results (must be 0): $(psql_q 'select count(*) - count(distinct job_id) from crawl_results')"
