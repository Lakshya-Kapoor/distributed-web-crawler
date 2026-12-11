# Demo runbook

Everything below runs against the minikube deployment. Open these first:

| What | Where |
|---|---|
| Dashboard | http://crawler.local |
| Kibana | http://localhost:5601 → Dashboards → "Crawler - …" |
| Jenkins | http://localhost:8080 → `distributed-crawler` |
| Scaling (terminal) | `kubectl -n crawler get hpa keda-hpa-crawler-worker -w` |
| Pods (terminal) | `kubectl -n crawler get pods -l app=crawler-worker -w` |

Before starting: close Docker Desktop (it competes for RAM) and check `kubectl -n crawler get pods` is all Running.
If the machine was rebooted: `minikube start` and `cd deploy/ansible && ansible-playbook site.yml --tags platform`
(this restarts and unseals Vault).

| # | Demonstration | Command | What to point at |
|---|---|---|---|
| 1 | Large batch distributed across workers | `scripts/demo_batch.sh 2000` | Overview → Workers table (completed per pod); Kibana "Crawling activity" → *Jobs completed per worker pod* |
| 2 | Scale-up on Kafka lag | `scripts/demo_scale.sh 5000` | Lag gauge on Overview; HPA watch goes 1 → 8; Kibana "Workers & autoscaling" → *Active worker pods* |
| 3 | Scale-down | (same script, keep watching) | After the backlog drains, replicas step down 2 every 30 s to 1; *worker_draining / worker_stopped* rows in the lifecycle table |
| 4 | Worker crash + recovery | `scripts/demo_kill_worker.sh` (or `graceful`) | Victim's PROCESSING jobs drop to 0 after the 20 s lease; `lease_reaped` lines; duplicate results = 0; Kibana "Failures & recovery" → *Leases recovered* |
| 5 | Duplicate URLs | `scripts/demo_dedup.sh` | 5 spellings → accepted 1, duplicates 4, invalid 2; `UNIQUE (url_hash)` constraint; Submit page shows the same counters |
| 6 | Safe concurrent claiming | `scripts/demo_claims.sh`; `make itest` | 100 duplicate deliveries → `claim_conflict`, result rows unchanged; integration test *50 concurrent claimers → exactly 1 winner* |
| 7 | Results & statistics | Browser | Jobs page (filters, titles, HTTP status), Job detail (metadata, links), Dead letters (retry button), Overview stats and throughput chart |
| 8 | Jenkins auto-deploy | Edit `TAGLINE` in `services/frontend/src/App.tsx`, commit, push | Webhook starts the build; only `frontend` is rebuilt; stages through smoke test; refresh http://crawler.local → new tagline, footer shows the new build tag |
| 9 | Kibana | Browser | Five dashboards; saved searches *Dead-lettered jobs*, *Application errors*, *Job lifecycle trace* (filter `app.job_id : <id>` to follow one job across services) |

## Talking points per mechanism

- **Source of truth**: PostgreSQL decides who processes a job; Kafka messages are only hints. Any message can be
  delivered twice without harm.
- **Atomic claim**: one `UPDATE … WHERE status='QUEUED' … RETURNING` — the row lock makes exactly one caller win.
- **Fencing**: every write carries the claim's `lease_token`; a worker whose lease expired cannot overwrite the
  job after another worker took it over.
- **Outbox relay**: `enqueued_at IS NULL` marks jobs that still need a Kafka message — the same mechanism covers
  first publication, retries after backoff, rate-limit deferrals, reaped jobs, and a crash between DB commit and publish.
- **Backpressure**: the relay stops publishing above 5 000 unclaimed messages; workers hold at most
  `WORKER_CONCURRENCY` jobs; per-domain slots are reserved in PostgreSQL across all pods.
- **Commit discipline**: a partition's offset advances only past contiguous finished messages; on rebalance or
  SIGTERM a worker finishes in-flight jobs, commits, then leaves the group.
- **Scaling signal**: KEDA reads the same consumer lag the dashboard shows; 8 partitions cap useful parallelism at 8 pods.
