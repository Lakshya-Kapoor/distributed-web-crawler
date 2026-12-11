# Distributed Auto-Scaling Web Crawler — Architecture & High-Level Design

Status: **Frozen v1.0** (2026-12-11). Changes to anything in this document should be agreed by the team and recorded in §13.

---

## 1. Goals and non-goals

**Goals**
- Accept large URL batches, crawl them with a pool of workers that scales with Kafka consumer lag (KEDA).
- PostgreSQL is the single source of truth for job state; Kafka only delivers *hints* ("job X is ready").
- Exactly-one *effective* processing per job despite at-least-once delivery, worker crashes and redeliveries.
- Full DevOps loop: GitHub push → Jenkins → tests → Docker Hub → Kubernetes rolling update → visible on refresh; logs in Kibana.

**Non-goals (v1)**: JavaScript rendering, periodic re-crawling, content/full-text storage, multi-node clusters, user authentication.

Course framing: **Big Data / distributed data-ingestion** domain project.

---

## 2. System context

```mermaid
flowchart LR
    subgraph Dev["Developer workflow"]
        GH[GitHub repo] -- push webhook via ngrok --> J[Jenkins - host service]
        J -- push images --> DH[(Docker Hub)]
        J -- kubectl apply -k / rollout --> K8S
        J -- read secrets --> V[HashiCorp Vault]
    end

    subgraph K8S["minikube cluster"]
        direction LR
        FE[frontend\nnginx + React] -- /api --> API[api\nFastAPI]
        API -- crawl.submissions --> KF[(Kafka\nKRaft, 1 broker)]
        API -- read stats/jobs --> PG[(PostgreSQL)]
        SCH[scheduler] -- consume submissions + discovered --> KF
        SCH -- register / relay / reap --> PG
        SCH -- crawl.jobs, crawl.dlq --> KF
        W[crawler-worker xN] -- consume crawl.jobs --> KF
        W -- claim / results / throttle --> PG
        W -- crawl.discovered, crawl.dlq --> KF
        W -- HTTP GET --> TS[testsite\nsynthetic pages]
        W -- HTTP GET --> NET((Internet))
        KEDA[KEDA] -- watch lag of group crawler-workers --> KF
        KEDA -- scale 1..8 --> W
        FB[Filebeat DaemonSet] -- container logs --> LS
    end

    subgraph Host["Host platform stack (Docker Compose)"]
        LS[Logstash] --> ES[(Elasticsearch)] --> KB[Kibana]
        V
    end
```

### Deployment topology (single machine, 14 GB RAM)

| Where | What | Why |
|---|---|---|
| Host (systemd) | Jenkins 2.580.1, ngrok tunnel | Already installed; Jenkins needs host Docker for builds |
| Host (Docker Compose, "platform stack") | Elasticsearch, Logstash, Kibana, Vault | Keeps heavy, stateful tooling out of the cluster's memory budget; survives cluster rebuilds |
| minikube (Docker driver, native engine, ~5.5 GB / 4 CPU) | All application services, Kafka, PostgreSQL, KEDA, Filebeat, ingress-nginx, metrics-server | The thing being orchestrated/scaled |

Docker Desktop is installed but **must not be running** during demos (its VM costs RAM); everything uses the native engine at `/var/run/docker.sock`.

---

## 3. Components

| Service | Image | Tech | Responsibility | K8s kind / replicas |
|---|---|---|---|---|
| `frontend` | `lakshyakapoor/crawler-frontend` | React + Vite + TS, served by nginx | Submit URLs, browse jobs/results, stats, workers, DLQ, version footer; nginx proxies `/api` → `api` | Deployment, 2 |
| `api` | `lakshyakapoor/crawler-api` | FastAPI, asyncpg, aiokafka | Validate input syntax, create submission records, publish to `crawl.submissions`; read endpoints for UI; consumer-lag endpoint | Deployment, 2 (HPA CPU 2–4) |
| `scheduler` | `lakshyakapoor/crawler-scheduler` | Python asyncio, asyncpg, aiokafka | Normalize + dedup + register jobs; publish ready jobs (outbox relay); reap expired leases; retries & DLQ for reaped jobs | Deployment, 1 (safe at 2) |
| `crawler-worker` | `lakshyakapoor/crawler-worker` | Python asyncio, httpx, selectolax | Consume `crawl.jobs`, atomic claim, robots + throttle, fetch, extract, idempotent persist, publish discovered links | Deployment scaled by KEDA, 1–8 |
| `testsite` | `lakshyakapoor/crawler-testsite` | FastAPI | Deterministic synthetic website with configurable latency, flaky/broken/slow pages, robots.txt | Deployment, 1 |
| `db-migrate` | `lakshyakapoor/crawler-migrate` | Python + plain SQL files | Apply `db/migrations/*.sql` once per deploy | Job (per build) |
| Kafka | `apache/kafka` (pinned) | KRaft combined mode | Message broker | StatefulSet, 1, PVC 2 Gi |
| PostgreSQL | `postgres:16` (pinned) | — | Source of truth | StatefulSet, 1, PVC 2 Gi |

Shared Python code (config, DB pool, Kafka helpers, URL normalization, JSON logging, message schemas) lives in `libs/common` and is copied into each Python image at build time.

---

## 4. Data model (PostgreSQL)

```sql
submissions (
  id              uuid PK,
  created_at      timestamptz,
  total_urls      int,            -- as received
  invalid_urls    int,            -- rejected by API syntax check
  accepted        int DEFAULT 0,  -- newly registered by scheduler
  duplicates      int DEFAULT 0,  -- already known (dedup hit)
  max_depth       smallint,
  chunks_total    int,            -- Kafka messages the submission was split into
  chunks_done     int DEFAULT 0,
  status          text            -- RECEIVED | REGISTERED (all chunks registered)
)

submission_chunks (               -- makes a redelivered chunk a no-op (counters stay exact)
  submission_id uuid, chunk_no int, processed_at timestamptz,
  PRIMARY KEY (submission_id, chunk_no)
)

crawl_jobs (
  id               bigserial PK,
  url              text NOT NULL,          -- as first seen
  normalized_url   text NOT NULL,
  url_hash         char(64) NOT NULL UNIQUE, -- sha256(normalized_url): dedup constraint
  domain           text NOT NULL,
  status           text NOT NULL CHECK (status IN ('QUEUED','PROCESSING','COMPLETED','FAILED','SKIPPED')),
  attempts         smallint NOT NULL DEFAULT 0,
  max_attempts     smallint NOT NULL DEFAULT 3,
  depth            smallint NOT NULL DEFAULT 0,
  max_depth        smallint NOT NULL DEFAULT 0,
  submission_id    uuid NULL REFERENCES submissions,
  parent_job_id    bigint NULL REFERENCES crawl_jobs,
  available_at     timestamptz NOT NULL DEFAULT now(),  -- not eligible before this (retry backoff / throttle deferral)
  enqueued_at      timestamptz NULL,                    -- NULL = not yet published to Kafka (outbox flag)
  worker_id        text NULL,
  lease_token      uuid NULL,                           -- fencing token, new per claim
  lease_expires_at timestamptz NULL,
  last_error       text NULL,
  created_at, updated_at, started_at, finished_at timestamptz
)
-- partial indexes:
--   (available_at) WHERE status='QUEUED' AND enqueued_at IS NULL      -- relay scan
--   (lease_expires_at) WHERE status='PROCESSING'                       -- reaper scan
--   (status, finished_at)                                              -- stats/throughput

crawl_results (
  job_id           bigint PK REFERENCES crawl_jobs,  -- PK => idempotent insert
  final_url        text, http_status smallint, content_type text, content_length int,
  title            text, meta_description text, canonical_url text, language text,
  meta             jsonb,          -- og:*, robots meta, h1, etc.
  links            jsonb,          -- normalized outgoing links (capped at 500)
  links_count      int,
  links_published  boolean DEFAULT false,  -- outbox flag for discovered-link publication
  fetch_ms         int, worker_id text, fetched_at timestamptz
)

domains (
  domain           text PK,
  robots_txt       text NULL, robots_fetched_at timestamptz NULL,
  crawl_delay_ms   int NOT NULL DEFAULT 1000,   -- min spacing between requests, cluster-wide
  next_allowed_at  timestamptz NOT NULL DEFAULT now()
)

workers (                     -- heartbeat registry for the dashboard
  worker_id text PK, pod_name text, started_at timestamptz, last_seen timestamptz,
  jobs_completed int, jobs_failed int, in_flight int, status text  -- RUNNING | DRAINING | STOPPED
)

schema_migrations (version text PK, applied_at timestamptz)
```

Job state machine:

```
            register                claim (atomic)              persist (fenced)
 (none) ──────────────► QUEUED ─────────────────► PROCESSING ─────────────────► COMPLETED
                          ▲  ▲                      │   │  │
     retryable error,     │  │  lease expired       │   │  └── robots disallow ──► SKIPPED
     attempts < max ──────┘  └── (reaper) ──────────┘   │
                                                        └── attempts >= max or permanent error ──► FAILED (+ crawl.dlq)
 FAILED ──(manual retry from UI)──► QUEUED (attempts reset)
```

---

## 5. Kafka design

| Topic | Partitions | Key | Producer → Consumer (group) | Payload |
|---|---|---|---|---|
| `crawl.submissions` | 3 | submission_id | api → scheduler (`scheduler`) | `{submission_id, urls[≤500], max_depth}` |
| `crawl.jobs` | **8** | job_id | scheduler → worker (`crawler-workers`) | `{job_id, url, depth, enqueued_at}` |
| `crawl.discovered` | 3 | parent domain | worker → scheduler (`scheduler`) | `{parent_job_id, submission_id, depth, max_depth, urls[]}` |
| `crawl.dlq` | 1 | job_id | scheduler/worker → (Kibana/audit) | `{job_id, url, attempts, last_error, failed_at}` |

- Single broker, replication factor 1, `min.insync.replicas=1` (single-node constraint, documented).
- `crawl.jobs` keyed by **job_id, not domain**: the testsite is one domain, so domain keys would put all load on one partition and make the scaling demo impossible. Per-domain politeness is enforced in PostgreSQL instead (§7.4).
- Partition count of `crawl.jobs` (8) = KEDA `maxReplicaCount` (8): every replica owns ≥1 partition; more replicas would sit idle.
- Producers: `acks=all`, idempotent producer enabled, `linger.ms=10`.
- Consumers: `enable.auto.commit=false`, `auto.offset.reset=earliest`. Workers process a **sliding window** of `WORKER_CONCURRENCY` messages; a partition's offset is committed only past the contiguous prefix of finished messages (`crawler_worker/offsets.py`), so a slow page never blocks the others and a crash never skips unfinished work → at-least-once delivery. On partition revocation (scale-down, rebalance) a worker drains in-flight jobs for those partitions and commits before giving them up (aiokafka's eager rebalance; the drain makes it safe).
- Topics are created idempotently by a `kafka-init` Job (`--if-not-exists`).

---

## 6. Request flows

### 6.1 Submission
1. UI → `POST /api/v1/submissions {urls[], max_depth}` (≤10 000 URLs per request).
2. API checks syntax (scheme http/https, length ≤2048, parseable host), inserts a `submissions` row, publishes URL chunks of ≤500 to `crawl.submissions`, returns `202 {submission_id, total, invalid[]}`.
3. Scheduler consumes chunk → normalizes (§7.1) → one statement:
   `INSERT INTO crawl_jobs (...) SELECT ... ON CONFLICT (url_hash) DO NOTHING RETURNING id` → updates `submissions.accepted/duplicates` in the **same transaction** → commits Kafka offset.
4. Relay publishes the new rows (§6.3). UI polls `GET /api/v1/submissions/{id}` to show accepted vs duplicate counts.

### 6.2 Crawl (worker, per message)
1. **Claim** (atomic, fenced):
   ```sql
   UPDATE crawl_jobs
      SET status='PROCESSING', worker_id=$w, lease_token=gen_random_uuid(),
          lease_expires_at=now()+$lease, attempts=attempts+1, started_at=now()
    WHERE id=$job AND available_at<=now() AND attempts<max_attempts
      AND (status='QUEUED' OR (status='PROCESSING' AND lease_expires_at<now()))
   RETURNING lease_token, attempts, url, depth, max_depth;
   ```
   0 rows → duplicate/stale delivery → log `claim_conflict`, ack, done.
2. **robots.txt** from `domains` cache (TTL 1 h, refreshed by whichever worker finds it stale). Disallowed → `SKIPPED`.
3. **Throttle slot** (§7.4). If the slot is >10 s away → release job back to `QUEUED` with `available_at=slot`, `enqueued_at=NULL`, attempts not counted → ack.
4. **Renew the lease** (fenced) to cover the fetch, then **fetch** with httpx: timeout 15 s, ≤5 redirects (each hop re-checked), body cap 2 MB, UA `SPE-Crawler/1.0 (+repo URL)`, SSRF guard (§10).
5. **Extract** (HTML only): title, meta description, canonical, language, og:* / robots meta / first h1, absolute normalized links (dedup, cap 500).
6. **Persist** in one transaction, fenced by the lease token:
   ```sql
   INSERT INTO crawl_results (...) VALUES (...)
     ON CONFLICT (job_id) DO UPDATE ...;   -- one row per job; replaced only by a manual retry of a FAILED job
   UPDATE crawl_jobs SET status='COMPLETED', finished_at=now(), lease_token=NULL
    WHERE id=$job AND lease_token=$token;   -- 0 rows => lease lost => ROLLBACK, log lease_lost
   ```
7. If `depth < max_depth`: publish links to `crawl.discovered`, then set `links_published=true`.
8. After the whole poll batch is resolved → commit offsets.

Errors: retryable (timeout, connection error, 5xx, 429) → `QUEUED` with `available_at = now() + 5s·2^(attempts-1) ± jitter`, `enqueued_at=NULL`. Attempts exhausted or permanent (DNS failure, unsupported scheme, SSRF-blocked) → `FAILED` + message on `crawl.dlq`. HTTP 4xx (except 429) are **successful crawls** recorded with their status.

### 6.3 Scheduler background loops (every 2 s, safe with N replicas)
- **Outbox relay**: `SELECT id,url,depth FROM crawl_jobs WHERE status='QUEUED' AND enqueued_at IS NULL AND available_at<=now() ORDER BY available_at LIMIT 500 FOR UPDATE SKIP LOCKED` → publish → `SET enqueued_at=now()`. Covers: first publication, retries after backoff, throttle deferrals, reaped jobs, and a crash between DB commit and Kafka publish.
- **Lease reaper**: `PROCESSING` rows with `lease_expires_at < now()` → `QUEUED`/`enqueued_at=NULL` (or `FAILED` + DLQ if attempts exhausted).
- **Link relay**: `crawl_results` with `links_published=false` older than 30 s → republish to `crawl.discovered` (registration is idempotent).
- **Stuck jobs**: `QUEUED` rows published more than 15 min ago but never claimed (lost message) are published again.
- **Backpressure**: the relay only publishes while fewer than `MAX_IN_FLIGHT` (default 5 000) jobs are published-but-unclaimed (`status='QUEUED' AND enqueued_at IS NOT NULL`, ≈ the Kafka backlog); the DB absorbs the rest.

---

## 7. Distributed-systems mechanisms (requirement → mechanism)

| Requirement | Mechanism |
|---|---|
| Async communication / producer–consumer | Four Kafka topics; api, scheduler and workers never call each other synchronously |
| Partition-based distribution / parallelism | `crawl.jobs` 8 partitions, consumer group `crawler-workers`, cooperative-sticky rebalancing |
| URL deduplication | Normalization (§7.1) + `UNIQUE(url_hash)` + `ON CONFLICT DO NOTHING` |
| Atomic claiming / race prevention | Single conditional `UPDATE … RETURNING` (row-level lock; exactly one winner) |
| Safe multi-replica scheduler | `FOR UPDATE SKIP LOCKED` in relay/reaper scans |
| Fault recovery | Leases + reaper + outbox relay; uncommitted offsets redelivered after rebalance |
| Zombie-worker protection | Per-claim `lease_token` fencing on every write |
| Idempotent processing | `crawl_results.job_id` PK + `ON CONFLICT DO NOTHING`; idempotent registration of discovered links |
| Retry limits / DLQ | `attempts`/`max_attempts` (env `MAX_ATTEMPTS`, default 3), exponential backoff, `crawl.dlq` + `FAILED` |
| Backpressure | Bounded `max.poll.records`, per-pod concurrency semaphore, throttle deferral, relay lag cap, API batch limit |
| Horizontal scaling | KEDA Kafka scaler on consumer lag (§8.3) |
| Graceful scale-down | SIGTERM → stop polling, finish in-flight, commit, leave group, `workers.status=STOPPED` (grace 30 s) |

### 7.1 URL normalization
Lowercase scheme and host; IDNA-encode host; drop default ports (`:80`, `:443`); remove fragment; resolve `.`/`..`; empty path → `/`; sort query parameters; drop tracking params (`utm_*`, `gclid`, `fbclid`, `mc_*`); percent-encoding normalized to uppercase hex; reject non-http(s) and length > 2048.

### 7.2 Leases
`LEASE_SECONDS` default 30 (20 in the minikube overlay, for quick crash-recovery demos). Right before fetching, the worker renews its lease to `LEASE_SECONDS + 2 × fetch timeout`, so a slow page cannot outlive its lease; a crashed worker's jobs are recovered within that window.

### 7.3 Worker concurrency
Each pod keeps at most `WORKER_CONCURRENCY=4` jobs in flight (sliding window, §5) and ≤2 requests per domain per pod (overridable per domain, §7.4).

### 7.4 Cluster-wide per-domain rate limiting (in PostgreSQL)
```sql
UPDATE domains
   SET next_allowed_at = greatest(next_allowed_at, now()) + make_interval(secs => crawl_delay_ms/1000.0)
 WHERE domain=$d
RETURNING next_allowed_at - make_interval(secs => crawl_delay_ms/1000.0) AS my_slot;
```
Each worker reserves the next slot atomically and sleeps until it. `crawl_delay_ms` = max(default 1000 ms, robots `Crawl-delay`). `DOMAIN_OVERRIDES=host:delay_ms:concurrency` overrides both (the in-cluster testsite uses `testsite:0:4` so load demos measure the crawler, not the throttle).

---

## 8. Kubernetes design

### 8.1 Layout
- Namespaces: `crawler` (app, Kafka, Postgres), `keda`, `logging` (Filebeat), `ingress-nginx` (addon).
- Manifests: **Kustomize** (`deploy/k8s/base` + `overlays/minikube`). Helm used only to install KEDA. Every pod sets `enableServiceLinks: false` (injected `KAFKA_PORT`/`POSTGRES_PORT` variables would otherwise clash with the apps' and the Kafka image's configuration).
- `deploy/k8s/deploy.sh` is the single deploy path (Jenkins and manual): data tier (`-l tier=data`) → `db-migrate` Job → app tier → `rollout status`.
- Ingress `crawler.local` → `frontend`; `/etc/hosts` entry pointing at `minikube ip` (added by Ansible).
- Config via ConfigMap `crawler-config`; secrets via Secret `crawler-secrets` created by Jenkins from Vault (never committed).

### 8.2 Workload settings
| Workload | Requests / limits | Probes | Update strategy |
|---|---|---|---|
| api | 100m/128Mi – 500m/256Mi | readiness `/readyz` (DB + Kafka), liveness `/healthz` | RollingUpdate maxSurge 1, maxUnavailable 0 |
| frontend | 20m/32Mi – 200m/64Mi | readiness/liveness `GET /` | RollingUpdate 1/0 |
| scheduler | 50m/128Mi – 300m/256Mi | liveness `:8081/healthz` (loop heartbeat) | RollingUpdate 1/0 |
| crawler-worker | 100m/128Mi – 500m/256Mi | readiness/liveness `:8081/healthz`; preStop drain | RollingUpdate 25%/0; terminationGracePeriod 30 s |
| testsite | 50m/64Mi – 300m/128Mi | `/healthz` | RollingUpdate |
| kafka | 250m/768Mi – 1/1Gi (heap 512m) | TCP 9092 | StatefulSet |
| postgres | 100m/256Mi – 500m/512Mi | `pg_isready` | StatefulSet |

### 8.3 Autoscaling
- **KEDA ScaledObject** `crawler-worker`: Kafka trigger, `bootstrapServers=kafka.crawler.svc.cluster.local:9092`, `consumerGroup=crawler-workers`, `topic=crawl.jobs`, `lagThreshold=20`, `activationLagThreshold=5`, `allowIdleConsumers=false`, `minReplicaCount=1`, `maxReplicaCount=8`; HPA behavior: scale-up immediate (+4 pods / 15 s), scale-down stabilization 60 s then −2 pods / 30 s. (Measured: 1 → 8 pods within 20 s of a 5 000-job backlog; ~57 jobs/s at 8 pods vs ~7 jobs/s at 1.)
- **HPA** (CPU 70 %) on `api`, 2–4 replicas — covers the course's "Kubernetes HPA" advanced-feature mark explicitly (KEDA also produces an HPA under the hood).
- To make lag build up visibly, testsite pages have 300–800 ms artificial latency.

### 8.4 Seamless updates
- Image tags `<build>-<shortsha>`, never `latest`; `imagePullPolicy: IfNotPresent`.
- Rolling updates with maxUnavailable 0 + readiness probes ⇒ zero-downtime.
- Frontend: Vite content-hashed assets (`Cache-Control: immutable`) + `index.html` served with `no-cache` ⇒ one browser refresh shows the new version. Footer shows frontend build and `GET /api/v1/version` (api build).

---

## 9. API (v1)

| Method | Path | Purpose |
|---|---|---|
| POST | `/api/v1/submissions` | Submit URLs `{urls[], max_depth}` → 202 |
| GET | `/api/v1/submissions/{id}` | Accepted / duplicate / invalid counts |
| GET | `/api/v1/jobs?status=&domain=&q=&page=&size=` | Paginated job list |
| GET | `/api/v1/jobs/{id}` | Job + result + links |
| POST | `/api/v1/jobs/{id}/retry` | Requeue a FAILED job |
| GET | `/api/v1/stats` | Counts by status, throughput (1/5/15 min), avg fetch time, error rate |
| GET | `/api/v1/stats/timeseries?minutes=30` | Completed/failed per 10 s bucket (dashboard chart) |
| GET | `/api/v1/workers` | Heartbeat table (pods appear/disappear as KEDA scales) |
| GET | `/api/v1/queue` | Kafka consumer lag per partition for `crawler-workers` |
| POST | `/api/v1/loadgen` | Generate N testsite URLs (demo helper; disabled unless `ENABLE_LOADGEN=true`) |
| GET | `/api/v1/version`, `/healthz`, `/readyz` | Build info and probes |

Frontend pages: **Overview** (stat cards, throughput chart, lag gauge, live worker table), **Submit** (textarea / file upload / load generator), **Jobs** (filterable table), **Job detail**, **Dead letters** (FAILED + retry). Polling every 2 s via TanStack Query.

---

## 10. Security

- **Secrets**: HashiCorp Vault (host, file storage, KV v2) holds DB credentials; Jenkins logs in with a read-only **AppRole** (policy `jenkins-crawler`: read `secret/data/crawler/*`) via the HashiCorp Vault plugin and applies `crawler-secrets`. Docker Hub / GitHub creds stay in Jenkins credentials (`dockerhub-creds`, `github-creds`). The source of the DB password is the **Ansible Vault**-encrypted `group_vars/all/vault.yml`; Vault's unseal key/root token and the AppRole secret are written by Ansible to gitignored 0600 files.
- **Least-privilege deploys**: Jenkins' kubeconfig is a ServiceAccount token bound to `admin` in the `crawler` namespace only (+ KEDA ScaledObjects); Ansible verifies it cannot create resources in `kube-system`.
- **SSRF guard**: workers resolve DNS and refuse private / loopback / link-local / cluster CIDRs unless the host is in `CRAWL_ALLOWLIST` (testsite only) — workers can't be used to probe Postgres/Kafka/Vault.
- Containers run as non-root, read-only root filesystem where possible; images scanned with Trivy in CI (report, non-blocking).
- Politeness: robots.txt honored, identifiable user agent, per-domain rate limit, body size cap.

---

## 11. Observability (ELK)

- Every service logs **one JSON object per line** to stdout: `ts, level, service, version, pod, event, job_id, submission_id, url, domain, worker_id, attempt, http_status, duration_ms, error`.
- Key events: `submission_received`, `jobs_registered`, `duplicates_skipped`, `job_published`, `job_claimed`, `claim_conflict`, `fetch_done`, `job_completed`, `job_retry_scheduled`, `job_failed_dlq`, `lease_lost`, `lease_reaped`, `robots_disallowed`, `throttle_deferred`, `worker_started`, `worker_draining`, `worker_stopped`.
- Pipeline: Filebeat DaemonSet (k8s autodiscover for namespaces `crawler` and `keda`) → Logstash on host `host.minikube.internal:5044` (JSON lines parsed into `app.*`, `@timestamp` from `app.ts`, level inferred for non-JSON lines) → Elasticsearch index `crawler-logs-YYYY.MM.dd` (typed by `observability/elasticsearch/index-template.json`) → Kibana.
- Kibana saved objects are generated by `observability/kibana/build_dashboards.py` into `crawler-dashboards.ndjson` and imported by Ansible:
  1. **Crawling activity** — completions over time, split by pod; top domains; status codes.
  2. **Workers & scaling** — unique worker pods over time, worker start/stop events, claim conflicts.
  3. **Failures** — retries, DLQ entries, lease reaps, error messages table.
  4. **Throughput & latency** — jobs/min, p50/p95 `duration_ms`.
  5. **Application errors** — `level:ERROR` across services.

---

## 12. Repository layout

```
distributed-web-crawler/
├── services/
│   ├── api/            (app/, tests/, Dockerfile, requirements.txt)
│   ├── scheduler/
│   ├── worker/
│   ├── testsite/
│   └── frontend/       (Vite React TS, nginx.conf, Dockerfile)
├── libs/common/        shared Python package (crawler_common)
├── db/migrations/      001_init.sql, ...  (+ migrate runner image)
├── deploy/
│   ├── compose/        docker-compose.yml (app dev/CI env), ci.override.yml
│   ├── platform/       docker-compose.yml (ELK + Vault on the host), vault/config.hcl
│   ├── k8s/            base/, overlays/minikube, jobs/db-migrate.yaml, deploy.sh, smoke-test.sh
│   └── ansible/        inventory/, group_vars/, roles/, site.yml, ...
├── observability/      logstash/pipeline, filebeat/, kibana/*.ndjson
├── ci/                 changed-services.sh, integration-tests.sh (used by the Jenkinsfile)
├── scripts/            demo_*.sh (one per required demonstration)
├── tests/integration/  claim race, dedup, idempotency, lease recovery (against compose stack)
├── Jenkinsfile
├── Makefile
└── docs/               ARCHITECTURE.md, IMPLEMENTATION_PLAN.md, DEMO_RUNBOOK.md, JENKINS_SETUP.md
```

### Ansible roles
| Role | Does |
|---|---|
| `common` | Base packages (curl, jq, git, python3-venv, conntrack), sysctl (`vm.max_map_count=262144` for ES) |
| `docker` | Ensure Docker Engine + compose plugin, add users (`lakshya-kapoor`, `jenkins`) to `docker` group |
| `k8s_tools` | Pinned, checksum-verified kubectl, helm, minikube binaries |
| `minikube` | Start profile (4 CPU, 5.5 GB, Kubernetes v1.36.4), enable `ingress`, `metrics-server`; `/etc/hosts` entry `crawler.local` |
| `keda` | Helm install KEDA (pinned chart) into `keda` |
| `cluster_bootstrap` | Namespaces, `jenkins-deployer` ServiceAccount + namespace-scoped RBAC, kubeconfig for the `jenkins` user (verified with `kubectl auth can-i`) |
| `platform_stack` | ELK + Vault via Compose on the host; Elasticsearch index template |
| `vault_bootstrap` | Init/unseal Vault, KV v2, DB secret, read-only policy + AppRole for Jenkins |
| `logging_agent` | Filebeat DaemonSet |
| `kibana_dashboards` | Import data view, saved searches and dashboards |
| `jenkins_job` | (optional, with an API token) create the `vault-approle` credential and the pipeline job |

Playbook: `site.yml` with tags `host`, `cluster`, `platform`, `vault`, `filebeat`, `dashboards`, `jenkins` to run individual layers. Inventory targets `localhost` by default; a `deploy_hosts` group allows the same roles to prepare a remote VM.

---

## 13. Technology versions & decisions log

| # | Decision | Rationale |
|---|---|---|
| D1 | Python 3.12 slim base images | Stable wheels for asyncpg/selectolax; host's 3.14 not used in containers |
| D2 | asyncpg with explicit SQL (no ORM) | Atomic claim/fencing SQL stays visible and reviewable |
| D3 | aiokafka | Native asyncio; manual commits |
| D4 | Plain SQL migrations + tiny runner | Simpler than Alembic for 3–4 migrations |
| D5 | Scheduler is the only writer of new jobs | Single registration path for submissions and discovered links |
| D6 | Kafka keyed by job_id; politeness in Postgres | Even partition load even with a single domain |
| D7 | Outbox-style `enqueued_at` flag instead of Kafka transactions | Same guarantees with far less machinery; Kafka duplicates are harmless due to atomic claims |
| D8 | ELK + Vault on host, not in cluster | RAM budget; survives `minikube delete` |
| D9 | Kafka via raw manifests (`apache/kafka`, KRaft) | Bitnami images/charts no longer freely available; Strimzi too heavy |
| D10 | Kustomize for app manifests, Helm only for KEDA | No templating language to learn; image tags set by Jenkins with `kustomize edit set image` |
| D11 | crawl.jobs partitions = max replicas = 8 | RAM budget; idle consumers avoided |
| D12 | Exact image/chart versions pinned (table below) | Reproducible builds |
| D13 | selectolax **lexbor** backend | The modest backend was removed in selectolax 1.0 |
| D14 | Sliding in-flight window + contiguous offset commits (instead of batch-then-commit) | Head-of-line blocking halved throughput in testing; window restored the theoretical rate |
| D15 | Kubernetes v1.36.4 | Newest version KEDA 2.21 is tested against (1.34–1.36) |

### Pinned versions

| Component | Version |
|---|---|
| Python base image | `python:3.12.15-slim-bookworm` |
| Node / nginx | `node:22.24.0-alpine3.24` / `nginx:1.30.9-alpine` |
| React / Vite / Vitest / TypeScript | 19.3.1 / 7.3.8 / 4.0.18 / 5.9.3 |
| FastAPI / asyncpg / aiokafka / httpx | 0.167.0 / 0.32.0 / 0.15.0 / 0.29.0 |
| PostgreSQL / Kafka | `postgres:16.16-alpine` / `apache/kafka:4.2.2` (KRaft) |
| Kubernetes / kubectl / minikube / Helm | v1.36.4 / v1.36.4 / v1.39.0 / v4.3.3 |
| KEDA (Helm chart) | 2.21.1 |
| Elasticsearch / Logstash / Kibana / Filebeat | 8.19.26 |
| Vault | `hashicorp/vault:2.1.2` |
| Trivy | `aquasec/trivy:0.75.0` |
