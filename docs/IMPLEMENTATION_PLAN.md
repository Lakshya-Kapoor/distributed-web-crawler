# Implementation Plan

Companion to [ARCHITECTURE.md](ARCHITECTURE.md). Each phase ends with a verifiable exit criterion; we don't start a phase until the previous one's criterion passes.

## Phase overview

| Phase | Deliverable | Exit criterion | Status (2026-12-11) |
|---|---|---|---|
| 0. Repo skeleton | Layout, `.gitignore`, Makefile, README, docs; git init + push to `main` | Webhook delivery reaches Jenkins (job may be a no-op) | Done |
| 1. Core app on Docker Compose | libs/common, migrations, scheduler, worker, api, testsite, frontend | `make up` → submit 1 000 testsite URLs in UI → all COMPLETED with titles; duplicates counted | Done |
| 2. Tests | Unit + integration suites | `make test` green; integration proves claim race, dedup, idempotent persist, lease recovery, DLQ | Done (14 integration + 75 unit tests) |
| 3. Ansible bootstrap | Roles from ARCHITECTURE §12 | `ansible-playbook site.yml -K --ask-vault-pass` on this machine yields: minikube up, KEDA running, ELK + Vault up, `sudo -u jenkins kubectl get nodes` works | Done; sudo layers (`host`, `cluster` RBAC) run by operator |
| 4. Kubernetes deploy | Kustomize base/overlays, ScaledObject, HPA, Ingress, kafka-init/migrate Jobs | `kubectl apply -k deploy/k8s/overlays/minikube` → `http://crawler.local` works; 5 000-URL load scales workers 1 → 8 → 1 | Done (scaling 1→8→1 verified) |
| 5. Jenkins CI/CD | `Jenkinsfile`, pipeline job wired to webhook | Commit changing the frontend footer text → visible at `crawler.local` after refresh, no manual steps | Pending Jenkins credential + job |
| 6. ELK | Filebeat DaemonSet, Logstash pipeline, 5 Kibana dashboards | Dashboards show live data during a load run, including a killed worker | Done |
| 7. Demo hardening | `scripts/demo_*.sh`, `docs/DEMO_RUNBOOK.md`, report material | Full 9-demo dry run in one sitting, < 25 min | Scripts + runbook done; full dry run pending |

## Phase 1 detail — build order inside the app

1. `libs/common`: settings (pydantic-settings, env-only), JSON logger, asyncpg pool, Kafka producer/consumer factories, `normalize_url()`, message schemas (pydantic).
2. `db/migrations/001_init.sql` + runner.
3. `testsite` (needed to test everything else deterministically).
4. `scheduler`: submissions consumer → registration; relay; reaper; link relay.
5. `worker`: consumer loop → claim → robots → throttle → fetch → extract → persist → discovered; heartbeat; graceful drain; health server.
6. `api`: endpoints from ARCHITECTURE §9.
7. `frontend`: Overview, Submit, Jobs, Job detail, Dead letters, version footer.
8. `deploy/compose/docker-compose.yml`: postgres, kafka (+ init), all services, worker `deploy.replicas: 3`.

## Testing strategy

| Level | Where it runs | Covers |
|---|---|---|
| Unit (pytest) | Jenkins, inside each service's Docker `test` stage | URL normalization table tests, HTML extraction fixtures, robots parsing, retry/backoff classification, API validation |
| Frontend (vitest) | Jenkins, `node:22` container | Components render, API client |
| Integration (pytest + compose) | Jenkins on `main`, ephemeral compose project `ci-${BUILD_NUMBER}` | 50 concurrent claimers on one job → exactly 1 winner; same URL in 20 spellings → 1 row; double persist → 1 result; lease expiry → reaper → re-processed; always-500 page → FAILED + DLQ message |
| Smoke | Jenkins after deploy | `GET /api/v1/version` returns the new build; submit 3 testsite URLs → COMPLETED within 60 s |

## Jenkins pipeline (`Jenkinsfile`, declarative)

Trigger: `githubPush()` (GitHub hook trigger for GITScm polling) on `main`.

1. **Checkout** — `checkout scm`; compute `TAG=${BUILD_NUMBER}-${GIT_COMMIT[0..6]}`.
2. **Detect changes** — `git diff --name-only $GIT_PREVIOUS_SUCCESSFUL_COMMIT HEAD` → set of services to build. Changes under `libs/common` or `db/` mark all Python services; changes to `deploy/` or `Jenkinsfile` only trigger deploy. First build / unknown previous commit → build all.
3. **Test** (parallel per changed service) — unit tests in containers; JUnit reports published.
4. **Integration test** — compose-based suite (skippable with a parameter for quick iterations).
5. **Build images** (parallel) — `docker build --build-arg VERSION=$TAG` → `lakshyakapoor/crawler-<svc>:$TAG`.
6. **Scan** — Trivy (containerized) report archived; non-blocking.
7. **Push** — `docker.withRegistry(..., 'dockerhub-creds')`.
8. **Deploy** — read DB creds from Vault (AppRole) → apply `crawler-secrets`; for unchanged services reuse the image currently running (read via `kubectl get deploy -o jsonpath`); `kustomize edit set image` in a workspace copy; `kubectl apply -k`; run `db-migrate-$TAG` Job and wait; `kubectl rollout status` for every Deployment (timeout 180 s).
9. **Smoke test** — as above.
10. **Post** — on failure after deploy: `kubectl rollout undo` for changed Deployments; always: `docker image prune` of old build images, archive artifacts.

## Resource budget (14 GB host)

| Consumer | Budget |
|---|---|
| OS + desktop + browser | ~3.5 GB |
| Jenkins (host) | ~1.0 GB |
| ELK (ES heap 1 g, Logstash heap 384 m, Kibana) + Vault | ~2.8 GB |
| minikube node (`--memory 5632`) | 5.5 GB (pods request ≈ 3.8 GB at 8 workers) |
| Headroom | ~1 GB |

CI integration tests run a second Postgres + Kafka briefly (~1 GB). If memory is short during a demo: lower `maxReplicaCount` to 6 and `crawl.jobs` partitions stay at 8 (idle partitions are harmless).

## Demo → mechanism map

| # | Demo (from requirements) | How we show it | Script |
|---|---|---|---|
| 1 | Batch distributed across workers | Load generator 2 000 URLs; Overview worker table + Kibana "completions by pod" | `demo_batch.sh` |
| 2 | Scale-up on lag | 5 000 URLs; `kubectl get hpa,pods -w` + lag gauge in UI | `demo_scale.sh` |
| 3 | Scale-down | Let backlog drain; pods drop to 1 after cooldown | (same) |
| 4 | Kill a worker | `kubectl delete pod --force` mid-run; jobs reaped after lease (20 s in demo overlay) and completed; Kibana `lease_reaped` | `demo_kill_worker.sh` |
| 5 | Duplicate URLs | Submit list with 20 spellings of the same URLs → submission shows `duplicates`; `SELECT count(*)` | `demo_dedup.sh` |
| 6 | Safe concurrent claiming | Re-publish already-claimed job ids to Kafka → `claim_conflict` logs, no double results; integration test output | `demo_claims.sh` |
| 7 | Results & stats in UI | Overview + Jobs + Job detail | — |
| 8 | Jenkins auto-deploy | Change footer tagline, push, watch pipeline, refresh | — |
| 9 | Kibana | Five dashboards | — |

## Workstreams (for splitting across the team)

- **A — Core services**: libs/common, scheduler, worker, testsite, migrations, integration tests.
- **B — API & frontend**: api service, React dashboard.
- **C — Platform**: Ansible roles, Kubernetes manifests, KEDA, Vault.
- **D — Delivery & observability**: Jenkinsfile, ELK pipeline and dashboards, demo scripts, report.

Interfaces between workstreams are fixed by ARCHITECTURE §4 (schema), §5 (topics/messages) and §9 (API), so they can proceed in parallel after Phase 0.

## Risks

| Risk | Mitigation |
|---|---|
| RAM exhaustion with everything up | Budget above; demo overlay with smaller limits; Docker Desktop kept off |
| ngrok URL/tunnel down during demo | Static domain already reserved; fallback: "Build Now" + SCM polling `H/2 * * * *` |
| Internet sites slow/blocked during demo | All scaling/fault demos use in-cluster testsite; real sites only for demo 7 |
| Workers drain too fast to show scaling | testsite latency + `lagThreshold=20`; tunable via ConfigMap |
| Elasticsearch fails on low `vm.max_map_count` | Set by `common` role |
