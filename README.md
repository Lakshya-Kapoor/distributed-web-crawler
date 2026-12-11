# Distributed Auto-Scaling Web Crawler

A fault-tolerant, horizontally scalable web crawler: URLs are submitted through a React dashboard,
distributed through Apache Kafka to a pool of crawler workers on Kubernetes that **KEDA scales on
Kafka consumer lag**, with PostgreSQL as the single source of truth for job state. Delivered by a
Jenkins CI/CD pipeline, provisioned with Ansible, observed through the ELK stack.

CSE 816 Software Production Engineering — final project (domain: Big Data / distributed data ingestion).

- Design: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)
- Plan & status: [docs/IMPLEMENTATION_PLAN.md](docs/IMPLEMENTATION_PLAN.md)
- Demo runbook: [docs/DEMO_RUNBOOK.md](docs/DEMO_RUNBOOK.md)

## Components

| Path | What |
|---|---|
| `services/api` | FastAPI: submissions, jobs, stats, workers, Kafka lag |
| `services/scheduler` | Normalises + deduplicates URLs, registers jobs, outbox relay, lease reaper |
| `services/worker` | Kafka consumer: atomic claim, robots.txt, per-domain throttling, fetch, extract, fenced persist |
| `services/testsite` | Synthetic website (latency, flaky/broken/slow pages) for load and failure demos |
| `services/frontend` | React dashboard served by nginx |
| `libs/common` | Shared Python: config, JSON logging, URL normalisation, job-state SQL, messages |
| `db/` | SQL migrations and their runner |
| `deploy/compose` | Local stack (Docker Compose) |
| `deploy/k8s` | Kubernetes manifests (Kustomize), KEDA ScaledObject, HPA |
| `deploy/ansible` | Host/cluster provisioning roles |
| `observability/` | Filebeat, Logstash pipeline, Kibana dashboards |
| `Jenkinsfile` | CI/CD pipeline |

## Run locally

Requires Docker with the Compose plugin.

```bash
make up        # build + start; dashboard on http://localhost:3000
make itest     # integration tests against the running stack
make unit-test # every unit-test suite, inside its Docker test stage
make down      # stop (make clean also deletes data)
```

Credentials come from `.env` (created from `.env.example` on first `make up`); nothing secret is committed.
