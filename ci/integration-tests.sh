#!/usr/bin/env bash
# Runs the integration suite against a throw-away Compose stack (no published ports).
#   ci/integration-tests.sh <project-name>
set -euo pipefail
PROJECT="${1:-ci-$$}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
ENV_FILE="$(mktemp)"
cat > "$ENV_FILE" <<ENV
TAG=$PROJECT
POSTGRES_DB=crawler
POSTGRES_USER=crawler
POSTGRES_PASSWORD=$(openssl rand -hex 16)
WORKER_REPLICAS=2
ENV
compose() {
  docker compose -p "$PROJECT" --env-file "$ENV_FILE" \
    -f "$ROOT/deploy/compose/docker-compose.yml" -f "$ROOT/deploy/compose/ci.override.yml" "$@"
}
cleanup() {
  compose --profile test down -v --remove-orphans >/dev/null 2>&1 || true
  docker images --format '{{.Repository}}:{{.Tag}}' | grep ":$PROJECT\$" | xargs -r docker rmi -f >/dev/null 2>&1 || true
  rm -f "$ENV_FILE"
}
trap cleanup EXIT

mkdir -p "$ROOT/reports"
compose up -d --build --wait api scheduler worker testsite
compose --profile test run --rm --build --user "$(id -u):$(id -g)" -v "$ROOT/reports:/reports" itest
