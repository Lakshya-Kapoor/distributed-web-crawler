#!/usr/bin/env bash
# Deploy (or upgrade) the crawler into Kubernetes. Used by Jenkins and for manual deploys.
#
#   IMAGE_TAG=42-abc1234 deploy/k8s/deploy.sh
#
# Environment:
#   IMAGE_TAG        tag used for every service unless overridden
#   TAG_<SERVICE>    per-service tag (API, SCHEDULER, WORKER, TESTSITE, FRONTEND, MIGRATE);
#                    "keep" keeps the tag currently running in the cluster (MIGRATE: "keep"/"skip" skips migrations)
#   REGISTRY         image prefix (default: lakshyakapoor)
#   OVERLAY          kustomize overlay (default: minikube)
#
# Order: data tier (config, PostgreSQL, Kafka, topics) -> schema migration Job -> app tier -> wait for rollouts.
set -euo pipefail

NS=crawler
REGISTRY="${REGISTRY:-lakshyakapoor}"
OVERLAY="${OVERLAY:-minikube}"
HERE="$(cd "$(dirname "$0")" && pwd)"
TIMEOUT="${ROLLOUT_TIMEOUT:-300s}"

log() { printf '\n==> %s\n' "$*"; }
die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }

current_tag() {  # deployment -> tag of its first container image (empty if absent)
  kubectl -n "$NS" get deployment "$1" -o jsonpath='{.spec.template.spec.containers[0].image}' 2>/dev/null | sed -n 's/.*://p'
}

resolve_tag() {  # service-key deployment-name
  local var="TAG_$1" tag
  tag="${!var:-${IMAGE_TAG:-}}"
  if [[ -z "$tag" || "$tag" == "keep" ]]; then
    tag="$(current_tag "$2")"
  fi
  [[ -n "$tag" ]] || die "no image tag for $2 (set IMAGE_TAG or TAG_$1)"
  echo "$tag"
}

kubectl get namespace "$NS" >/dev/null || die "namespace $NS missing (run the Ansible cluster_bootstrap role)"
kubectl -n "$NS" get secret crawler-secrets >/dev/null || die "secret crawler-secrets missing (Jenkins creates it from Vault)"

declare -A TAGS=(
  [api]="$(resolve_tag API api)"
  [scheduler]="$(resolve_tag SCHEDULER scheduler)"
  [worker]="$(resolve_tag WORKER crawler-worker)"
  [testsite]="$(resolve_tag TESTSITE testsite)"
  [frontend]="$(resolve_tag FRONTEND frontend)"
)
MIGRATE_TAG="${TAG_MIGRATE:-${IMAGE_TAG:-skip}}"

BUILD_DIR="$HERE/.build/$$"
trap 'rm -rf "$BUILD_DIR"' EXIT
mkdir -p "$BUILD_DIR"
{
  echo "apiVersion: kustomize.config.k8s.io/v1beta1"
  echo "kind: Kustomization"
  echo "resources: [../../overlays/$OVERLAY]"
  echo "images:"
  for svc in api scheduler worker testsite frontend; do
    echo "  - { name: lakshyakapoor/crawler-$svc, newName: $REGISTRY/crawler-$svc, newTag: \"${TAGS[$svc]}\" }"
  done
} > "$BUILD_DIR/kustomization.yaml"

log "Images"
for svc in api scheduler worker testsite frontend; do printf '  %-10s %s/crawler-%s:%s\n' "$svc" "$REGISTRY" "$svc" "${TAGS[$svc]}"; done
printf '  %-10s %s\n' migrate "$MIGRATE_TAG"

log "Data tier: config, PostgreSQL, Kafka"
kubectl -n "$NS" delete job kafka-init --ignore-not-found --wait=true >/dev/null
kubectl apply -k "$BUILD_DIR" -l tier=data
kubectl -n "$NS" rollout status statefulset/postgres --timeout="$TIMEOUT"
kubectl -n "$NS" rollout status statefulset/kafka --timeout="$TIMEOUT"
kubectl -n "$NS" wait --for=condition=complete job/kafka-init --timeout="$TIMEOUT"

if [[ "$MIGRATE_TAG" != "skip" && "$MIGRATE_TAG" != "keep" ]]; then
  log "Schema migrations ($REGISTRY/crawler-migrate:$MIGRATE_TAG)"
  CONFIGMAP="$(kubectl -n "$NS" get configmap -l tier=data -o name --sort-by=.metadata.creationTimestamp \
    | sed -n 's#^configmap/\(crawler-config-.*\)#\1#p' | tail -1)"
  [[ -n "$CONFIGMAP" ]] || die "crawler-config ConfigMap not found"
  kubectl -n "$NS" delete job db-migrate --ignore-not-found --wait=true >/dev/null
  sed -e "s#image: IMAGE#image: $REGISTRY/crawler-migrate:$MIGRATE_TAG#" \
      -e "s#name: CONFIGMAP#name: $CONFIGMAP#" "$HERE/jobs/db-migrate.yaml" | kubectl apply -f -
  if ! kubectl -n "$NS" wait --for=condition=complete job/db-migrate --timeout=180s; then
    kubectl -n "$NS" logs job/db-migrate --tail=50 || true
    die "database migration failed"
  fi
  kubectl -n "$NS" logs job/db-migrate --tail=5
fi

log "App tier"
kubectl apply -k "$BUILD_DIR"

log "Waiting for rollouts"
for d in api scheduler crawler-worker testsite frontend; do
  kubectl -n "$NS" rollout status "deployment/$d" --timeout="$TIMEOUT"
done

log "Deployed"
kubectl -n "$NS" get deployments -o custom-columns='NAME:.metadata.name,READY:.status.readyReplicas,IMAGE:.spec.template.spec.containers[0].image'
