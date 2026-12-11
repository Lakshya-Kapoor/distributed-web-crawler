# Shared helpers for the demo scripts (source me).
set -euo pipefail
NS=crawler
BASE_URL="${BASE_URL:-http://crawler.local}"
# Works before /etc/hosts has the crawler.local entry, too.
if ! getent hosts crawler.local >/dev/null 2>&1 && command -v minikube >/dev/null; then
  CURL_RESOLVE="crawler.local:80:$(minikube ip 2>/dev/null)"
fi
api() { curl -fsS ${CURL_RESOLVE:+--resolve "$CURL_RESOLVE"} -H 'content-type: application/json' "$@"; }
get() { api "$BASE_URL/api/v1/$1"; }
post() { api -X POST "$BASE_URL/api/v1/$1" -d "$2"; }
psql_q() { kubectl -n "$NS" exec postgres-0 -- psql -U crawler -d crawler -tAc "$1"; }
workers() { kubectl -n "$NS" get deploy crawler-worker -o jsonpath='{.status.readyReplicas}/{.spec.replicas}'; }
banner() { printf '\n\033[1;34m== %s ==\033[0m\n' "$*"; }
