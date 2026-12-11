#!/usr/bin/env bash
# Post-deploy smoke test: the new API version is served through the ingress, and a
# real crawl completes end to end.
#   EXPECT_API_VERSION=42-abc1234 EXPECT_FRONTEND_VERSION=42-abc1234 deploy/k8s/smoke-test.sh
set -euo pipefail
BASE_URL="${BASE_URL:-http://crawler.local}"
EXPECT="${EXPECT_API_VERSION:-}"
# Optional: CURL_RESOLVE=crawler.local:80:192.168.49.2 when /etc/hosts has no entry.
curl() { command curl ${CURL_RESOLVE:+--resolve "$CURL_RESOLVE"} "$@"; }

echo "==> GET $BASE_URL/api/v1/version"
for i in $(seq 1 30); do
  body="$(curl -fsS --max-time 5 "$BASE_URL/api/v1/version" || true)"
  version="$(sed -n 's/.*"version": *"\([^"]*\)".*/\1/p' <<<"$body")"
  if [[ -n "$version" && ( -z "$EXPECT" || "$version" == "$EXPECT" ) ]]; then
    echo "api version $version"; break
  fi
  [[ $i -eq 30 ]] && { echo "expected api version '${EXPECT}', got '${version:-none}'"; exit 1; }
  sleep 2
done

if [[ -n "${EXPECT_FRONTEND_VERSION:-}" ]]; then
  echo "==> GET $BASE_URL/version.json"
  for i in $(seq 1 30); do
    fv="$(curl -fsS --max-time 5 "$BASE_URL/version.json" | sed -n 's/.*"version": *"\([^"]*\)".*/\1/p' || true)"
    [[ "$fv" == "$EXPECT_FRONTEND_VERSION" ]] && { echo "frontend version $fv"; break; }
    [[ $i -eq 30 ]] && { echo "expected frontend version '$EXPECT_FRONTEND_VERSION', got '${fv:-none}'"; exit 1; }
    sleep 2
  done
fi

echo "==> frontend index is served without caching"
curl -fsSI --max-time 5 "$BASE_URL/" | grep -qi 'cache-control: no-cache' || { echo "index.html cache headers missing"; exit 1; }

echo "==> crawl round trip"
run="smoke-$(date +%s)"
sid="$(curl -fsS --max-time 10 -H 'content-type: application/json' \
  -d "{\"urls\":[\"http://testsite:8000/page/1?run=$run\",\"http://testsite:8000/page/2?run=$run\"]}" \
  "$BASE_URL/api/v1/submissions" | sed -n 's/.*"submission_id": *"\([^"]*\)".*/\1/p')"
[[ -n "$sid" ]] || { echo "submission failed"; exit 1; }
for i in $(seq 1 45); do
  done_count="$(curl -fsS --max-time 5 "$BASE_URL/api/v1/submissions/$sid" | sed -n 's/.*"COMPLETED": *\([0-9]*\).*/\1/p')"
  if [[ "${done_count:-0}" -ge 2 ]]; then echo "crawl completed (submission $sid)"; exit 0; fi
  sleep 2
done
echo "crawl did not complete in time (submission $sid)"; exit 1
