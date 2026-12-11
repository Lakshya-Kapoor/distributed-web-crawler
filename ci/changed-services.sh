#!/usr/bin/env bash
# Prints the services whose images must be rebuilt for the commits between $1 and HEAD.
# With no usable base commit (first build, force-push) every service is printed.
#   ci/changed-services.sh <base-commit>   ->   "api worker migrate"
set -euo pipefail
ALL="api scheduler worker testsite frontend migrate"
base="${1:-}"

if [[ -z "$base" ]] || ! git cat-file -e "${base}^{commit}" 2>/dev/null; then
  echo "$ALL"; exit 0
fi

declare -A pick=()
while IFS= read -r path; do
  case "$path" in
    services/api/*)        pick[api]=1 ;;
    services/scheduler/*)  pick[scheduler]=1 ;;
    services/worker/*)     pick[worker]=1 ;;
    services/testsite/*)   pick[testsite]=1 ;;
    services/frontend/*)   pick[frontend]=1 ;;
    db/*)                  pick[migrate]=1 ;;
    libs/common/*)         pick[api]=1; pick[scheduler]=1; pick[worker]=1; pick[testsite]=1 ;;
  esac
done < <(git diff --name-only "$base" HEAD)

out=()
for s in $ALL; do [[ -n "${pick[$s]:-}" ]] && out+=("$s"); done
echo "${out[*]:-}"
