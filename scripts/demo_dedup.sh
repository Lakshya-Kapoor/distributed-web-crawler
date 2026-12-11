#!/usr/bin/env bash
# Demo 5: duplicates are rejected by normalization + the UNIQUE(url_hash) constraint.
source "$(dirname "$0")/lib.sh"
run=$(date +%s)
base="http://testsite:8000/page/7?run=$run&x=1"
urls=$(jq -nc --arg b "$base" --arg run "$run" '[
  $b,
  "HTTP://TESTSITE:8000/page/7?x=1&run=\($run)",
  "http://testsite:8000/page/./7?run=\($run)&x=1#section",
  "http://testsite:8000/other/../page/7?utm_source=newsletter&run=\($run)&x=1",
  "http://testsite:8000/page/%37?x=1&run=\($run)&fbclid=abc",
  "not a url", "ftp://testsite/file"
]')
banner "Submitting 7 strings: 5 spellings of one URL + 2 invalid"
echo "$urls" | jq -r '.[]'
sid=$(post submissions "{\"urls\": $urls}" | jq -r .submission_id)
sleep 3
banner "Submission result"
get "submissions/$sid" | jq -c '{total_urls, accepted, duplicates, invalid_urls}'
banner "Submitting the same URL again in a new submission"
sid2=$(post submissions "{\"urls\": [\"$base\"]}" | jq -r .submission_id); sleep 3
get "submissions/$sid2" | jq -c '{total_urls, accepted, duplicates}'
banner "Rows in crawl_jobs for this URL: $(psql_q "select count(*) from crawl_jobs where normalized_url like '%run=$run%'")"
banner "The database constraint itself"
psql_q "select conname, pg_get_constraintdef(oid) from pg_constraint where conname='crawl_jobs_url_hash_key'"
