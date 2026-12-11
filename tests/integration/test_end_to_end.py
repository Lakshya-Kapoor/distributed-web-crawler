"""End-to-end behaviour of the running stack (API -> Kafka -> scheduler -> workers -> PostgreSQL)."""

import asyncio
import json
import os
import secrets
from datetime import UTC, datetime

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from crawler_common.config import TOPIC_DLQ, TOPIC_JOBS
from crawler_common.messages import JobMessage, encode
from crawler_common.urls import domain_of, normalize_url, url_hash
from conftest import wait_until

KAFKA = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")


async def _jobs(api, submission_id):
    r = await api.get("/api/v1/jobs", params={"submission_id": submission_id, "size": 200})
    r.raise_for_status()
    return r.json()["items"]


async def test_submission_dedup_and_crawl(api, testsite, run_id):
    urls = [f"{testsite}/page/{n}?run={run_id}" for n in range(20)]
    noisy = [u.replace("http://", "HTTP://") + "#frag" for u in urls[:5]] + ["not-a-url", "ftp://x/"]
    r = await api.post("/api/v1/submissions", json={"urls": urls + noisy})
    assert r.status_code == 202, r.text
    body = r.json()
    assert body["total"] == 27 and body["invalid"] == 2
    sid = body["submission_id"]

    async def registered():
        s = (await api.get(f"/api/v1/submissions/{sid}")).json()
        return s if s["status"] == "REGISTERED" else None

    s = await wait_until(registered, 30, what="submission registration")
    assert s["accepted"] == 20 and s["duplicates"] == 5 and s["invalid_urls"] == 2

    async def all_done():
        items = await _jobs(api, sid)
        return items if len(items) == 20 and all(j["status"] == "COMPLETED" for j in items) else None

    items = await wait_until(all_done, 120, interval=2, what="20 jobs COMPLETED")
    assert all(j["http_status"] == 200 and j["title"].startswith("Test page") for j in items)

    # Re-submitting the same URLs registers nothing new.
    r = await api.post("/api/v1/submissions", json={"urls": urls})
    sid2 = r.json()["submission_id"]
    s2 = await wait_until(lambda: _registered(api, sid2), 30, what="second registration")
    assert s2["accepted"] == 0 and s2["duplicates"] == 20


async def _registered(api, sid):
    s = (await api.get(f"/api/v1/submissions/{sid}")).json()
    return s if s["status"] == "REGISTERED" else None


async def test_link_following_respects_depth(api, testsite, run_id):
    r = await api.post("/api/v1/submissions", json={"urls": [f"{testsite}/page/77?run={run_id}"], "max_depth": 1})
    sid = r.json()["submission_id"]

    async def children_done():
        items = await _jobs(api, sid)
        depth1 = [j for j in items if j["depth"] == 1]
        return items if len(depth1) == 5 and all(j["status"] == "COMPLETED" for j in items) else None

    items = await wait_until(children_done, 120, interval=2, what="root + 5 children COMPLETED")
    assert max(j["depth"] for j in items) == 1  # depth-1 pages' links were not followed


async def test_robots_disallow_is_skipped(api, testsite, run_id):
    r = await api.post("/api/v1/submissions", json={"urls": [f"{testsite}/private/1?run={run_id}"]})
    sid = r.json()["submission_id"]

    async def skipped():
        items = await _jobs(api, sid)
        return items if items and items[0]["status"] == "SKIPPED" else None

    items = await wait_until(skipped, 60, what="SKIPPED")
    assert "robots" in items[0]["last_error"]


async def test_persistent_failure_goes_to_dlq(api, testsite, run_id):
    r = await api.post("/api/v1/submissions", json={"urls": [f"{testsite}/broken/1?run={run_id}"]})
    sid = r.json()["submission_id"]

    async def failed():
        items = await _jobs(api, sid)
        return items[0] if items and items[0]["status"] == "FAILED" else None

    job = await wait_until(failed, 150, interval=2, what="FAILED after retries")
    assert job["attempts"] == job["max_attempts"] == 3
    assert job["last_error"] == "http_500" and job["http_status"] == 500

    consumer = AIOKafkaConsumer(TOPIC_DLQ, bootstrap_servers=KAFKA, group_id=f"itest-{secrets.token_hex(4)}",
                                auto_offset_reset="earliest", enable_auto_commit=False)
    await consumer.start()
    try:
        found = None
        for _ in range(20):
            batch = await consumer.getmany(timeout_ms=1000)
            for msgs in batch.values():
                for m in msgs:
                    if json.loads(m.value)["job_id"] == job["id"]:
                        found = json.loads(m.value)
            if found:
                break
        assert found and found["attempts"] == 3 and found["source"] == "worker"
    finally:
        await consumer.stop()


async def test_abandoned_lease_is_recovered(api, live_db, testsite, run_id):
    """Simulates a worker that crashed mid-job: PROCESSING with an expired lease."""
    url = normalize_url(f"{testsite}/page/4242?run={run_id}")
    job_id = await live_db.fetchval(
        """INSERT INTO crawl_jobs (url, normalized_url, url_hash, domain, status, attempts, worker_id,
                                   lease_token, lease_expires_at, started_at, enqueued_at)
           VALUES ($1, $1, $2, $3, 'PROCESSING', 1, 'crashed-worker', gen_random_uuid(),
                   now() - interval '1 second', now() - interval '1 minute', now() - interval '1 minute')
           RETURNING id""",
        url, url_hash(url), domain_of(url),
    )

    async def recovered():
        row = await live_db.fetchrow("SELECT status, worker_id, attempts FROM crawl_jobs WHERE id = $1", job_id)
        return row if row["status"] == "COMPLETED" else None

    row = await wait_until(recovered, 60, what="reaped job completed by a live worker")
    assert row["worker_id"] != "crashed-worker" and row["attempts"] == 2


async def test_redelivered_message_is_harmless(api, live_db, testsite, run_id):
    r = await api.post("/api/v1/submissions", json={"urls": [f"{testsite}/page/31337?run={run_id}"]})
    sid = r.json()["submission_id"]

    async def done():
        items = await _jobs(api, sid)
        return items[0] if items and items[0]["status"] == "COMPLETED" else None

    job = await wait_until(done, 60, what="COMPLETED")
    before = await live_db.fetchrow(
        "SELECT j.finished_at, j.attempts, r.fetched_at FROM crawl_jobs j JOIN crawl_results r ON r.job_id = j.id WHERE j.id = $1",
        job["id"])

    producer = AIOKafkaProducer(bootstrap_servers=KAFKA)
    await producer.start()
    try:
        for _ in range(5):  # the same job delivered five more times
            await producer.send_and_wait(TOPIC_JOBS, encode(JobMessage(
                job_id=job["id"], url=job["normalized_url"], depth=0, enqueued_at=datetime.now(UTC))),
                key=str(job["id"]).encode())
    finally:
        await producer.stop()

    await asyncio.sleep(3)  # let the API's 2 s lag cache expire

    async def consumed():
        lag = (await api.get("/api/v1/queue")).json()
        return lag if lag["total_lag"] == 0 else None

    await wait_until(consumed, 60, what="duplicate messages consumed")
    after = await live_db.fetchrow(
        "SELECT j.finished_at, j.attempts, r.fetched_at FROM crawl_jobs j JOIN crawl_results r ON r.job_id = j.id WHERE j.id = $1",
        job["id"])
    assert dict(after) == dict(before)
    assert await live_db.fetchval("SELECT count(*) FROM crawl_results WHERE job_id = $1", job["id"]) == 1
