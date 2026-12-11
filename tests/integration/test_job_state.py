"""Concurrency-control guarantees of the job-state SQL (isolated database)."""

import asyncio
from datetime import UTC, datetime

from crawler_common import jobs
from crawler_common.urls import normalize_url


async def _new_job(pool, url="http://site.test/page", max_attempts=3) -> int:
    async with pool.acquire() as conn:
        ids = await jobs.register_urls(conn, [(url, normalize_url(url))], depth=0, max_depth=0, max_attempts=max_attempts)
    return ids[0]


async def test_exactly_one_concurrent_claim_wins(isolated_db):
    job_id = await _new_job(isolated_db)

    async def claim(i):
        async with isolated_db.acquire() as conn:
            return await jobs.claim_job(conn, job_id, f"worker-{i}", 30)

    results = await asyncio.gather(*(claim(i) for i in range(50)))
    winners = [r for r in results if r is not None]
    assert len(winners) == 1
    row = await isolated_db.fetchrow("SELECT status, attempts, worker_id FROM crawl_jobs WHERE id = $1", job_id)
    assert row["status"] == "PROCESSING" and row["attempts"] == 1
    assert row["worker_id"].startswith("worker-")


async def test_duplicate_spellings_register_once(isolated_db):
    spellings = [
        "http://Site.TEST/a?x=1&y=2", "http://site.test:80/a?y=2&x=1", "http://site.test/./a?x=1&y=2#frag",
        "http://site.test/b/../a?utm_source=mail&x=1&y=2", "HTTP://site.test/%61?x=1&y=2",
    ] * 4
    async with isolated_db.acquire() as conn:
        first = await jobs.register_urls(conn, [(s, normalize_url(s)) for s in spellings[:3]], depth=0, max_depth=0, max_attempts=3)
        second = await jobs.register_urls(conn, [(s, normalize_url(s)) for s in spellings], depth=0, max_depth=0, max_attempts=3)
    assert len(first) == 1 and second == []
    assert await isolated_db.fetchval("SELECT count(*) FROM crawl_jobs") == 1


async def test_concurrent_registration_of_same_url(isolated_db):
    async def register():
        async with isolated_db.acquire() as conn:
            return await jobs.register_urls(conn, [("http://site.test/race", "http://site.test/race")],
                                            depth=0, max_depth=0, max_attempts=3)

    results = await asyncio.gather(*(register() for _ in range(20)))
    assert sum(len(r) for r in results) == 1


async def test_zombie_worker_is_fenced_and_result_not_duplicated(isolated_db):
    job_id = await _new_job(isolated_db)
    async with isolated_db.acquire() as conn:
        zombie = await jobs.claim_job(conn, job_id, "worker-a", 30)
        # worker-a stalls past its lease ...
        await conn.execute("UPDATE crawl_jobs SET lease_expires_at = now() - interval '1 second' WHERE id = $1", job_id)
        rescuer = await jobs.claim_job(conn, job_id, "worker-b", 30)
        assert rescuer is not None and rescuer.lease_token != zombie.lease_token and rescuer.attempts == 2

        assert await jobs.finish_job(conn, zombie, "COMPLETED", result={"http_status": 200, "title": "zombie"}) is False
        assert await jobs.finish_job(conn, rescuer, "COMPLETED", result={"http_status": 200, "title": "rescuer"}) is True
        # A redelivered message finishing the same claim again is a no-op.
        assert await jobs.finish_job(conn, rescuer, "COMPLETED", result={"http_status": 200, "title": "again"}) is False
        assert await jobs.claim_job(conn, job_id, "worker-c", 30) is None

    rows = await isolated_db.fetch("SELECT title FROM crawl_results WHERE job_id = $1", job_id)
    assert [r["title"] for r in rows] == ["rescuer"]
    assert await isolated_db.fetchval("SELECT status FROM crawl_jobs WHERE id = $1", job_id) == "COMPLETED"


async def test_reaper_requeues_then_fails(isolated_db):
    retry_id = await _new_job(isolated_db, "http://site.test/retry", max_attempts=3)
    dead_id = await _new_job(isolated_db, "http://site.test/dead", max_attempts=1)
    async with isolated_db.acquire() as conn:
        await jobs.claim_job(conn, retry_id, "w", 30)
        await jobs.claim_job(conn, dead_id, "w", 30)
        await conn.execute("UPDATE crawl_jobs SET lease_expires_at = now() - interval '1 second'")
        async with conn.transaction():
            reaped = {r["id"]: r["status"] for r in await jobs.reap_expired(conn, 100)}
    assert reaped == {retry_id: "QUEUED", dead_id: "FAILED"}
    row = await isolated_db.fetchrow("SELECT enqueued_at, lease_token FROM crawl_jobs WHERE id = $1", retry_id)
    assert row["enqueued_at"] is None and row["lease_token"] is None


async def test_relay_batches_are_disjoint_under_skip_locked(isolated_db):
    for i in range(10):
        await _new_job(isolated_db, f"http://site.test/{i}")
    gate = asyncio.Event()

    async def take():
        async with isolated_db.acquire() as conn, conn.transaction():
            rows = await jobs.lock_publishable(conn, 5)
            await gate.wait()  # hold the row locks while the other transaction runs
            return {r["id"] for r in rows}

    t1 = asyncio.create_task(take())
    t2 = asyncio.create_task(take())
    await asyncio.sleep(0.5)
    gate.set()
    a, b = await t1, await t2
    assert len(a) == 5 and len(b) == 5 and not (a & b)


async def test_retry_and_defer_semantics(isolated_db):
    job_id = await _new_job(isolated_db)
    async with isolated_db.acquire() as conn:
        claim = await jobs.claim_job(conn, job_id, "w", 30)
        assert await jobs.defer(conn, claim, datetime.now(UTC))
        assert await conn.fetchval("SELECT attempts FROM crawl_jobs WHERE id = $1", job_id) == 0
        claim = await jobs.claim_job(conn, job_id, "w", 30)
        assert await jobs.retry_later(conn, claim, 60, "http_503")
        row = await conn.fetchrow("SELECT status, attempts, available_at > now() AS later FROM crawl_jobs WHERE id = $1", job_id)
        assert row["status"] == "QUEUED" and row["attempts"] == 1 and row["later"]
        # Not yet due: cannot be claimed.
        assert await jobs.claim_job(conn, job_id, "w", 30) is None


async def test_rate_limit_slots_are_spaced(isolated_db):
    async with isolated_db.acquire() as conn:
        await jobs.ensure_domain(conn, "slow.test", 200)

    async def reserve():
        async with isolated_db.acquire() as conn:
            return await jobs.reserve_slot(conn, "slow.test")

    slots = sorted(await asyncio.gather(*(reserve() for _ in range(10))))
    gaps = [(b - a).total_seconds() for a, b in zip(slots, slots[1:])]
    assert all(abs(g - 0.2) < 0.001 for g in gaps), gaps
