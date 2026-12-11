"""Periodic scheduler duties (ARCHITECTURE.md §6.3).

Each function does one pass and is safe to run concurrently from several
scheduler replicas thanks to ``FOR UPDATE SKIP LOCKED``.
"""

import asyncio
import time
from datetime import UTC, datetime

import asyncpg
from aiokafka import AIOKafkaProducer

from crawler_common import jobs
from crawler_common.config import TOPIC_DISCOVERED, TOPIC_DLQ, TOPIC_JOBS
from crawler_common.logs import get_logger
from crawler_common.messages import DeadLetter, DiscoveredLinks, JobMessage, encode
from crawler_scheduler.settings import SchedulerSettings

log = get_logger(__name__)
_last_backpressure_log = 0.0


async def relay_once(pool: asyncpg.Pool, producer: AIOKafkaProducer, settings: SchedulerSettings) -> int:
    """Outbox relay: publish QUEUED jobs that have no live Kafka message."""
    global _last_backpressure_log
    async with pool.acquire() as conn:
        in_flight = await jobs.count_in_flight(conn)
        budget = min(settings.relay_batch, settings.max_in_flight - in_flight)
        if budget <= 0:
            if time.monotonic() - _last_backpressure_log > 10:
                _last_backpressure_log = time.monotonic()
                log.info("backpressure_active", extra={"in_flight": in_flight, "max_in_flight": settings.max_in_flight})
            return 0
        async with conn.transaction():
            rows = await jobs.lock_publishable(conn, budget)
            stuck = await jobs.lock_stuck(conn, settings.stuck_after_s, 100)
            if stuck:
                log.warning("stuck_jobs_republished", extra={"count": len(stuck)})
            batch = list(rows) + list(stuck)
            if not batch:
                return 0
            now = datetime.now(UTC)
            futures = [
                await producer.send(
                    TOPIC_JOBS,
                    encode(JobMessage(job_id=r["id"], url=r["normalized_url"], depth=r["depth"], enqueued_at=now)),
                    key=str(r["id"]).encode(),
                )
                for r in batch
            ]
            await asyncio.gather(*futures)
            await jobs.mark_enqueued(conn, [r["id"] for r in batch])
    log.info("jobs_published", extra={"count": len(batch), "in_flight": in_flight + len(batch)})
    return len(batch)


async def reap_once(pool: asyncpg.Pool, producer: AIOKafkaProducer, settings: SchedulerSettings) -> int:
    """Recover jobs whose worker died: requeue, or dead-letter when out of attempts."""
    async with pool.acquire() as conn, conn.transaction():
        rows = await jobs.reap_expired(conn, settings.reaper_batch)
        for r in rows:
            if r["status"] == "FAILED":
                # Published before commit: a crash here can only duplicate a DLQ entry, never lose one.
                await producer.send_and_wait(TOPIC_DLQ, encode(DeadLetter(
                    job_id=r["id"], url=r["normalized_url"], attempts=r["attempts"], last_error=r["last_error"],
                    failed_at=datetime.now(UTC), source="reaper",
                )), key=str(r["id"]).encode())
    for r in rows:
        log.warning("lease_reaped", extra={"job_id": r["id"], "url": r["normalized_url"], "attempt": r["attempts"],
                                           "outcome": r["status"], "error": r["last_error"]})
        if r["status"] == "FAILED":
            log.error("job_failed_dlq", extra={"job_id": r["id"], "url": r["normalized_url"],
                                               "attempt": r["attempts"], "error": r["last_error"], "source": "reaper"})
    return len(rows)


async def link_relay_once(pool: asyncpg.Pool, producer: AIOKafkaProducer, settings: SchedulerSettings) -> int:
    """Publish discovered links a worker persisted but failed to publish (crash in between)."""
    async with pool.acquire() as conn, conn.transaction():
        rows = await jobs.lock_unpublished_links(conn, settings.link_relay_after_s, 100)
        for r in rows:
            if r["depth"] < r["max_depth"] and r["links"]:
                await producer.send_and_wait(TOPIC_DISCOVERED, encode(DiscoveredLinks(
                    parent_job_id=r["job_id"], submission_id=r["submission_id"], domain=r["domain"],
                    depth=r["depth"] + 1, max_depth=r["max_depth"], urls=r["links"],
                )), key=r["domain"].encode())
        if rows:
            await jobs.mark_links_published(conn, [r["job_id"] for r in rows])
    if rows:
        log.warning("links_republished", extra={"count": len(rows)})
    return len(rows)
