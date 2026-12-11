"""Processing of a single crawl.jobs message (ARCHITECTURE.md §6.2)."""

import asyncio
import random
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

import asyncpg
from aiokafka import AIOKafkaProducer

from crawler_common import jobs
from crawler_common.config import TOPIC_DISCOVERED, TOPIC_DLQ
from crawler_common.jobs import Claim
from crawler_common.logs import get_logger
from crawler_common.messages import DeadLetter, DiscoveredLinks, JobMessage, encode
from crawler_worker.extract import extract
from crawler_worker.fetcher import Fetcher, FetchError, FetchResult
from crawler_worker.robots import RobotsCache
from crawler_worker.settings import WorkerSettings

log = get_logger("worker")


@dataclass
class Stats:
    completed: int = 0
    failed: int = 0
    in_flight: int = 0


@dataclass
class Outcome:
    """What should happen to a claimed job, decided from the fetch result."""
    status: str            # COMPLETED | RETRY | FAILED
    error: str | None = None
    result: dict | None = None


def backoff_seconds(attempt: int, base: float) -> float:
    return base * (2 ** max(attempt - 1, 0)) * random.uniform(0.8, 1.2)


def decide(claim: Claim, fetched: FetchResult | None, error: FetchError | None) -> Outcome:
    """Pure classification: retryable failures retry until attempts run out; HTTP 4xx
    (except 429) are successful crawls that simply record the status."""
    if error is not None:
        if error.retryable and claim.attempts < claim.max_attempts:
            return Outcome("RETRY", error=str(error))
        return Outcome("FAILED", error=str(error))
    assert fetched is not None
    if fetched.status >= 500 or fetched.status == 429:
        if claim.attempts < claim.max_attempts:
            return Outcome("RETRY", error=f"http_{fetched.status}")
        return Outcome("FAILED", error=f"http_{fetched.status}")
    return Outcome("COMPLETED")


@dataclass
class Processor:
    settings: WorkerSettings
    pool: asyncpg.Pool
    producer: AIOKafkaProducer
    fetcher: Fetcher
    robots: RobotsCache
    worker_id: str
    stats: Stats = field(default_factory=Stats)
    _domain_slots: dict[str, asyncio.Semaphore] = field(default_factory=dict)

    def _semaphore(self, domain: str) -> asyncio.Semaphore:
        sem = self._domain_slots.get(domain)
        if sem is None:
            sem = self._domain_slots[domain] = asyncio.Semaphore(self.settings.policy_for(domain).concurrency)
        return sem

    def _ctx(self, claim: Claim, **extra) -> dict:
        return {"job_id": claim.job_id, "url": claim.normalized_url, "domain": claim.domain,
                "worker_id": self.worker_id, "attempt": claim.attempts,
                "submission_id": str(claim.submission_id) if claim.submission_id else None, **extra}

    async def process(self, msg: JobMessage) -> None:
        async with self.pool.acquire() as conn:
            claim = await jobs.claim_job(conn, msg.job_id, self.worker_id, self.settings.lease_seconds)
        if claim is None:
            log.info("claim_conflict", extra={"job_id": msg.job_id, "worker_id": self.worker_id,
                                              "url": msg.url, "reason": "already claimed, finished or not yet due"})
            return
        log.info("job_claimed", extra=self._ctx(claim))
        self.stats.in_flight += 1
        try:
            await self._process_claimed(claim)
        finally:
            self.stats.in_flight -= 1

    async def _process_claimed(self, claim: Claim) -> None:
        policy = self.settings.policy_for(claim.domain)
        rules = await self.robots.rules(self.pool, claim.normalized_url, claim.domain, policy)
        if not self.robots.allowed(rules, claim.normalized_url):
            async with self.pool.acquire() as conn:
                ok = await jobs.finish_job(conn, claim, "SKIPPED", error="disallowed by robots.txt")
            self._log_finish(claim, ok, "robots_disallowed")
            return

        sem = self._semaphore(claim.domain)
        try:
            await asyncio.wait_for(sem.acquire(), timeout=self.settings.max_throttle_wait_s)
        except asyncio.TimeoutError:
            await self._defer(claim, datetime.now(UTC) + timedelta(seconds=random.uniform(2, 5)), "domain_concurrency")
            return
        try:
            if not await self._wait_for_slot(claim):
                return
            async with self.pool.acquire() as conn:
                if not await jobs.renew_lease(conn, claim, self.settings.lease_seconds + int(self.settings.fetch_timeout_s * 2)):
                    log.warning("lease_lost", extra=self._ctx(claim, stage="before_fetch"))
                    return
            fetched, error = None, None
            try:
                fetched = await self.fetcher.fetch(claim.normalized_url)
            except FetchError as exc:
                error = exc
        finally:
            sem.release()

        await self._persist(claim, fetched, error)

    async def _wait_for_slot(self, claim: Claim) -> bool:
        async with self.pool.acquire() as conn:
            earliest = await jobs.next_allowed_at(conn, claim.domain)
            wait = (earliest - datetime.now(UTC)).total_seconds()
            if wait > self.settings.max_throttle_wait_s:
                await self._defer(claim, earliest, "rate_limit")
                return False
            slot = await jobs.reserve_slot(conn, claim.domain)
        wait = (slot - datetime.now(UTC)).total_seconds()
        if wait > 0:
            await asyncio.sleep(wait)
        return True

    async def _defer(self, claim: Claim, until: datetime, reason: str) -> None:
        async with self.pool.acquire() as conn:
            ok = await jobs.defer(conn, claim, until)
        log.info("throttle_deferred", extra=self._ctx(claim, reason=reason, until=until.isoformat(), lease_ok=ok))

    async def _persist(self, claim: Claim, fetched: FetchResult | None, error: FetchError | None) -> None:
        outcome = decide(claim, fetched, error)
        result = self._result(claim, fetched) if fetched is not None else None

        if outcome.status == "RETRY":
            delay = backoff_seconds(claim.attempts, self.settings.retry_base_delay_s)
            async with self.pool.acquire() as conn:
                ok = await jobs.retry_later(conn, claim, delay, outcome.error)
            if ok:
                log.warning("job_retry_scheduled", extra=self._ctx(
                    claim, error=outcome.error, retry_in_s=round(delay, 1),
                    http_status=fetched.status if fetched else None))
            else:
                log.warning("lease_lost", extra=self._ctx(claim, stage="retry"))
            return

        if outcome.status == "FAILED":
            async with self.pool.acquire() as conn:
                ok = await jobs.finish_job(conn, claim, "FAILED", result=result, error=outcome.error)
            if ok:
                self.stats.failed += 1
                await self.producer.send_and_wait(TOPIC_DLQ, encode(DeadLetter(
                    job_id=claim.job_id, url=claim.normalized_url, attempts=claim.attempts,
                    last_error=outcome.error, failed_at=datetime.now(UTC), source="worker",
                )), key=str(claim.job_id).encode())
                log.error("job_failed_dlq", extra=self._ctx(
                    claim, error=outcome.error, source="worker", http_status=fetched.status if fetched else None))
            else:
                log.warning("lease_lost", extra=self._ctx(claim, stage="fail"))
            return

        assert result is not None and fetched is not None
        async with self.pool.acquire() as conn:
            ok = await jobs.finish_job(conn, claim, "COMPLETED", result=result)
        if not ok:
            log.warning("lease_lost", extra=self._ctx(claim, stage="complete"))
            return
        self.stats.completed += 1
        log.info("job_completed", extra=self._ctx(
            claim, http_status=fetched.status, duration_ms=fetched.elapsed_ms,
            title=result.get("title"), links_count=result["links_count"]))
        if not result["links_published"]:
            await self._publish_links(claim, result["links"])

    def _result(self, claim: Claim, fetched: FetchResult) -> dict:
        page: dict = {"links": [], "links_count": 0, "meta": {}, "nofollow": False}
        if fetched.is_html and fetched.body:
            page = extract(fetched.text(), fetched.final_url, self.settings.max_links)
        if fetched.truncated:
            page["meta"]["truncated"] = "true"
        expand = (claim.depth < claim.max_depth and bool(page["links"]) and not page["nofollow"]
                  and fetched.status < 400)
        return {
            "final_url": fetched.final_url,
            "http_status": fetched.status,
            "content_type": fetched.content_type[:200] or None,
            "content_length": len(fetched.body),
            "title": page.get("title"),
            "meta_description": page.get("meta_description"),
            "canonical_url": page.get("canonical_url"),
            "language": page.get("language"),
            "meta": page["meta"],
            "links": page["links"],
            "links_count": page["links_count"],
            "links_published": not expand,
            "fetch_ms": fetched.elapsed_ms,
            "worker_id": self.worker_id,
        }

    async def _publish_links(self, claim: Claim, links: list[str]) -> None:
        try:
            await self.producer.send_and_wait(TOPIC_DISCOVERED, encode(DiscoveredLinks(
                parent_job_id=claim.job_id, submission_id=claim.submission_id, domain=claim.domain,
                depth=claim.depth + 1, max_depth=claim.max_depth, urls=links,
            )), key=claim.domain.encode())
            async with self.pool.acquire() as conn:
                await jobs.mark_links_published(conn, [claim.job_id])
        except Exception as exc:  # noqa: BLE001 - the scheduler's link relay will publish them later
            log.warning("links_publish_deferred", extra=self._ctx(claim, error=repr(exc)))

    def _log_finish(self, claim: Claim, ok: bool, event: str) -> None:
        if ok:
            log.info(event, extra=self._ctx(claim))
        else:
            log.warning("lease_lost", extra=self._ctx(claim, stage=event))
