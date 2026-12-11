"""robots.txt handling, cached in PostgreSQL (shared by all workers) and in memory."""

import time
from datetime import UTC, datetime, timedelta
from urllib.parse import urlsplit

import asyncpg
from protego import Protego

from crawler_common import jobs
from crawler_common.logs import get_logger
from crawler_worker.fetcher import Fetcher, FetchError
from crawler_worker.settings import DomainPolicy

log = get_logger(__name__)
MEMORY_TTL_S = 300


class RobotsCache:
    def __init__(self, fetcher: Fetcher, user_agent: str, ttl_s: int, default_delay_ms: int):
        self.fetcher = fetcher
        self.user_agent = user_agent
        self.ttl_s = ttl_s
        self.default_delay_ms = default_delay_ms
        self._memory: dict[str, tuple[Protego, float]] = {}

    async def rules(self, pool: asyncpg.Pool, url: str, domain: str, policy: DomainPolicy) -> Protego:
        cached = self._memory.get(domain)
        if cached and time.monotonic() - cached[1] < MEMORY_TTL_S:
            return cached[0]

        async with pool.acquire() as conn:
            row = await jobs.ensure_domain(conn, domain, policy.crawl_delay_ms)
        fresh = row["robots_fetched_at"] and row["robots_fetched_at"] > datetime.now(UTC) - timedelta(seconds=self.ttl_s)
        if fresh:
            rules = Protego.parse(row["robots_txt"] or "")
        else:
            text = await self._download(url)
            rules = Protego.parse(text or "")
            if text is not None:
                delay_ms = policy.crawl_delay_ms
                if not policy.overridden:
                    robots_delay = rules.crawl_delay(self.user_agent)
                    delay_ms = max(self.default_delay_ms, int((robots_delay or 0) * 1000))
                async with pool.acquire() as conn:
                    await jobs.store_robots(conn, domain, text, delay_ms)
                log.info("robots_fetched", extra={"domain": domain, "bytes": len(text), "crawl_delay_ms": delay_ms})
        self._memory[domain] = (rules, time.monotonic())
        return rules

    async def _download(self, url: str) -> str | None:
        """Returns the robots.txt body, "" when absent (allow all), None on transient errors."""
        parts = urlsplit(url)
        robots_url = f"{parts.scheme}://{parts.netloc}/robots.txt"
        try:
            result = await self.fetcher.fetch(robots_url)
        except FetchError as exc:
            log.warning("robots_unavailable", extra={"url": robots_url, "error": str(exc)})
            return None if exc.retryable else ""
        if result.status == 200:
            return result.text()[:500_000]
        if 400 <= result.status < 500:
            return ""
        log.warning("robots_unavailable", extra={"url": robots_url, "http_status": result.status})
        return None

    def allowed(self, rules: Protego, url: str) -> bool:
        return rules.can_fetch(url, self.user_agent)
