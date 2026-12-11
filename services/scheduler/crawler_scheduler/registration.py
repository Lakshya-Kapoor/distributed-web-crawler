"""Turning submissions and discovered links into crawl jobs (the only place jobs are created)."""

import asyncpg

from crawler_common import jobs
from crawler_common.logs import get_logger
from crawler_common.messages import DiscoveredLinks, SubmissionChunk
from crawler_common.urls import InvalidURL, domain_of, normalize_url
from crawler_scheduler.settings import SchedulerSettings

log = get_logger(__name__)


def normalize_all(urls: list[str]) -> tuple[list[tuple[str, str]], int]:
    """-> ([(raw, normalized), ...], invalid_count)"""
    pairs, invalid = [], 0
    for raw in urls:
        try:
            pairs.append((raw.strip(), normalize_url(raw)))
        except InvalidURL:
            invalid += 1
    return pairs, invalid


def select_discovered(msg: DiscoveredLinks, follow_external: bool, limit: int) -> list[tuple[str, str]]:
    pairs, _ = normalize_all(msg.urls)
    if not follow_external:
        pairs = [p for p in pairs if domain_of(p[1]) == msg.domain]
    return pairs[:limit]


async def handle_submission(pool: asyncpg.Pool, chunk: SubmissionChunk, settings: SchedulerSettings) -> None:
    pairs, invalid = normalize_all(chunk.urls)
    async with pool.acquire() as conn, conn.transaction():
        first_time = await conn.fetchval(
            "INSERT INTO submission_chunks (submission_id, chunk_no) VALUES ($1, $2) "
            "ON CONFLICT DO NOTHING RETURNING 1",
            chunk.submission_id, chunk.chunk_no,
        )
        if not first_time:
            log.info("chunk_already_registered", extra={"submission_id": str(chunk.submission_id), "chunk_no": chunk.chunk_no})
            return
        new_ids = await jobs.register_urls(
            conn, pairs, depth=0, max_depth=chunk.max_depth, max_attempts=settings.max_attempts,
            submission_id=chunk.submission_id,
        )
        duplicates = len(pairs) - len(new_ids)
        await conn.execute(
            """
            UPDATE submissions
               SET accepted = accepted + $2, duplicates = duplicates + $3, invalid_urls = invalid_urls + $4,
                   chunks_done = chunks_done + 1,
                   status = CASE WHEN chunks_done + 1 >= chunks_total THEN 'REGISTERED' ELSE status END
             WHERE id = $1
            """,
            chunk.submission_id, len(new_ids), duplicates, invalid,
        )
    log.info("jobs_registered", extra={
        "submission_id": str(chunk.submission_id), "chunk_no": chunk.chunk_no,
        "accepted": len(new_ids), "duplicates": duplicates, "invalid": invalid,
    })
    if duplicates:
        log.info("duplicates_skipped", extra={"submission_id": str(chunk.submission_id), "duplicates": duplicates})


async def handle_discovered(pool: asyncpg.Pool, msg: DiscoveredLinks, settings: SchedulerSettings) -> None:
    if msg.depth > msg.max_depth:
        return
    pairs = select_discovered(msg, settings.follow_external_links, settings.max_links_per_page)
    async with pool.acquire() as conn:
        new_ids = await jobs.register_urls(
            conn, pairs, depth=msg.depth, max_depth=msg.max_depth, max_attempts=settings.max_attempts,
            submission_id=msg.submission_id, parent_job_id=msg.parent_job_id,
        )
    log.info("links_registered", extra={
        "parent_job_id": msg.parent_job_id, "submission_id": str(msg.submission_id) if msg.submission_id else None,
        "depth": msg.depth, "candidates": len(pairs), "accepted": len(new_ids),
        "duplicates": len(pairs) - len(new_ids),
    })
