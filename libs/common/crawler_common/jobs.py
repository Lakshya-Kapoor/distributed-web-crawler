"""Every job-state transition, as SQL (ARCHITECTURE.md §4, §6, §7).

All writes made on behalf of a claim are *fenced*: they only apply while the
row still carries the lease token handed out by ``claim_job``. A worker whose
lease expired (and whose job was re-claimed elsewhere) therefore cannot
overwrite anything.
"""

from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

import asyncpg

from crawler_common.urls import domain_of, url_hash


@dataclass(frozen=True)
class Claim:
    job_id: int
    lease_token: UUID
    attempts: int
    max_attempts: int
    url: str
    normalized_url: str
    domain: str
    depth: int
    max_depth: int
    submission_id: UUID | None


# --------------------------------------------------------------------------- registration

async def register_urls(
    conn: asyncpg.Connection,
    urls: list[tuple[str, str]],
    *,
    depth: int,
    max_depth: int,
    max_attempts: int,
    submission_id: UUID | None = None,
    parent_job_id: int | None = None,
) -> list[int]:
    """Insert (raw_url, normalized_url) pairs; returns ids of rows that were new.

    Duplicates (already known, or repeated in the same batch) hit the UNIQUE
    constraint on url_hash and are silently skipped.
    """
    if not urls:
        return []
    seen: dict[str, tuple[str, str]] = {}
    for raw, normalized in urls:
        seen.setdefault(url_hash(normalized), (raw, normalized))
    hashes = list(seen)
    raws = [seen[h][0] for h in hashes]
    norms = [seen[h][1] for h in hashes]
    domains = [domain_of(n) for n in norms]
    rows = await conn.fetch(
        """
        INSERT INTO crawl_jobs (url, normalized_url, url_hash, domain, depth, max_depth,
                                max_attempts, submission_id, parent_job_id)
        SELECT u.url, u.norm, u.hash, u.domain, $5, $6, $7, $8, $9
          FROM unnest($1::text[], $2::text[], $3::text[], $4::text[]) AS u(url, norm, hash, domain)
        ON CONFLICT (url_hash) DO NOTHING
        RETURNING id
        """,
        raws, norms, hashes, domains, depth, max_depth, max_attempts, submission_id, parent_job_id,
    )
    return [r["id"] for r in rows]


# --------------------------------------------------------------------------- relay / reaper (scheduler)

async def lock_publishable(conn: asyncpg.Connection, limit: int) -> list[asyncpg.Record]:
    """Jobs ready to be published. Must run inside a transaction; SKIP LOCKED makes
    concurrent scheduler replicas take disjoint batches."""
    return await conn.fetch(
        """
        SELECT id, normalized_url, depth
          FROM crawl_jobs
         WHERE status = 'QUEUED' AND enqueued_at IS NULL AND available_at <= now()
         ORDER BY available_at
         LIMIT $1
         FOR UPDATE SKIP LOCKED
        """,
        limit,
    )


async def lock_stuck(conn: asyncpg.Connection, older_than_s: int, limit: int) -> list[asyncpg.Record]:
    """Published long ago but never claimed (e.g. message lost): publish again."""
    return await conn.fetch(
        """
        SELECT id, normalized_url, depth
          FROM crawl_jobs
         WHERE status = 'QUEUED' AND enqueued_at IS NOT NULL
           AND enqueued_at < now() - make_interval(secs => $1)
         ORDER BY enqueued_at
         LIMIT $2
         FOR UPDATE SKIP LOCKED
        """,
        older_than_s, limit,
    )


async def mark_enqueued(conn: asyncpg.Connection, ids: list[int]) -> None:
    await conn.execute("UPDATE crawl_jobs SET enqueued_at = now() WHERE id = ANY($1::bigint[])", ids)


async def count_in_flight(conn: asyncpg.Connection) -> int:
    """Published but not yet claimed: approximates the Kafka backlog (used for backpressure)."""
    return await conn.fetchval("SELECT count(*) FROM crawl_jobs WHERE status = 'QUEUED' AND enqueued_at IS NOT NULL")


async def reap_expired(conn: asyncpg.Connection, limit: int) -> list[asyncpg.Record]:
    """Return expired leases to the queue, or FAIL them when attempts are exhausted."""
    return await conn.fetch(
        """
        WITH expired AS (
            SELECT id FROM crawl_jobs
             WHERE status = 'PROCESSING' AND lease_expires_at < now()
             ORDER BY lease_expires_at
             LIMIT $1
             FOR UPDATE SKIP LOCKED
        )
        UPDATE crawl_jobs j
           SET status = CASE WHEN j.attempts >= j.max_attempts THEN 'FAILED' ELSE 'QUEUED' END,
               finished_at = CASE WHEN j.attempts >= j.max_attempts THEN now() END,
               last_error = 'lease expired (worker ' || coalesce(j.worker_id, '?') || ' lost)',
               available_at = now(), enqueued_at = NULL,
               lease_token = NULL, lease_expires_at = NULL
          FROM expired
         WHERE j.id = expired.id
        RETURNING j.id, j.normalized_url, j.status, j.attempts, j.last_error
        """,
        limit,
    )


async def lock_unpublished_links(conn: asyncpg.Connection, older_than_s: int, limit: int) -> list[asyncpg.Record]:
    return await conn.fetch(
        """
        SELECT r.job_id, r.links, j.submission_id, j.domain, j.depth, j.max_depth
          FROM crawl_results r JOIN crawl_jobs j ON j.id = r.job_id
         WHERE NOT r.links_published AND r.fetched_at < now() - make_interval(secs => $1)
         LIMIT $2
         FOR UPDATE OF r SKIP LOCKED
        """,
        older_than_s, limit,
    )


async def mark_links_published(conn: asyncpg.Connection, job_ids: list[int]) -> None:
    await conn.execute("UPDATE crawl_results SET links_published = true WHERE job_id = ANY($1::bigint[])", job_ids)


# --------------------------------------------------------------------------- worker side

async def claim_job(conn: asyncpg.Connection, job_id: int, worker_id: str, lease_seconds: int) -> Claim | None:
    """Atomically take ownership of a job. Exactly one concurrent caller can win:
    the UPDATE row-locks the job and re-checks the WHERE clause after the lock."""
    row = await conn.fetchrow(
        """
        UPDATE crawl_jobs
           SET status = 'PROCESSING', worker_id = $2, lease_token = gen_random_uuid(),
               lease_expires_at = now() + make_interval(secs => $3),
               attempts = attempts + 1, started_at = now(), last_error = NULL
         WHERE id = $1 AND available_at <= now() AND attempts < max_attempts
           AND (status = 'QUEUED' OR (status = 'PROCESSING' AND lease_expires_at < now()))
        RETURNING id, lease_token, attempts, max_attempts, url, normalized_url, domain,
                  depth, max_depth, submission_id
        """,
        job_id, worker_id, lease_seconds,
    )
    if row is None:
        return None
    return Claim(
        job_id=row["id"], lease_token=row["lease_token"], attempts=row["attempts"],
        max_attempts=row["max_attempts"], url=row["url"], normalized_url=row["normalized_url"],
        domain=row["domain"], depth=row["depth"], max_depth=row["max_depth"],
        submission_id=row["submission_id"],
    )


async def renew_lease(conn: asyncpg.Connection, claim: Claim, lease_seconds: int) -> bool:
    """Extend a lease we still hold (called before slow steps)."""
    updated = await conn.fetchval(
        """
        UPDATE crawl_jobs SET lease_expires_at = now() + make_interval(secs => $3)
         WHERE id = $1 AND lease_token = $2 AND status = 'PROCESSING'
        RETURNING id
        """,
        claim.job_id, claim.lease_token, lease_seconds,
    )
    return updated is not None


_RESULT_COLUMNS = (
    "final_url", "http_status", "content_type", "content_length", "title", "meta_description",
    "canonical_url", "language", "meta", "links", "links_count", "links_published", "fetch_ms", "worker_id",
)


async def _upsert_result(conn: asyncpg.Connection, job_id: int, result: dict) -> None:
    values = [result.get(c) for c in _RESULT_COLUMNS]
    values[_RESULT_COLUMNS.index("meta")] = result.get("meta") or {}
    values[_RESULT_COLUMNS.index("links")] = result.get("links") or []
    values[_RESULT_COLUMNS.index("links_count")] = result.get("links_count") or 0
    values[_RESULT_COLUMNS.index("links_published")] = result.get("links_published", True)
    cols = ", ".join(_RESULT_COLUMNS)
    params = ", ".join(f"${i}" for i in range(2, len(_RESULT_COLUMNS) + 2))
    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in _RESULT_COLUMNS)
    # The PK on job_id guarantees one result per job. A conflict only happens when a
    # FAILED job is manually retried; the newest crawl then replaces the old row.
    await conn.execute(
        f"""
        INSERT INTO crawl_results (job_id, {cols}, fetched_at) VALUES ($1, {params}, now())
        ON CONFLICT (job_id) DO UPDATE SET {updates}, fetched_at = now()
        """,
        job_id, *values,
    )


async def finish_job(
    conn: asyncpg.Connection,
    claim: Claim,
    status: str,
    result: dict | None = None,
    error: str | None = None,
) -> bool:
    """COMPLETED / SKIPPED / FAILED, plus the result row, in one fenced transaction.
    Returns False when the lease was lost (nothing is written)."""
    assert status in ("COMPLETED", "SKIPPED", "FAILED")
    async with conn.transaction():
        updated = await conn.fetchval(
            """
            UPDATE crawl_jobs
               SET status = $3, finished_at = now(), last_error = $4,
                   lease_token = NULL, lease_expires_at = NULL
             WHERE id = $1 AND lease_token = $2 AND status = 'PROCESSING'
            RETURNING id
            """,
            claim.job_id, claim.lease_token, status, error,
        )
        if updated is None:
            return False
        if result is not None:
            await _upsert_result(conn, claim.job_id, result)
    return True


async def retry_later(conn: asyncpg.Connection, claim: Claim, delay_s: float, error: str) -> bool:
    """Retryable failure: back to QUEUED after a backoff; the relay republishes it."""
    updated = await conn.fetchval(
        """
        UPDATE crawl_jobs
           SET status = 'QUEUED', last_error = $3, enqueued_at = NULL,
               available_at = now() + make_interval(secs => $4),
               lease_token = NULL, lease_expires_at = NULL
         WHERE id = $1 AND lease_token = $2 AND status = 'PROCESSING'
        RETURNING id
        """,
        claim.job_id, claim.lease_token, error, delay_s,
    )
    return updated is not None


async def defer(conn: asyncpg.Connection, claim: Claim, until: datetime) -> bool:
    """Politeness deferral: not a failure, so the attempt is given back."""
    updated = await conn.fetchval(
        """
        UPDATE crawl_jobs
           SET status = 'QUEUED', attempts = greatest(attempts - 1, 0), enqueued_at = NULL,
               available_at = $3, lease_token = NULL, lease_expires_at = NULL
         WHERE id = $1 AND lease_token = $2 AND status = 'PROCESSING'
        RETURNING id
        """,
        claim.job_id, claim.lease_token, until,
    )
    return updated is not None


async def requeue_failed(conn: asyncpg.Connection, job_id: int) -> bool:
    """Manual retry from the dashboard."""
    updated = await conn.fetchval(
        """
        UPDATE crawl_jobs
           SET status = 'QUEUED', attempts = 0, last_error = NULL, enqueued_at = NULL,
               available_at = now(), finished_at = NULL, worker_id = NULL
         WHERE id = $1 AND status IN ('FAILED', 'SKIPPED')
        RETURNING id
        """,
        job_id,
    )
    return updated is not None


# --------------------------------------------------------------------------- domains (politeness)

async def ensure_domain(conn: asyncpg.Connection, domain: str, crawl_delay_ms: int) -> asyncpg.Record:
    await conn.execute(
        "INSERT INTO domains (domain, crawl_delay_ms) VALUES ($1, $2) ON CONFLICT (domain) DO NOTHING",
        domain, crawl_delay_ms,
    )
    return await conn.fetchrow("SELECT * FROM domains WHERE domain = $1", domain)


async def store_robots(conn: asyncpg.Connection, domain: str, robots_txt: str, crawl_delay_ms: int) -> None:
    await conn.execute(
        "UPDATE domains SET robots_txt = $2, robots_fetched_at = now(), crawl_delay_ms = $3 WHERE domain = $1",
        domain, robots_txt, crawl_delay_ms,
    )


async def next_allowed_at(conn: asyncpg.Connection, domain: str) -> datetime:
    return await conn.fetchval("SELECT greatest(next_allowed_at, now()) FROM domains WHERE domain = $1", domain)


async def reserve_slot(conn: asyncpg.Connection, domain: str) -> datetime:
    """Cluster-wide rate limit: atomically take the next request slot for a domain."""
    return await conn.fetchval(
        """
        UPDATE domains
           SET next_allowed_at = greatest(next_allowed_at, now()) + make_interval(secs => crawl_delay_ms / 1000.0)
         WHERE domain = $1
        RETURNING next_allowed_at - make_interval(secs => crawl_delay_ms / 1000.0)
        """,
        domain,
    )


# --------------------------------------------------------------------------- worker registry

async def heartbeat(
    conn: asyncpg.Connection, worker_id: str, pod_name: str, version: str,
    completed: int, failed: int, in_flight: int, status: str,
) -> None:
    await conn.execute(
        """
        INSERT INTO workers (worker_id, pod_name, version, jobs_completed, jobs_failed, in_flight, status)
        VALUES ($1, $2, $3, $4, $5, $6, $7)
        ON CONFLICT (worker_id) DO UPDATE
           SET last_seen = now(), version = EXCLUDED.version, jobs_completed = EXCLUDED.jobs_completed,
               jobs_failed = EXCLUDED.jobs_failed, in_flight = EXCLUDED.in_flight, status = EXCLUDED.status
        """,
        worker_id, pod_name, version, completed, failed, in_flight, status,
    )
