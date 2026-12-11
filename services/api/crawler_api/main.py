"""REST API for the dashboard (ARCHITECTURE.md §9)."""

import time
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Literal
from uuid import UUID

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from crawler_common import jobs
from crawler_common.config import GROUP_WORKERS, TOPIC_JOBS
from crawler_common.infra import create_pool, start_producer
from crawler_common.logs import get_logger, setup_logging
from crawler_api.lag import LagMonitor
from crawler_api.settings import ApiSettings
from crawler_api.submissions import create_submission, loadgen_urls

settings = ApiSettings()
setup_logging(settings.service_name, settings.app_version, settings.pod_name, settings.log_level)
log = get_logger("api")

Status = Literal["QUEUED", "PROCESSING", "COMPLETED", "FAILED", "SKIPPED"]
STATUSES = ("QUEUED", "PROCESSING", "COMPLETED", "FAILED", "SKIPPED")


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.pool = await create_pool(settings)
    app.state.producer = await start_producer(settings)
    app.state.lag = LagMonitor(settings.kafka_bootstrap_servers, GROUP_WORKERS, TOPIC_JOBS)
    log.info("api_started")
    yield
    await app.state.lag.close()
    await app.state.producer.stop()
    await app.state.pool.close()


app = FastAPI(title="Distributed Crawler API", version=settings.app_version, lifespan=lifespan,
              docs_url="/api/docs", openapi_url="/api/openapi.json")
if settings.cors_origins:
    app.add_middleware(CORSMiddleware, allow_origins=settings.cors_origins.split(","),
                       allow_methods=["*"], allow_headers=["*"])


@app.middleware("http")
async def access_log(request: Request, call_next):
    start = time.perf_counter()
    try:
        response = await call_next(request)
    except Exception:
        log.exception("unhandled_error", extra={"method": request.method, "path": request.url.path})
        return JSONResponse({"detail": "internal error"}, status_code=500)
    if request.url.path not in ("/healthz", "/readyz"):
        log.info("http_request", extra={
            "method": request.method, "path": request.url.path, "http_status": response.status_code,
            "duration_ms": round((time.perf_counter() - start) * 1000)})
    return response


# ----------------------------------------------------------------------------- probes / version

@app.get("/healthz")
async def healthz():
    return {"status": "ok"}


@app.get("/readyz")
async def readyz(request: Request):
    try:
        async with request.app.state.pool.acquire(timeout=2) as conn:
            await conn.fetchval("SELECT 1")
    except Exception as exc:  # noqa: BLE001
        return JSONResponse({"status": "unavailable", "error": repr(exc)}, status_code=503)
    return {"status": "ready"}


@app.get("/api/v1/version")
async def version():
    return {"service": "api", "version": settings.app_version, "pod": settings.pod_name}


# ----------------------------------------------------------------------------- submissions

class SubmissionIn(BaseModel):
    urls: list[str] = Field(min_length=1)
    max_depth: int = Field(default=0, ge=0)


class LoadgenIn(BaseModel):
    count: int = Field(default=1000, ge=1, le=10000)
    max_depth: int = Field(default=0, ge=0)
    include_failures: bool = False


async def _submit(request: Request, urls: list[str], max_depth: int) -> dict:
    if len(urls) > settings.max_urls_per_request:
        raise HTTPException(413, f"at most {settings.max_urls_per_request} URLs per request")
    if max_depth > settings.max_depth_limit:
        raise HTTPException(422, f"max_depth must be <= {settings.max_depth_limit}")
    try:
        sid, invalid, chunks = await create_submission(
            request.app.state.pool, request.app.state.producer, urls, max_depth, settings.chunk_size)
    except Exception as exc:  # noqa: BLE001
        log.error("submission_publish_failed", extra={"error": repr(exc), "urls": len(urls)})
        raise HTTPException(503, "could not enqueue submission, please retry") from exc
    log.info("submission_received", extra={"submission_id": str(sid), "total": len(urls),
                                           "invalid": len(invalid), "chunks": chunks, "max_depth": max_depth})
    return {"submission_id": str(sid), "total": len(urls), "invalid": len(invalid),
            "invalid_urls": invalid[:100], "chunks": chunks}


@app.post("/api/v1/submissions", status_code=202)
async def submit(body: SubmissionIn, request: Request):
    return await _submit(request, body.urls, body.max_depth)


@app.post("/api/v1/loadgen", status_code=202)
async def loadgen(body: LoadgenIn, request: Request):
    if not settings.enable_loadgen:
        raise HTTPException(404, "load generator disabled")
    run, urls = loadgen_urls(settings.testsite_base_url, body.count, body.include_failures)
    result = await _submit(request, urls, body.max_depth)
    return {**result, "run": run}


@app.get("/api/v1/submissions")
async def list_submissions(request: Request, limit: int = Query(20, ge=1, le=100)):
    rows = await request.app.state.pool.fetch(
        "SELECT * FROM submissions ORDER BY created_at DESC LIMIT $1", limit)
    return [_submission(r) for r in rows]


@app.get("/api/v1/submissions/{submission_id}")
async def get_submission(submission_id: UUID, request: Request):
    row = await request.app.state.pool.fetchrow("SELECT * FROM submissions WHERE id = $1", submission_id)
    if row is None:
        raise HTTPException(404, "submission not found")
    counts = await request.app.state.pool.fetch(
        "SELECT status, count(*) AS n FROM crawl_jobs WHERE submission_id = $1 GROUP BY status", submission_id)
    return {**_submission(row), "jobs_by_status": {r["status"]: r["n"] for r in counts}}


def _submission(r) -> dict:
    return {"id": str(r["id"]), "created_at": r["created_at"], "total_urls": r["total_urls"],
            "invalid_urls": r["invalid_urls"], "accepted": r["accepted"], "duplicates": r["duplicates"],
            "max_depth": r["max_depth"], "status": r["status"],
            "chunks_total": r["chunks_total"], "chunks_done": r["chunks_done"]}


# ----------------------------------------------------------------------------- jobs

JOB_COLUMNS = """
    j.id, j.url, j.normalized_url, j.domain, j.status, j.attempts, j.max_attempts, j.depth, j.max_depth,
    j.submission_id, j.parent_job_id, j.worker_id, j.last_error, j.created_at, j.updated_at,
    j.started_at, j.finished_at, j.available_at, r.title, r.http_status, r.fetch_ms
"""


def _job(r) -> dict:
    d = dict(r)
    if d.get("submission_id"):
        d["submission_id"] = str(d["submission_id"])
    return d


@app.get("/api/v1/jobs")
async def list_jobs(
    request: Request,
    status: Status | None = None,
    domain: str | None = None,
    q: str | None = Query(None, max_length=200),
    submission_id: UUID | None = None,
    page: int = Query(1, ge=1),
    size: int = Query(50, ge=1, le=200),
):
    where, args = [], []
    if status:
        args.append(status)
        where.append(f"j.status = ${len(args)}")
    if domain:
        args.append(domain.lower())
        where.append(f"j.domain = ${len(args)}")
    if submission_id:
        args.append(submission_id)
        where.append(f"j.submission_id = ${len(args)}")
    if q:
        args.append(f"%{q}%")
        where.append(f"(j.normalized_url ILIKE ${len(args)} OR r.title ILIKE ${len(args)})")
    clause = ("WHERE " + " AND ".join(where)) if where else ""
    pool = request.app.state.pool
    total = await pool.fetchval(
        f"SELECT count(*) FROM crawl_jobs j LEFT JOIN crawl_results r ON r.job_id = j.id {clause}", *args)
    rows = await pool.fetch(
        f"""SELECT {JOB_COLUMNS} FROM crawl_jobs j LEFT JOIN crawl_results r ON r.job_id = j.id {clause}
            ORDER BY j.id DESC LIMIT {size} OFFSET {(page - 1) * size}""",
        *args,
    )
    return {"total": total, "page": page, "size": size, "items": [_job(r) for r in rows]}


@app.get("/api/v1/jobs/{job_id}")
async def get_job(job_id: int, request: Request):
    row = await request.app.state.pool.fetchrow(
        """SELECT j.*, r.final_url, r.http_status, r.content_type, r.content_length, r.title, r.meta_description,
                  r.canonical_url, r.language, r.meta, r.links, r.links_count, r.fetch_ms,
                  r.worker_id AS result_worker_id, r.fetched_at
             FROM crawl_jobs j LEFT JOIN crawl_results r ON r.job_id = j.id WHERE j.id = $1""",
        job_id,
    )
    if row is None:
        raise HTTPException(404, "job not found")
    d = _job(row)
    d.pop("lease_token", None)
    d.pop("url_hash", None)
    return d


@app.post("/api/v1/jobs/{job_id}/retry", status_code=202)
async def retry_job(job_id: int, request: Request):
    async with request.app.state.pool.acquire() as conn:
        ok = await jobs.requeue_failed(conn, job_id)
    if not ok:
        raise HTTPException(409, "only FAILED or SKIPPED jobs can be retried")
    log.info("job_manual_retry", extra={"job_id": job_id})
    return {"job_id": job_id, "status": "QUEUED"}


# ----------------------------------------------------------------------------- stats / workers / queue

@app.get("/api/v1/stats")
async def stats(request: Request):
    pool = request.app.state.pool
    by_status = {s: 0 for s in STATUSES}
    for r in await pool.fetch("SELECT status, count(*) AS n FROM crawl_jobs GROUP BY status"):
        by_status[r["status"]] = r["n"]
    t = await pool.fetchrow(
        """
        SELECT count(*) FILTER (WHERE status = 'COMPLETED' AND finished_at > now() - interval '1 minute')   AS c1,
               count(*) FILTER (WHERE status = 'COMPLETED' AND finished_at > now() - interval '5 minutes')  AS c5,
               count(*) FILTER (WHERE status = 'COMPLETED' AND finished_at > now() - interval '15 minutes') AS c15,
               count(*) FILTER (WHERE status = 'FAILED'    AND finished_at > now() - interval '15 minutes') AS f15
          FROM crawl_jobs WHERE finished_at > now() - interval '15 minutes'
        """
    )
    avg_fetch = await pool.fetchval(
        "SELECT round(avg(fetch_ms)) FROM crawl_results WHERE fetched_at > now() - interval '5 minutes'")
    active = await pool.fetchval(
        "SELECT count(*) FROM workers WHERE status <> 'STOPPED' AND last_seen > now() - make_interval(secs => $1)",
        settings.worker_stale_after_s)
    submissions = await pool.fetchval("SELECT count(*) FROM submissions")
    total = sum(by_status.values())
    return {
        "total_jobs": total,
        "by_status": by_status,
        "pending": by_status["QUEUED"] + by_status["PROCESSING"],
        "submissions": submissions,
        "throughput_per_min": {"1m": t["c1"], "5m": round(t["c5"] / 5, 1), "15m": round(t["c15"] / 15, 1)},
        "failed_15m": t["f15"],
        "avg_fetch_ms_5m": int(avg_fetch) if avg_fetch is not None else None,
        "active_workers": active,
    }


@app.get("/api/v1/stats/timeseries")
async def timeseries(request: Request, minutes: int = Query(30, ge=1, le=240), bucket_s: int = Query(10, ge=5, le=300)):
    rows = await request.app.state.pool.fetch(
        """
        SELECT to_timestamp(floor(extract(epoch FROM finished_at) / $2) * $2) AS bucket,
               count(*) FILTER (WHERE status = 'COMPLETED') AS completed,
               count(*) FILTER (WHERE status = 'FAILED') AS failed
          FROM crawl_jobs
         WHERE finished_at > now() - make_interval(mins => $1)
         GROUP BY bucket ORDER BY bucket
        """,
        minutes, bucket_s,
    )
    found = {int(r["bucket"].timestamp()): r for r in rows}
    now = datetime.now(UTC)
    start = int((now - timedelta(minutes=minutes)).timestamp()) // bucket_s * bucket_s
    series = []
    for ts in range(start, int(now.timestamp()) + 1, bucket_s):
        r = found.get(ts)
        series.append({"t": datetime.fromtimestamp(ts, UTC).isoformat(),
                       "completed": r["completed"] if r else 0, "failed": r["failed"] if r else 0})
    return {"bucket_s": bucket_s, "points": series}


@app.get("/api/v1/workers")
async def workers(request: Request):
    rows = await request.app.state.pool.fetch(
        """
        SELECT worker_id, pod_name, version, started_at, last_seen, jobs_completed, jobs_failed, in_flight,
               CASE WHEN status <> 'STOPPED' AND last_seen < now() - make_interval(secs => $1) THEN 'LOST'
                    ELSE status END AS status
          FROM workers
         WHERE last_seen > now() - interval '10 minutes'
         ORDER BY started_at DESC
        """,
        settings.worker_stale_after_s,
    )
    return [dict(r) for r in rows]


@app.get("/api/v1/queue")
async def queue(request: Request):
    return await request.app.state.lag.snapshot()
