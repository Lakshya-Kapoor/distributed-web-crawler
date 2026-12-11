"""Synthetic website used for deterministic load, scaling and failure demos.

Routes (``{n}`` is any integer; query strings such as ``?run=abc`` are kept on
outgoing links so each load-generator run produces a fresh set of URLs):

    /page/{n}       normal HTML page with LINKS_PER_PAGE links to other pages
    /flaky/{n}      503 with probability FLAKY_RATE, otherwise a page
    /broken/{n}     always 500 -> ends in the dead-letter queue
    /slow/{n}       sleeps SLOW_SECONDS (longer than the crawler timeout)
    /notfound/{n}   404
    /redirect/{n}   302 -> /page/{n}
    /private/{n}    disallowed by robots.txt -> SKIPPED
"""

import asyncio
import os
import random
import time
from html import escape

from fastapi import FastAPI, Request, Response
from fastapi.responses import HTMLResponse, PlainTextResponse, RedirectResponse

from crawler_common.logs import get_logger, setup_logging

NUM_PAGES = int(os.environ.get("NUM_PAGES", "100000"))
LINKS_PER_PAGE = int(os.environ.get("LINKS_PER_PAGE", "5"))
MIN_LATENCY_MS = int(os.environ.get("MIN_LATENCY_MS", "300"))
MAX_LATENCY_MS = int(os.environ.get("MAX_LATENCY_MS", "800"))
FLAKY_RATE = float(os.environ.get("FLAKY_RATE", "0.5"))
SLOW_SECONDS = float(os.environ.get("SLOW_SECONDS", "30"))

setup_logging("testsite", os.environ.get("APP_VERSION", "dev"), os.environ.get("POD_NAME", "testsite"),
              os.environ.get("LOG_LEVEL", "INFO"))
log = get_logger("testsite")
app = FastAPI(title="Crawler test site", docs_url=None, redoc_url=None)


async def _latency() -> None:
    if MAX_LATENCY_MS > 0:
        await asyncio.sleep(random.uniform(MIN_LATENCY_MS, MAX_LATENCY_MS) / 1000)


def _targets(n: int) -> list[int]:
    return [(n * 7 + i * 13 + 1) % NUM_PAGES for i in range(LINKS_PER_PAGE)]


def render_page(n: int, query: str) -> str:
    suffix = f"?{escape(query)}" if query else ""
    links = "\n".join(f'    <li><a href="/page/{t}{suffix}">Page {t}</a></li>' for t in _targets(n))
    return f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>Test page {n}</title>
  <meta name="description" content="Synthetic page number {n} for crawler load testing.">
  <meta property="og:title" content="Synthetic page {n}">
  <link rel="canonical" href="/page/{n}{suffix}">
</head>
<body>
  <h1>Synthetic page {n}</h1>
  <p>This page links to {LINKS_PER_PAGE} other pages.</p>
  <ul>
{links}
  </ul>
</body>
</html>
"""


@app.middleware("http")
async def access_log(request: Request, call_next):
    start = time.perf_counter()
    response = await call_next(request)
    if request.url.path != "/healthz":
        log.info("http_request", extra={"method": request.method, "path": request.url.path,
                                        "http_status": response.status_code,
                                        "duration_ms": round((time.perf_counter() - start) * 1000)})
    return response


@app.get("/healthz")
async def healthz():
    return {"status": "ok"}


@app.get("/robots.txt", response_class=PlainTextResponse)
async def robots():
    return "User-agent: *\nDisallow: /private/\n"


@app.get("/", response_class=HTMLResponse)
async def index(request: Request):
    return render_page(0, request.url.query)


@app.get("/page/{n}", response_class=HTMLResponse)
async def page(n: int, request: Request):
    await _latency()
    return render_page(n, request.url.query)


@app.get("/private/{n}", response_class=HTMLResponse)
async def private(n: int, request: Request):
    return render_page(n, request.url.query)


@app.get("/flaky/{n}")
async def flaky(n: int, request: Request):
    await _latency()
    if random.random() < FLAKY_RATE:
        return Response("temporarily unavailable", status_code=503)
    return HTMLResponse(render_page(n, request.url.query))


@app.get("/broken/{n}")
async def broken(n: int):
    await _latency()
    return Response("internal error", status_code=500)


@app.get("/slow/{n}", response_class=HTMLResponse)
async def slow(n: int, request: Request):
    await asyncio.sleep(SLOW_SECONDS)
    return render_page(n, request.url.query)


@app.get("/notfound/{n}")
async def notfound(n: int):
    return HTMLResponse("<html><head><title>Not found</title></head><body>404</body></html>", status_code=404)


@app.get("/redirect/{n}")
async def redirect(n: int, request: Request):
    suffix = f"?{request.url.query}" if request.url.query else ""
    return RedirectResponse(f"/page/{n}{suffix}", status_code=302)
