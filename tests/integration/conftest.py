"""Fixtures for integration tests.

Two kinds of tests live here:
* ``isolated_db`` tests exercise the job-state SQL against a throw-away database
  (fresh schema from db/migrations) so no live worker can interfere.
* ``live`` tests drive the running stack end to end through the API, Kafka and
  the shared database.
"""

import asyncio
import os
import secrets
import time
from pathlib import Path

import asyncpg
import httpx
import pytest

from crawler_common.infra import init_connection  # same JSON codecs as the services

MIGRATIONS = Path(os.environ.get("MIGRATIONS_DIR", "/app/migrations"))


def _dsn(db: str) -> str:
    return (f"postgresql://{os.environ['POSTGRES_USER']}:{os.environ['POSTGRES_PASSWORD']}"
            f"@{os.environ.get('POSTGRES_HOST', 'postgres')}:5432/{db}")


@pytest.fixture
async def isolated_db():
    name = f"itest_{secrets.token_hex(4)}"
    admin = await asyncpg.connect(_dsn(os.environ["POSTGRES_DB"]))
    await admin.execute(f'CREATE DATABASE "{name}"')
    pool = await asyncpg.create_pool(_dsn(name), min_size=2, max_size=60, init=init_connection)
    try:
        for path in sorted(MIGRATIONS.glob("*.sql")):
            await pool.execute(path.read_text())
        yield pool
    finally:
        await pool.close()
        await admin.execute(f'DROP DATABASE "{name}" WITH (FORCE)')
        await admin.close()


@pytest.fixture
async def live_db():
    pool = await asyncpg.create_pool(_dsn(os.environ["POSTGRES_DB"]), min_size=1, max_size=5, init=init_connection)
    yield pool
    await pool.close()


@pytest.fixture
async def api():
    async with httpx.AsyncClient(base_url=os.environ.get("API_URL", "http://api:8000"), timeout=30) as client:
        yield client


@pytest.fixture
def testsite() -> str:
    return os.environ.get("TESTSITE_URL", "http://testsite:8000")


@pytest.fixture
def run_id() -> str:
    return secrets.token_hex(4)


async def wait_until(predicate, timeout: float, interval: float = 1.0, what: str = "condition"):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = await predicate()
        if last:
            return last
        await asyncio.sleep(interval)
    raise AssertionError(f"timed out after {timeout}s waiting for {what}; last value: {last!r}")
