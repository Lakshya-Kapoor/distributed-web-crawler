"""Apply db/migrations/*.sql in order, exactly once each.

Runs as a Compose one-shot service locally and as a Kubernetes Job per deploy.
A PostgreSQL advisory lock serialises concurrent runs.
"""

import asyncio
import os
import sys
from pathlib import Path

import asyncpg

MIGRATIONS_DIR = Path(os.environ.get("MIGRATIONS_DIR", Path(__file__).parent / "migrations"))
LOCK_ID = 815_816


def log(event: str, **fields) -> None:
    import json
    from datetime import UTC, datetime

    print(json.dumps({"ts": datetime.now(UTC).isoformat(), "level": "INFO", "service": "db-migrate",
                      "version": os.environ.get("APP_VERSION", "dev"), "event": event, **fields}), flush=True)


async def connect() -> asyncpg.Connection:
    dsn = (
        f"postgresql://{os.environ.get('POSTGRES_USER', 'crawler')}:{os.environ['POSTGRES_PASSWORD']}"
        f"@{os.environ.get('POSTGRES_HOST', 'postgres')}:{os.environ.get('POSTGRES_PORT', '5432')}"
        f"/{os.environ.get('POSTGRES_DB', 'crawler')}"
    )
    for attempt in range(1, 61):
        try:
            return await asyncpg.connect(dsn)
        except (OSError, asyncpg.PostgresError) as exc:
            log("dependency_unavailable", dependency="postgres", attempt=attempt, error=repr(exc))
            await asyncio.sleep(2)
    raise SystemExit("postgres unavailable")


async def main() -> None:
    conn = await connect()
    try:
        await conn.execute("SELECT pg_advisory_lock($1)", LOCK_ID)
        await conn.execute(
            "CREATE TABLE IF NOT EXISTS schema_migrations (version text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())"
        )
        applied = {r["version"] for r in await conn.fetch("SELECT version FROM schema_migrations")}
        files = sorted(MIGRATIONS_DIR.glob("*.sql"))
        for path in files:
            if path.stem in applied:
                continue
            async with conn.transaction():
                await conn.execute(path.read_text())
                await conn.execute("INSERT INTO schema_migrations (version) VALUES ($1)", path.stem)
            log("migration_applied", migration=path.stem)
        log("migrations_up_to_date", total=len(files))
    finally:
        await conn.execute("SELECT pg_advisory_unlock($1)", LOCK_ID)
        await conn.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as exc:  # noqa: BLE001 - surface any failure as a non-zero exit
        log("migration_failed", error=repr(exc))
        sys.exit(1)
