"""Submission intake: syntax validation, chunking and publishing to crawl.submissions."""

import asyncio
import random
import secrets
from uuid import UUID, uuid4

import asyncpg
from aiokafka import AIOKafkaProducer

from crawler_common.config import TOPIC_SUBMISSIONS
from crawler_common.messages import SubmissionChunk, encode
from crawler_common.urls import is_valid

# Share of load-generator URLs per testsite route when failures are included.
FAILURE_MIX = [("page", 0.85), ("flaky", 0.05), ("broken", 0.03), ("notfound", 0.02),
               ("redirect", 0.02), ("private", 0.02), ("slow", 0.01)]


def split_valid(urls: list[str]) -> tuple[list[str], list[str]]:
    valid, invalid = [], []
    for url in urls:
        (valid if is_valid(url) else invalid).append(url.strip() if isinstance(url, str) else str(url))
    return valid, invalid


def chunked(items: list[str], size: int) -> list[list[str]]:
    return [items[i:i + size] for i in range(0, len(items), size)]


def loadgen_urls(base: str, count: int, include_failures: bool, num_pages: int = 100000) -> tuple[str, list[str]]:
    run = secrets.token_hex(4)
    numbers = random.sample(range(num_pages), count)
    routes, weights = zip(*FAILURE_MIX)
    urls = []
    for n in numbers:
        route = random.choices(routes, weights)[0] if include_failures else "page"
        urls.append(f"{base.rstrip('/')}/{route}/{n}?run={run}")
    return run, urls


async def create_submission(pool: asyncpg.Pool, producer: AIOKafkaProducer, urls: list[str],
                            max_depth: int, chunk_size: int) -> tuple[UUID, list[str], int]:
    """Returns (submission_id, invalid_urls, chunks). Raises on Kafka failure."""
    valid, invalid = split_valid(urls)
    chunks = chunked(valid, chunk_size)
    submission_id = uuid4()
    async with pool.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO submissions (id, total_urls, invalid_urls, max_depth, chunks_total, status)
            VALUES ($1, $2, $3, $4, $5, $6)
            """,
            submission_id, len(urls), len(invalid), max_depth, len(chunks),
            "RECEIVED" if chunks else "REGISTERED",
        )
    futures = [
        await producer.send(TOPIC_SUBMISSIONS, encode(SubmissionChunk(
            submission_id=submission_id, chunk_no=i, urls=chunk, max_depth=max_depth,
        )), key=str(submission_id).encode())
        for i, chunk in enumerate(chunks)
    ]
    await asyncio.gather(*futures)
    return submission_id, invalid, len(chunks)
