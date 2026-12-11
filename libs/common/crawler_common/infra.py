"""Connections to PostgreSQL and Kafka, retried until the dependency is up.

Services start in any order (Compose and Kubernetes don't guarantee Kafka is
ready first), so connecting waits instead of crashing.
"""

import asyncio
import json

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRebalanceListener
from aiokafka.errors import KafkaError

from crawler_common.config import CommonSettings
from crawler_common.logs import get_logger

log = get_logger(__name__)


async def _retry(what: str, factory, attempts: int = 60, delay: float = 2.0):
    for attempt in range(1, attempts + 1):
        try:
            return await factory()
        except (OSError, asyncpg.PostgresError, KafkaError, asyncio.TimeoutError) as exc:
            if attempt == attempts:
                raise
            log.warning("dependency_unavailable", extra={"dependency": what, "attempt": attempt, "error": repr(exc)})
            await asyncio.sleep(delay)


async def init_connection(conn: asyncpg.Connection) -> None:
    for typ in ("json", "jsonb"):
        await conn.set_type_codec(typ, encoder=json.dumps, decoder=json.loads, schema="pg_catalog")


async def create_pool(settings: CommonSettings) -> asyncpg.Pool:
    return await _retry(
        "postgres",
        lambda: asyncpg.create_pool(
            settings.dsn,
            min_size=settings.db_pool_min,
            max_size=settings.db_pool_max,
            init=init_connection,
            command_timeout=30,
        ),
    )


async def start_producer(settings: CommonSettings) -> AIOKafkaProducer:
    async def factory():
        producer = AIOKafkaProducer(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            client_id=f"{settings.service_name}-{settings.pod_name}",
            acks="all",
            enable_idempotence=True,
            linger_ms=10,
        )
        try:
            await producer.start()
        except Exception:
            await producer.stop()
            raise
        return producer

    return await _retry("kafka", factory)


async def start_consumer(settings: CommonSettings, *topics: str, group_id: str, max_poll_records: int,
                         listener: ConsumerRebalanceListener | None = None) -> AIOKafkaConsumer:
    async def factory():
        consumer = AIOKafkaConsumer(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            group_id=group_id,
            client_id=f"{settings.service_name}-{settings.pod_name}",
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            max_poll_records=max_poll_records,
            session_timeout_ms=30000,
            heartbeat_interval_ms=3000,
            max_poll_interval_ms=300000,
        )
        try:
            await consumer.start()
            consumer.subscribe(list(topics), listener=listener)
        except Exception:
            await consumer.stop()
            raise
        return consumer

    return await _retry("kafka", factory)
