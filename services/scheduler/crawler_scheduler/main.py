"""Scheduler process: consumes submissions + discovered links, runs relay/reaper loops."""

import asyncio
import json
import signal

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import KafkaError
from pydantic import ValidationError

from crawler_common.config import GROUP_SCHEDULER, TOPIC_DISCOVERED, TOPIC_SUBMISSIONS
from crawler_common.health import Health
from crawler_common.infra import create_pool, start_consumer, start_producer
from crawler_common.logs import get_logger, setup_logging
from crawler_common.messages import DiscoveredLinks, SubmissionChunk
from crawler_scheduler import loops, registration
from crawler_scheduler.settings import SchedulerSettings

log = get_logger("scheduler")
TRANSIENT = (OSError, asyncpg.PostgresError, asyncpg.InterfaceError, KafkaError, asyncio.TimeoutError)


async def handle_message(pool, msg, settings) -> None:
    if msg.topic == TOPIC_SUBMISSIONS:
        await registration.handle_submission(pool, SubmissionChunk.model_validate_json(msg.value), settings)
    elif msg.topic == TOPIC_DISCOVERED:
        await registration.handle_discovered(pool, DiscoveredLinks.model_validate_json(msg.value), settings)


async def consume(consumer: AIOKafkaConsumer, pool, settings, health: Health, stop: asyncio.Event) -> None:
    while not stop.is_set():
        batch = await consumer.getmany(timeout_ms=1000, max_records=50)
        health.beat()
        for messages in batch.values():
            for msg in messages:
                delay = 1.0
                while True:
                    try:
                        await handle_message(pool, msg, settings)
                        break
                    except (ValidationError, json.JSONDecodeError, UnicodeDecodeError) as exc:
                        log.error("invalid_message", extra={"topic": msg.topic, "offset": msg.offset, "error": repr(exc)})
                        break
                    except TRANSIENT as exc:
                        if stop.is_set():
                            return  # uncommitted: the message will be redelivered
                        log.warning("message_retry", extra={"topic": msg.topic, "offset": msg.offset, "error": repr(exc)})
                        await asyncio.sleep(delay)
                        delay = min(delay * 2, 30)
                        health.beat()
        if batch:
            await consumer.commit()


async def periodic(name: str, interval: float, fn, stop: asyncio.Event) -> None:
    while not stop.is_set():
        try:
            await fn()
        except Exception as exc:  # noqa: BLE001 - a failed pass is retried on the next tick
            log.error("loop_error", extra={"loop": name, "error": repr(exc)}, exc_info=True)
        try:
            await asyncio.wait_for(stop.wait(), timeout=interval)
        except asyncio.TimeoutError:
            pass


async def run() -> None:
    settings = SchedulerSettings()
    setup_logging(settings.service_name, settings.app_version, settings.pod_name, settings.log_level)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    health = Health(stale_after_s=60)
    server = await health.serve(settings.health_port)
    pool = await create_pool(settings)
    producer: AIOKafkaProducer = await start_producer(settings)
    consumer = await start_consumer(settings, TOPIC_SUBMISSIONS, TOPIC_DISCOVERED,
                                    group_id=GROUP_SCHEDULER, max_poll_records=50)
    log.info("scheduler_started", extra={"max_in_flight": settings.max_in_flight})
    try:
        await asyncio.gather(
            consume(consumer, pool, settings, health, stop),
            periodic("relay", settings.relay_interval_s, lambda: loops.relay_once(pool, producer, settings), stop),
            periodic("reaper", settings.reaper_interval_s, lambda: loops.reap_once(pool, producer, settings), stop),
            periodic("link_relay", settings.link_relay_interval_s,
                     lambda: loops.link_relay_once(pool, producer, settings), stop),
        )
    finally:
        stop.set()
        await consumer.stop()
        await producer.stop()
        await pool.close()
        server.close()
        log.info("scheduler_stopped")


def main() -> None:
    asyncio.run(run())


if __name__ == "__main__":
    main()
