"""Crawler worker process: one Kafka consumer in group ``crawler-workers``.

Messages are processed through a sliding window of ``WORKER_CONCURRENCY``
in-flight jobs (a slow page never blocks the others). An offset is committed
only once it and every earlier offset of its partition reached a durable
outcome in PostgreSQL (at-least-once). Redeliveries are harmless because
claiming is atomic and every write is fenced by the lease token.
"""

import asyncio
import json
import signal

import asyncpg
from aiokafka import AIOKafkaConsumer, ConsumerRebalanceListener, TopicPartition
from aiokafka.errors import CommitFailedError, IllegalStateError, KafkaError
from pydantic import ValidationError

from crawler_common import jobs
from crawler_common.config import GROUP_WORKERS, TOPIC_JOBS
from crawler_common.health import Health
from crawler_common.infra import create_pool, start_consumer, start_producer
from crawler_common.logs import get_logger, setup_logging
from crawler_common.messages import JobMessage
from crawler_worker.fetcher import Fetcher
from crawler_worker.offsets import OffsetTracker
from crawler_worker.processor import Processor
from crawler_worker.robots import RobotsCache
from crawler_worker.settings import WorkerSettings

log = get_logger("worker")
TRANSIENT = (OSError, asyncpg.PostgresError, asyncpg.InterfaceError, KafkaError, asyncio.TimeoutError)


class WorkerLoop(ConsumerRebalanceListener):
    def __init__(self, proc: Processor, settings: WorkerSettings, health: Health, stop: asyncio.Event):
        self.proc, self.settings, self.health, self.stop = proc, settings, health, stop
        self.consumer: AIOKafkaConsumer | None = None
        self.tracker = OffsetTracker()
        self.tasks: dict[asyncio.Task, tuple] = {}

    # -- rebalance hooks ---------------------------------------------------------------------------
    async def on_partitions_revoked(self, revoked) -> None:
        revoked = set(revoked)
        pending = [t for t, (tp, _) in self.tasks.items() if tp in revoked]
        if pending:
            log.info("rebalance_draining", extra={"worker_id": self.proc.worker_id, "in_flight": len(pending)})
            await asyncio.wait(pending, timeout=self.settings.drain_timeout_s)
        await self.commit(only=revoked)
        self.tracker.drop(revoked)

    async def on_partitions_assigned(self, assigned) -> None:
        log.info("partitions_assigned", extra={"worker_id": self.proc.worker_id,
                                               "partitions": sorted(tp.partition for tp in assigned)})

    # -- processing --------------------------------------------------------------------------------
    async def _run(self, msg) -> None:
        try:
            job = JobMessage.model_validate_json(msg.value)
        except (ValidationError, json.JSONDecodeError, UnicodeDecodeError) as exc:
            log.error("invalid_message", extra={"partition": msg.partition, "offset": msg.offset, "error": repr(exc)})
            self._finished(msg)
            return
        delay = 1.0
        while True:
            try:
                await self.proc.process(job)
                break
            except TRANSIENT as exc:
                if self.stop.is_set():
                    return  # not marked finished: redelivered to whoever owns the partition next
                log.warning("job_processing_retry", extra={"job_id": job.job_id, "error": repr(exc),
                                                            "worker_id": self.proc.worker_id})
                await asyncio.sleep(delay)
                delay = min(delay * 2, 30)
            except Exception as exc:  # noqa: BLE001 - a bug must not stall the partition; the reaper recovers the job
                log.error("job_processing_error", extra={"job_id": job.job_id, "error": repr(exc),
                                                          "worker_id": self.proc.worker_id}, exc_info=True)
                break
        self._finished(msg)

    def _finished(self, msg) -> None:
        self.tracker.finished(TopicPartition(msg.topic, msg.partition), msg.offset)

    async def commit(self, only=None) -> None:
        ready = self.tracker.take_ready(only)
        if not ready or self.consumer is None:
            return
        try:
            await self.consumer.commit(ready)
        except (CommitFailedError, IllegalStateError) as exc:
            # Partitions moved; the new owner re-reads these messages and its claims are no-ops.
            log.warning("commit_failed", extra={"error": repr(exc), "worker_id": self.proc.worker_id})

    async def run(self) -> None:
        assert self.consumer is not None
        consumer = self.consumer
        window = self.settings.worker_concurrency
        while not self.stop.is_set():
            free = window - len(self.tasks)
            if free <= 0:
                # Window full: wake up as soon as any job finishes (heartbeats run in the background).
                await asyncio.wait(list(self.tasks), timeout=1.0, return_when=asyncio.FIRST_COMPLETED)
                await self.commit()
                self.health.beat(in_flight=len(self.tasks), completed=self.proc.stats.completed)
                continue
            batch = await consumer.getmany(timeout_ms=500, max_records=free)
            for tp, messages in batch.items():
                for msg in messages:
                    self.tracker.started(tp, msg.offset)
                    task = asyncio.create_task(self._run(msg))
                    self.tasks[task] = (tp, msg.offset)
                    task.add_done_callback(lambda t: self.tasks.pop(t, None))
            await self.commit()
            self.health.beat(in_flight=len(self.tasks), completed=self.proc.stats.completed)

        # Graceful shutdown (SIGTERM on scale-down / rolling update): finish what we hold.
        if self.tasks:
            log.info("worker_draining", extra={"worker_id": self.proc.worker_id, "in_flight": len(self.tasks)})
            await asyncio.wait(list(self.tasks), timeout=self.settings.drain_timeout_s)
        await self.commit()


async def heartbeat_loop(proc: Processor, settings: WorkerSettings, state: dict, stop: asyncio.Event) -> None:
    while True:
        try:
            async with proc.pool.acquire() as conn:
                await jobs.heartbeat(conn, proc.worker_id, settings.pod_name, settings.app_version,
                                     proc.stats.completed, proc.stats.failed, proc.stats.in_flight, state["status"])
        except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError) as exc:
            log.warning("heartbeat_failed", extra={"error": repr(exc)})
        if stop.is_set():
            return
        try:
            await asyncio.wait_for(stop.wait(), timeout=settings.heartbeat_interval_s)
        except asyncio.TimeoutError:
            pass


async def run() -> None:
    settings = WorkerSettings()
    setup_logging(settings.service_name, settings.app_version, settings.pod_name, settings.log_level)
    worker_id = settings.pod_name
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    health = Health(stale_after_s=120)
    server = await health.serve(settings.health_port)
    pool = await create_pool(settings)
    producer = await start_producer(settings)
    fetcher = Fetcher(user_agent=settings.user_agent, timeout_s=settings.fetch_timeout_s,
                      max_bytes=settings.max_body_bytes, max_redirects=settings.max_redirects,
                      allowlist=settings.allowlist())
    robots = RobotsCache(fetcher, settings.user_agent, settings.robots_ttl_s, settings.default_crawl_delay_ms)
    proc = Processor(settings=settings, pool=pool, producer=producer, fetcher=fetcher, robots=robots, worker_id=worker_id)
    state = {"status": "RUNNING"}
    hb_stop = asyncio.Event()
    hb_task = asyncio.create_task(heartbeat_loop(proc, settings, state, hb_stop))

    worker_loop = WorkerLoop(proc, settings, health, stop)
    worker_loop.consumer = await start_consumer(settings, TOPIC_JOBS, group_id=GROUP_WORKERS,
                                                max_poll_records=settings.worker_concurrency, listener=worker_loop)
    log.info("worker_started", extra={"worker_id": worker_id, "concurrency": settings.worker_concurrency,
                                      "lease_seconds": settings.lease_seconds})
    try:
        await worker_loop.run()
    finally:
        state["status"] = "DRAINING"
        try:
            await worker_loop.consumer.stop()  # leaves the group so partitions move immediately
        except KafkaError as exc:
            log.warning("consumer_stop_failed", extra={"error": repr(exc)})
        state["status"] = "STOPPED"
        hb_stop.set()
        await hb_task
        await producer.stop()
        await fetcher.close()
        await pool.close()
        server.close()
        log.info("worker_stopped", extra={"worker_id": worker_id, "completed": proc.stats.completed,
                                          "failed": proc.stats.failed})


def main() -> None:
    asyncio.run(run())


if __name__ == "__main__":
    main()
