"""Kafka consumer-lag reader for the dashboard (the same number KEDA scales on)."""

import asyncio
import time

from aiokafka import AIOKafkaConsumer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient

from crawler_common.logs import get_logger

log = get_logger(__name__)


class LagMonitor:
    def __init__(self, bootstrap: str, group: str, topic: str, cache_s: float = 2.0):
        self.bootstrap, self.group, self.topic, self.cache_s = bootstrap, group, topic, cache_s
        self._admin: AIOKafkaAdminClient | None = None
        self._consumer: AIOKafkaConsumer | None = None
        self._cached: tuple[float, dict] | None = None
        self._lock = asyncio.Lock()

    async def _ensure(self) -> None:
        if self._admin is None:
            admin = AIOKafkaAdminClient(bootstrap_servers=self.bootstrap, client_id="api-lag-monitor")
            await admin.start()
            self._admin = admin
        if self._consumer is None:
            consumer = AIOKafkaConsumer(bootstrap_servers=self.bootstrap, enable_auto_commit=False,
                                        client_id="api-lag-monitor")
            await consumer.start()
            self._consumer = consumer

    async def snapshot(self) -> dict:
        async with self._lock:
            if self._cached and time.monotonic() - self._cached[0] < self.cache_s:
                return self._cached[1]
            try:
                await self._ensure()
                assert self._admin and self._consumer
                described = await self._admin.describe_topics([self.topic])
                partitions = sorted(p["partition"] for t in described if t["topic"] == self.topic
                                    for p in t["partitions"])
                tps = [TopicPartition(self.topic, p) for p in partitions]
                ends = await self._consumer.end_offsets(tps) if tps else {}
                committed = await self._admin.list_consumer_group_offsets(self.group)
                rows = []
                for tp in tps:
                    meta = committed.get(tp)
                    done = meta.offset if meta is not None and meta.offset >= 0 else 0
                    rows.append({"partition": tp.partition, "end_offset": ends[tp], "committed": done,
                                 "lag": max(ends[tp] - done, 0)})
                data = {"topic": self.topic, "group": self.group, "partitions": rows,
                        "total_lag": sum(r["lag"] for r in rows), "error": None}
            except Exception as exc:  # noqa: BLE001 - dashboard shows the error instead of failing
                log.warning("lag_unavailable", extra={"error": repr(exc)})
                await self.close()
                data = {"topic": self.topic, "group": self.group, "partitions": [], "total_lag": None, "error": repr(exc)}
            self._cached = (time.monotonic(), data)
            return data

    async def close(self) -> None:
        if self._consumer is not None:
            await self._consumer.stop()
            self._consumer = None
        if self._admin is not None:
            await self._admin.close()
            self._admin = None
