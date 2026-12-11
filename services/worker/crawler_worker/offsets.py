"""Per-partition commit bookkeeping for out-of-order message completion.

Messages of one partition are processed concurrently and may finish in any
order. An offset may only be committed once every earlier offset of that
partition has finished, otherwise a crash could skip unfinished work.
"""

from collections import deque
from typing import Hashable


class OffsetTracker:
    def __init__(self) -> None:
        self._started: dict[Hashable, deque[int]] = {}
        self._done: dict[Hashable, set[int]] = {}
        self._ready: dict[Hashable, int] = {}

    def started(self, tp: Hashable, offset: int) -> None:
        self._started.setdefault(tp, deque()).append(offset)
        self._done.setdefault(tp, set())

    def finished(self, tp: Hashable, offset: int) -> None:
        if tp not in self._started:
            return  # partition was revoked meanwhile
        done = self._done[tp]
        done.add(offset)
        started = self._started[tp]
        while started and started[0] in done:
            head = started.popleft()
            done.discard(head)
            self._ready[tp] = head + 1  # Kafka commits the *next* offset to read

    def take_ready(self, only: set | None = None) -> dict[Hashable, int]:
        """Commit points accumulated since the last call (optionally for some partitions only)."""
        picked = {tp: off for tp, off in self._ready.items() if only is None or tp in only}
        for tp in picked:
            del self._ready[tp]
        return picked

    def drop(self, tps) -> None:
        for tp in tps:
            self._started.pop(tp, None)
            self._done.pop(tp, None)
            self._ready.pop(tp, None)
