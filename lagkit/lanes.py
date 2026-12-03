import hashlib
import sys
import threading
import time
import traceback
from collections import deque
from collections.abc import Callable, Iterable
from typing import Any

Message = Any  # any object with key(), offset(), partition(), value()
OnDone = Callable[[int, int], None]


class _Lane:
    def __init__(self, lock: threading.Lock) -> None:
        self.queue: deque[tuple[Message, OnDone]] = deque()
        self.cv = threading.Condition(lock)
        self.thread: threading.Thread | None = None


class KeyLanes:
    """A fixed number of lanes for each partition. The same key always goes to the same
    lane, and each lane is one thread with a FIFO queue, so one key never runs twice at
    the same time and finishes in offset order."""

    def __init__(self, lanes: int, handler: Callable[[Message], None]) -> None:
        self.lanes = lanes
        self.handler = handler
        self._lock = threading.Lock()
        self._idle = threading.Condition(self._lock)
        self._lanes: dict[tuple[int, int], _Lane] = {}
        self._pending: dict[int, int] = {}  # waiting plus running, for each partition
        self._closed = False

    def lane_of(self, key: bytes) -> int:
        # Not crc32: the default partitioner is crc32(key) % partitions, so crc32(key) % lanes
        # would use only lanes / partitions of the lanes of each partition.
        digest = hashlib.blake2b(key, digest_size=4).digest()
        return int.from_bytes(digest, "big") % self.lanes

    def submit(self, partition: int, msg: Message, on_done: OnDone) -> None:
        idx = self.lane_of(msg.key() or b"")
        with self._lock:
            lane = self._lanes.get((partition, idx))
            if lane is None:
                lane = self._lanes[(partition, idx)] = _Lane(self._lock)
                lane.thread = threading.Thread(
                    target=self._work, args=(partition, lane), daemon=True
                )
                lane.thread.start()
            lane.queue.append((msg, on_done))
            self._pending[partition] = self._pending.get(partition, 0) + 1
            lane.cv.notify()

    def _work(self, partition: int, lane: _Lane) -> None:
        while True:
            with self._lock:
                while not lane.queue and not self._closed:
                    lane.cv.wait()
                if not lane.queue:
                    return
                msg, on_done = lane.queue.popleft()
            try:
                self.handler(msg)
                on_done(partition, msg.offset())
            except Exception:
                traceback.print_exc(file=sys.stderr)
            finally:
                with self._lock:
                    self._pending[partition] -= 1
                    self._idle.notify_all()

    def pending(self, partition: int) -> int:
        with self._lock:
            return self._pending.get(partition, 0)

    def _wait(self, parts: Iterable[int] | None, timeout_s: float) -> bool:
        deadline = time.monotonic() + timeout_s
        with self._lock:
            while True:
                keys = self._pending if parts is None else parts
                if sum(self._pending.get(p, 0) for p in keys) == 0:
                    return True
                left = deadline - time.monotonic()
                if left <= 0:
                    return False
                self._idle.wait(left)

    def join(self, timeout_s: float) -> bool:
        return self._wait(None, timeout_s)

    def drain(self, partitions: Iterable[int], timeout_s: float) -> None:
        self._wait(list(partitions), timeout_s)

    def discard(self, partitions: Iterable[int]) -> int:
        ps = set(partitions)
        removed = 0
        with self._lock:
            for (p, _), lane in self._lanes.items():
                if p in ps and lane.queue:
                    n = len(lane.queue)
                    lane.queue.clear()
                    self._pending[p] -= n
                    removed += n
            self._idle.notify_all()
        return removed

    def close(self) -> None:
        with self._lock:
            self._closed = True
            for lane in self._lanes.values():
                lane.queue.clear()
                lane.cv.notify_all()
            threads = [lane.thread for lane in self._lanes.values()]
        for t in threads:
            if t is not None:
                t.join(timeout=5)
