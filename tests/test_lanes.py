import threading
import time
import zlib
from collections import defaultdict
from dataclasses import dataclass

import pytest

from lagkit.lanes import KeyLanes


@dataclass
class FakeMessage:
    key_: bytes
    offset_: int
    partition_: int

    def __init__(self, key: bytes, offset: int, partition: int) -> None:
        self.key_, self.offset_, self.partition_ = key, offset, partition

    def key(self) -> bytes:
        return self.key_

    def offset(self) -> int:
        return self.offset_

    def partition(self) -> int:
        return self.partition_

    def value(self) -> bytes:
        return b"{}"


def test_same_key_never_overlaps_and_keeps_offset_order():
    active: dict[bytes, int] = defaultdict(int)
    seen: list[tuple[bytes, int]] = []
    overlap: list[bool] = []
    lock = threading.Lock()

    def handler(m):
        with lock:
            active[m.key()] += 1
            overlap.append(active[m.key()] > 1)
        time.sleep(0.001)
        with lock:
            seen.append((m.key(), m.offset()))
            active[m.key()] -= 1

    lanes = KeyLanes(4, handler)
    for o in range(200):
        lanes.submit(
            0,
            FakeMessage(key=f"k{o % 5}".encode(), offset=o, partition=0),
            on_done=lambda p, o: None,
        )
    assert lanes.join(timeout_s=5)
    lanes.close()
    assert not any(overlap) and len(seen) == 200
    for k in {k for k, _ in seen}:
        offsets = [o for kk, o in seen if kk == k]
        assert offsets == sorted(offsets)


def test_discard_removes_only_waiting_messages():
    gate = threading.Event()
    lanes = KeyLanes(1, lambda m: gate.wait(2))
    for o in range(5):
        lanes.submit(0, FakeMessage(key=b"a", offset=o, partition=0), on_done=lambda p, o: None)
    time.sleep(0.05)
    assert lanes.discard([0]) == 4
    gate.set()
    assert lanes.join(timeout_s=2)
    lanes.close()


def test_on_done_runs_after_the_handler_and_pending_counts_in_flight():
    gate = threading.Event()
    finished: list[tuple[int, int]] = []
    lanes = KeyLanes(2, lambda m: gate.wait(2))
    lanes.submit(
        1,
        FakeMessage(key=b"a", offset=7, partition=1),
        on_done=lambda p, o: finished.append((p, o)),
    )
    time.sleep(0.05)
    assert lanes.pending(1) == 1 and finished == []
    gate.set()
    assert lanes.join(timeout_s=2) and finished == [(1, 7)] and lanes.pending(1) == 0
    lanes.close()


@pytest.mark.parametrize("fix", [False, True])
def test_lanes_raise_throughput(kafka, run_consumers, fix):
    topic = kafka.topic(partitions=2)
    kafka.produce(topic, n=400)
    with run_consumers(
        topic, count=1, handler_ms=20, fix_concurrency=fix, fix_commit_after=True
    ) as g:
        g.wait_processed(400, timeout_s=60)
    done = [r["t"] for r in g.records() if r["ev"] == "done"]
    took = max(done) - min(done)  # handler time only, not the join
    serial = 400 * 0.020  # one thread, one message at a time
    if fix:
        assert took < 0.5 * serial
    else:
        assert took >= 0.9 * serial


def test_lane_choice_does_not_follow_the_partitioner():
    # The default librdkafka partitioner is crc32(key) % partitions. A lane choice of
    # crc32(key) % lanes would put the keys of partition 0 of 4 on only 2 of 8 lanes.
    keys = [k for k in (f"t-{i}".encode() for i in range(400)) if zlib.crc32(k) % 4 == 0]
    lanes = KeyLanes(8, lambda m: None)
    assert len({lanes.lane_of(k) for k in keys}) == 8
    lanes.close()


def test_handler_error_skips_on_done_and_calls_on_error():
    errors, finished = [], []

    def handler(m):
        if m.offset() == 1:
            raise ValueError("boom")

    lanes = KeyLanes(1, handler, on_error=lambda p, m, e: errors.append((p, m.offset())))
    for o in range(3):
        lanes.submit(0, _Msg(b"k", o), lambda p, o: finished.append(o))
    assert lanes.join(timeout_s=2)
    # offset 1 failed: no on_done for it, and the rest of the lane is dropped
    assert finished == [0] and errors == [(0, 1)] and lanes.pending(0) == 0
    lanes.close()


def test_discard_retires_the_lanes_of_the_partition():
    lanes = KeyLanes(4, lambda m: None)
    for o in range(20):
        lanes.submit(0, _Msg(f"k{o}".encode(), o), lambda p, o: None)
        lanes.submit(1, _Msg(f"k{o}".encode(), o), lambda p, o: None)
    assert lanes.join(timeout_s=2)
    before = lanes.lane_count()
    lanes.discard([0])
    assert lanes.lane_count() == before - 4
    lanes.close()


class _Msg:
    def __init__(self, key: bytes, offset: int) -> None:
        self._key, self._offset = key, offset

    def key(self):
        return self._key

    def offset(self):
        return self._offset
