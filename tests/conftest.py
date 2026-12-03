import os
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field, replace

import pytest
from confluent_kafka import Consumer, TopicPartition

from lagkit.admin import ensure_topic, partition_count, wait_for_broker
from lagkit.consumer import LagConsumer
from lagkit.eventlog import EventLog, read_logs
from lagkit.producer import LoadProducer, make_events
from lagkit.settings import Settings, client_config

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:59092")


@dataclass
class KafkaHandle:
    bootstrap: str

    def topic(self, partitions: int) -> str:
        name = f"t-{uuid.uuid4().hex}"
        ensure_topic(self.bootstrap, name, partitions)
        return name

    def produce(
        self,
        topic: str,
        n: int,
        partition: int | None = None,
        fix_hot_key: bool = False,
        **event_kw,
    ) -> None:
        kw = dict(
            tenants=20,
            entities_per_tenant=100,
            hot_share=0,
            slow_every=0,
            slow_burst=0,
            slow_ms=0,
            seed=1,
        )
        kw.update(event_kw)
        p = LoadProducer(self.bootstrap, topic, fix_hot_key)
        for e in make_events(n, **kw):
            p.send(e, partition)
        assert p.flush(30) == 0

    def end_offsets(self, topic: str) -> dict[int, int]:
        c = self._group_client(f"g-ends-{uuid.uuid4().hex}")
        n = partition_count(self.bootstrap, topic)
        ends = {
            p: c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1] for p in range(n)
        }
        c.close()
        return ends

    def _group_client(self, group: str) -> Consumer:
        return Consumer(
            {**client_config(self.bootstrap), "group.id": group, "enable.auto.commit": False}
        )

    def committed(self, group: str, topic: str) -> dict[int, int]:
        c = self._group_client(group)
        n = partition_count(self.bootstrap, topic)
        tps = c.committed([TopicPartition(topic, p) for p in range(n)], timeout=10)
        c.close()
        return {tp.partition: tp.offset for tp in tps if tp.offset >= 0}

    def commit(self, group: str, topic: str, offsets: dict[int, int]) -> None:
        c = self._group_client(group)
        c.commit(
            offsets=[TopicPartition(topic, p, o) for p, o in offsets.items()], asynchronous=False
        )
        c.close()


@pytest.fixture(scope="session")
def kafka() -> KafkaHandle:
    wait_for_broker(BOOTSTRAP, 60)
    return KafkaHandle(BOOTSTRAP)


@dataclass
class _Member:
    consumer: LagConsumer
    thread: threading.Thread
    log: EventLog


@dataclass
class ConsumerGroup:
    topic: str
    group_id: str
    events_dir: str
    partitions: int
    base: Settings
    stop: threading.Event = field(default_factory=threading.Event)
    members: list[_Member] = field(default_factory=list)

    def _start(self) -> None:
        name = f"c-{len(self.members)}"
        s = replace(self.base, consumer_name=name, events_path=f"{self.events_dir}/{name}.jsonl")
        log = EventLog(s.events_path, name)
        c = LagConsumer(s, log)
        t = threading.Thread(target=c.run, args=(self.stop,), daemon=True)
        t.start()
        self.members.append(_Member(c, t, log))

    def records(self) -> list[dict]:
        return read_logs(self.events_dir)

    def assignments(self) -> dict[str, set[int]]:
        return {m.consumer.s.consumer_name: m.consumer.assignment() for m in self.members}

    def _all_owned(self) -> bool:
        owned = [p for parts in self.assignments().values() for p in parts]
        return sorted(owned) == list(range(self.partitions))

    def wait_owned(self, timeout_s: float = 30, quiet_s: float = 0.0) -> None:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            if self._all_owned():
                cb = [r["t"] for r in self.records() if r["ev"] in ("assign", "revoke", "lost")]
                if not cb or time.time() - cb[-1] >= quiet_s:
                    return
            time.sleep(0.1)
        raise AssertionError(f"partitions not owned in {timeout_s}s: {self.assignments()}")

    def wait_processed(self, n: int, timeout_s: float) -> None:
        deadline = time.monotonic() + timeout_s
        got = 0
        while time.monotonic() < deadline:
            got = len({(r["p"], r["o"]) for r in self.records() if r["ev"] == "done"})
            if got >= n:
                return
            time.sleep(0.2)
        raise AssertionError(f"processed {got} of {n} in {timeout_s}s")

    def add_consumer(self) -> None:
        self._start()
        name = self.members[-1].consumer.s.consumer_name
        deadline = time.monotonic() + 30
        while not any(r["ev"] == "assign" and r["c"] == name for r in self.records()):
            if time.monotonic() > deadline:
                raise AssertionError(f"{name} did not join in 30s")
            time.sleep(0.1)
        self.wait_owned(timeout_s=30, quiet_s=1.0)

    def mark(self) -> float:
        return time.time()

    def shutdown(self) -> None:
        self.stop.set()
        for m in self.members:
            m.thread.join(timeout=30)
            m.log.close()


@pytest.fixture
def run_consumers(kafka):
    @contextmanager
    def _run(topic: str, count: int, **overrides) -> Iterator[ConsumerGroup]:
        events_dir = tempfile.mkdtemp(prefix="lagkit-")
        group = f"g-{uuid.uuid4().hex}"
        base = Settings(bootstrap=kafka.bootstrap, topic=topic, group=group, **overrides)
        g = ConsumerGroup(topic, group, events_dir, partition_count(kafka.bootstrap, topic), base)
        try:
            for _ in range(count):
                g._start()
            # quiet_s: the cooperative protocol assigns in two rounds; wait for the second.
            g.wait_owned(timeout_s=30, quiet_s=1.0)
            yield g
        finally:
            g.shutdown()

    return _run


def wait_for_done(events_dir: str, at_least: int, timeout_s: float) -> None:
    deadline = time.monotonic() + timeout_s
    got = 0
    while time.monotonic() < deadline:
        got = len({(r["p"], r["o"]) for r in read_logs(events_dir) if r["ev"] == "done"})
        if got >= at_least:
            return
        time.sleep(0.2)
    raise AssertionError(f"{got} done records, wanted {at_least}, in {timeout_s}s")


def wait_for_committed_end(kafka: KafkaHandle, group: str, topic: str, timeout_s: float) -> None:
    ends = kafka.end_offsets(topic)
    deadline = time.monotonic() + timeout_s
    got: dict[int, int] = {}
    while time.monotonic() < deadline:
        got = kafka.committed(group, topic)
        if all(got.get(p, -1) >= e for p, e in ends.items()):
            return
        time.sleep(0.2)
    raise AssertionError(f"committed {got}, end {ends}, after {timeout_s}s")


@pytest.fixture
def spawn_consumer(kafka):
    procs: list[subprocess.Popen] = []

    def _spawn(topic: str, group: str, events_dir: str, **env) -> subprocess.Popen:
        name = env.get("CONSUMER_NAME", f"c-{len(procs)}")
        full = {
            **os.environ,
            "BOOTSTRAP": kafka.bootstrap,
            "TOPIC": topic,
            "GROUP": group,
            "CONSUMER_NAME": name,
            "EVENTS_PATH": f"{events_dir}/{name}.jsonl",
            **{k: str(v) for k, v in env.items()},
        }
        with open(f"{events_dir}/{name}.stderr", "ab") as err:
            p = subprocess.Popen(
                [sys.executable, "-m", "lagkit.consumer"],
                env=full,
                stdout=subprocess.DEVNULL,
                stderr=err,
            )
        procs.append(p)
        return p

    yield _spawn
    for p in procs:
        if p.poll() is None:
            p.kill()
            p.wait()
