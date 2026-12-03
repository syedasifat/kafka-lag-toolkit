import signal
import threading
import time

from confluent_kafka import Consumer, KafkaError, KafkaException, Message, TopicPartition

from lagkit.eventlog import EventLog
from lagkit.lanes import KeyLanes
from lagkit.messages import decode
from lagkit.offsets import OffsetTracker
from lagkit.settings import Settings, consumer_config


class LagConsumer:
    def __init__(self, settings: Settings, log: EventLog) -> None:
        self.s = settings
        self.log = log
        self._owned: set[int] = set()
        self._owned_lock = threading.Lock()
        self._last_poll: float | None = None
        self.max_poll_gap_ms = 0.0
        self.tracker = OffsetTracker()
        self._store_lock = threading.Lock()
        self.lanes: KeyLanes | None = None
        if settings.fix_concurrency or settings.fix_poll_loop:
            self.lanes = KeyLanes(settings.lanes if settings.fix_concurrency else 1, self._handle)
        self.c = Consumer(consumer_config(settings))

    # --- ownership -------------------------------------------------------------
    def assignment(self) -> set[int]:
        with self._owned_lock:
            return set(self._owned)

    def _on_assign(self, consumer: Consumer, parts: list) -> None:
        ps = sorted(p.partition for p in parts)
        self.log.write({"ev": "assign", "parts": ps})
        with self._owned_lock:
            self._owned.update(ps)

    def _on_revoke(self, consumer: Consumer, parts: list) -> None:
        ps = sorted(p.partition for p in parts)
        self.log.write({"ev": "revoke", "parts": ps})
        if self.s.fix_commit_after:
            if self.lanes is not None:
                self.lanes.drain(ps, self.s.drain_timeout_s)
            self._commit_sync(ps)
        self._forget(ps)

    def _forget(self, ps: list[int]) -> None:
        with self._store_lock:
            self.tracker.drop(ps)
        if self.lanes is not None:
            self.lanes.discard(ps)
        with self._owned_lock:
            self._owned.difference_update(ps)

    def _on_lost(self, consumer: Consumer, parts: list) -> None:
        ps = sorted(p.partition for p in parts)
        self.log.write({"ev": "lost", "parts": ps})
        self._forget(ps)  # the group gave the partitions away: never commit for them

    # --- offsets ---------------------------------------------------------------
    def _store(self, partition: int) -> None:
        """Store the watermark. The caller holds _store_lock."""
        wm = self.tracker.watermark(partition)
        if wm is None:
            return
        try:
            self.c.store_offsets(offsets=[TopicPartition(self.s.topic, partition, wm)])
        except KafkaException:
            pass  # the partition is not assigned any more

    def _on_done(self, partition: int, offset: int) -> None:
        if not self.s.fix_commit_after:
            return
        with self._store_lock:
            self.tracker.done(partition, offset)
            self._store(partition)

    def _commit_sync(self, ps: list[int]) -> None:
        with self._store_lock:
            for p in ps:
                self._store(p)
        try:
            self.c.commit(asynchronous=False)
        except KafkaException:
            pass  # nothing new to commit

    # --- work ------------------------------------------------------------------
    def _handle(self, msg: Message) -> None:
        e = decode(msg.value())
        time.sleep((e.slow_ms if e.slow_ms > 0 else self.s.handler_ms) / 1000)
        self.log.write(
            {
                "ev": "done",
                "p": msg.partition(),
                "o": msg.offset(),
                "tenant": e.tenant,
                "entity": e.entity,
                "tseq": e.tseq,
                "eseq": e.eseq,
            }
        )

    def _poll(self) -> list[Message]:
        now = time.monotonic()
        if self._last_poll is not None:
            self.max_poll_gap_ms = max(self.max_poll_gap_ms, (now - self._last_poll) * 1000)
        msgs = self.c.consume(num_messages=self.s.batch_size, timeout=self.s.poll_timeout_s)
        self._last_poll = time.monotonic()
        good = []
        for m in msgs:
            err = m.error()
            if err is None:
                good.append(m)
            elif err.code() == KafkaError._MAX_POLL_EXCEEDED:
                self.log.write({"ev": "poll_exceeded"})
        return good

    def run(self, stop: threading.Event) -> None:
        self.c.subscribe(
            [self.s.topic],
            on_assign=self._on_assign,
            on_revoke=self._on_revoke,
            on_lost=self._on_lost,
        )
        try:
            while not stop.is_set():
                msgs = self._poll()
                if self.s.fix_commit_after:
                    for m in msgs:
                        self.tracker.add(m.partition(), m.offset())
                if self.lanes is None:
                    for m in msgs:
                        self._handle(m)
                        self._on_done(m.partition(), m.offset())
                else:
                    for m in msgs:
                        self.lanes.submit(m.partition(), m, self._on_done)
                    self.lanes.join(timeout_s=3600)
        finally:
            self.close()

    def close(self) -> None:
        owned = sorted(self.assignment())
        if self.lanes is not None:
            self.lanes.drain(owned, self.s.drain_timeout_s)  # a clean stop finishes the work
        if self.s.fix_commit_after:
            self._commit_sync(owned)
        self.c.close()
        if self.lanes is not None:
            self.lanes.close()
        self.log.write({"ev": "stats", "max_poll_gap_ms": round(self.max_poll_gap_ms, 1)})


def main() -> None:
    s = Settings.from_env()
    log = EventLog(s.events_path, s.consumer_name)
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    LagConsumer(s, log).run(stop)
    log.close()


if __name__ == "__main__":
    main()
