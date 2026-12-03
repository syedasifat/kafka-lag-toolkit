import signal
import threading
import time

from confluent_kafka import Consumer, KafkaError, KafkaException, Message, TopicPartition

from lagkit.eventlog import EventLog
from lagkit.lanes import KeyLanes
from lagkit.messages import decode
from lagkit.offsets import OffsetTracker
from lagkit.pause import PauseControl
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
        self.pause = PauseControl(settings.pause_at, settings.resume_at)
        self.lanes: KeyLanes | None = None
        self._error: BaseException | None = None
        self._drained = False
        if settings.fix_concurrency or settings.fix_poll_loop:
            # FIX_POLL_LOOP alone gives one lane (one thread) for each partition.
            self.lanes = KeyLanes(
                settings.lanes if settings.fix_concurrency else 1, self._handle, self._on_error
            )
        self.c = Consumer(consumer_config(settings))

    # --- ownership -------------------------------------------------------------
    def assignment(self) -> set[int]:
        with self._owned_lock:
            return set(self._owned)

    def _on_assign(self, consumer: Consumer, parts: list) -> None:
        ps = sorted(p.partition for p in parts)
        self.log.write({"ev": "assign", "parts": ps})
        self.pause.forget(ps)  # a new partition never starts paused
        with self._owned_lock:
            self._owned.update(ps)

    def _on_revoke(self, consumer: Consumer, parts: list) -> None:
        ps = sorted(p.partition for p in parts)
        self.log.write({"ev": "revoke", "parts": ps})
        if self.s.fix_commit_after:
            if self.lanes is not None and not self._drained:
                self.lanes.drain(ps, self.s.drain_timeout_s)
            self._commit_sync(ps)
        self._forget(ps)

    def _forget(self, ps: list[int]) -> None:
        self.tracker.drop(ps)
        if self.lanes is not None:
            self.lanes.discard(ps)
        self.pause.forget(ps)
        with self._owned_lock:
            self._owned.difference_update(ps)

    def _on_lost(self, consumer: Consumer, parts: list) -> None:
        ps = sorted(p.partition for p in parts)
        self.log.write({"ev": "lost", "parts": ps})
        self._forget(ps)  # the group gave the partitions away: never commit for them

    # --- offsets ---------------------------------------------------------------
    def _store(self, partition: int) -> None:
        """Store the watermark. Only the poll thread calls this: store_offsets from a lane
        thread can wait behind consume() for a long time in librdkafka."""
        wm = self.tracker.peek(partition)
        if wm is None:
            return
        try:
            self.c.store_offsets(offsets=[TopicPartition(self.s.topic, partition, wm)])
        except KafkaException:
            return  # not stored: the next call tries the same watermark again
        self.tracker.confirm(partition, wm)

    def _on_done(self, partition: int, offset: int) -> None:
        if not self.s.fix_commit_after:
            return
        self.tracker.done(partition, offset)  # a dropped partition ignores this

    def _commit_sync(self, ps: list[int]) -> None:
        for p in ps:
            self._store(p)
        try:
            self.c.commit(asynchronous=False)
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError._NO_OFFSET:  # nothing new to commit is fine
                self.log.write({"ev": "commit_error", "parts": ps, "error": str(exc)})

    # --- work ------------------------------------------------------------------
    def _on_error(self, partition: int, msg: Message, exc: BaseException) -> None:
        """A handler error stops the consumer in both modes, so the failure is loud."""
        self.log.write(
            {"ev": "handler_error", "p": partition, "o": msg.offset(), "error": repr(exc)}
        )
        if self._error is None:
            self._error = exc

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

    def _handle_inline(self, msgs: list[Message]) -> None:
        """Unsafe: the poll thread waits for the whole batch before it polls again."""
        if self.lanes is None:
            for m in msgs:
                try:
                    self._handle(m)
                except Exception as exc:
                    self._on_error(m.partition(), m, exc)
                    raise
                self._on_done(m.partition(), m.offset())
                if self.s.fix_commit_after:
                    self._store(m.partition())  # this is the poll thread
        else:
            for m in msgs:
                self.lanes.submit(m.partition(), m, self._on_done)
            self.lanes.join(timeout_s=3600)

    def _dispatch(self, msgs: list[Message]) -> None:
        """Fix 2: hand the messages to the lanes and return to poll at once.
        Pause a partition with too many waiting messages, so memory stays bounded."""
        assert self.lanes is not None
        for m in msgs:
            self.lanes.submit(m.partition(), m, self._on_done)
        pause, resume = [], []
        for p in sorted(self.assignment()):
            action = self.pause.update(p, self.lanes.pending(p))
            if action == "pause":
                pause.append(TopicPartition(self.s.topic, p))
            elif action == "resume":
                resume.append(TopicPartition(self.s.topic, p))
        try:
            if pause:
                self.c.pause(pause)
            if resume:
                self.c.resume(resume)
        except KafkaException:
            pass  # a rebalance took the partition away

    def run(self, stop: threading.Event) -> None:
        self.c.subscribe(
            [self.s.topic],
            on_assign=self._on_assign,
            on_revoke=self._on_revoke,
            on_lost=self._on_lost,
        )
        try:
            while not stop.is_set():
                if self._error is not None:
                    raise RuntimeError("a handler failed; the consumer stops") from self._error
                msgs = self._poll()
                if self.s.fix_commit_after:
                    for m in msgs:
                        self.tracker.add(m.partition(), m.offset())
                if self.s.fix_poll_loop:
                    self._dispatch(msgs)
                else:
                    self._handle_inline(msgs)
                if self.s.fix_commit_after:
                    for p in sorted(self.assignment()):
                        self._store(p)
        finally:
            self.close()

    def close(self) -> None:
        owned = sorted(self.assignment())
        if self.lanes is not None:
            self.lanes.drain(owned, self.s.drain_timeout_s)  # a clean stop finishes the work
            self._drained = True  # the revoke in c.close() does not drain a second time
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
    try:
        LagConsumer(s, log).run(stop)  # run() stops the lane threads before it returns
    finally:
        log.close()


if __name__ == "__main__":
    main()
