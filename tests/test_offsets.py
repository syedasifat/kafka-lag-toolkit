from lagkit.audit import audit
from lagkit.offsets import OffsetTracker


def test_watermark_waits_for_the_lowest_open_offset():
    t = OffsetTracker()
    for o in (10, 11, 12):
        t.add(0, o)
    t.done(0, 12)
    t.done(0, 11)
    assert t.watermark(0) is None
    t.done(0, 10)
    assert t.watermark(0) == 13


def test_watermark_stops_at_a_gap():
    t = OffsetTracker()
    for o in (10, 11, 12):
        t.add(0, o)
    t.done(0, 10)
    t.done(0, 12)
    assert t.watermark(0) == 11 and t.open_count(0) == 1


def test_watermark_reports_each_new_value_once():
    t = OffsetTracker()
    t.add(0, 5)
    t.done(0, 5)
    assert t.watermark(0) == 6
    assert t.watermark(0) is None


def test_late_completion_after_revoke_is_not_stored():
    t = OffsetTracker()
    t.add(3, 100)
    t.drop([3])
    t.done(3, 100)
    assert t.watermark(3) is None and t.open_count(3) == 0


def test_audit_counts_lost_only_below_committed():
    done = [
        {
            "ev": "done",
            "p": 0,
            "o": o,
            "t": float(i),
            "tenant": "a",
            "entity": "a/1",
            "tseq": o + 1,
            "eseq": o + 1,
        }
        for i, o in enumerate([0, 1, 3, 3])
    ]
    a = audit(done, committed={0: 4})
    assert a.lost == 1 and a.duplicates == 1 and a.unique == 3
    assert audit(done, committed={0: 2}).lost == 0


def test_audit_order_violation_uses_first_processing():
    rows = [(0, 2), (1, 1), (2, 2)]
    done = [
        {
            "ev": "done",
            "p": 0,
            "o": o,
            "t": float(o),
            "tenant": "a",
            "entity": "a/1",
            "tseq": s,
            "eseq": s,
        }
        for o, s in rows
    ]
    assert audit(done, committed={0: 3}).tenant_order_violations == 1


def test_peek_does_not_advance_until_confirm():
    t = OffsetTracker()
    t.add(0, 5)
    t.done(0, 5)
    assert t.peek(0) == 6
    assert t.peek(0) == 6  # a failed store_offsets tries the same watermark again
    t.confirm(0, 6)
    assert t.peek(0) is None


def test_failed_store_keeps_the_watermark(tmp_path):
    lc = _offline_consumer(tmp_path)
    lc.tracker.add(0, 7)
    lc.tracker.done(0, 7)
    lc.c = _FakeConsumer(fail_store=True)
    lc._store(0)
    assert lc.c.stores == []
    lc.c = _FakeConsumer()
    lc._store(0)
    assert lc.c.stores == [(0, 8)]


def test_on_lost_never_commits_or_stores(tmp_path):
    from confluent_kafka import TopicPartition

    lc = _offline_consumer(tmp_path)
    fake = lc.c = _FakeConsumer()
    lc._on_assign(fake, [TopicPartition("t", 0)])
    lc.tracker.add(0, 3)
    lc.tracker.done(0, 3)
    lc._on_lost(fake, [TopicPartition("t", 0)])
    assert fake.commits == 0 and fake.stores == []
    assert lc.tracker.peek(0) is None and lc.assignment() == set()
    lc.lanes.close()


class _FakeConsumer:
    def __init__(self, fail_store: bool = False) -> None:
        self.fail_store = fail_store
        self.stores: list[tuple[int, int]] = []
        self.commits = 0

    def store_offsets(self, offsets):
        from confluent_kafka import KafkaError, KafkaException

        if self.fail_store:
            raise KafkaException(KafkaError(KafkaError._STATE))
        self.stores += [(tp.partition, tp.offset) for tp in offsets]

    def commit(self, *a, **kw):
        self.commits += 1


def _offline_consumer(tmp_path):
    from lagkit.consumer import LagConsumer
    from lagkit.eventlog import EventLog
    from lagkit.settings import Settings

    s = Settings(
        bootstrap="127.0.0.1:1",
        topic="t",
        fix_commit_after=True,
        fix_concurrency=True,
        fix_poll_loop=True,
        events_path=str(tmp_path / "c.jsonl"),
    )
    lc = LagConsumer(s, EventLog(s.events_path))
    lc.c.close()  # the tests use a fake in its place
    return lc
