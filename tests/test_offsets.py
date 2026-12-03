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
