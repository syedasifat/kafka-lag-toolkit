import pytest

from lagkit.audit import audit
from lagkit.pause import PauseControl


def test_pause_control_has_hysteresis():
    pc = PauseControl(pause_at=500, resume_at=250)
    assert pc.update(0, 499) is None
    assert pc.update(0, 500) == "pause"
    assert pc.update(0, 600) is None
    assert pc.update(0, 300) is None
    assert pc.update(0, 250) == "resume"
    assert pc.update(0, 100) is None


def test_pause_control_forgets_revoked_partitions():
    pc = PauseControl(pause_at=10, resume_at=5)
    assert pc.update(1, 10) == "pause"
    pc.forget([1])
    assert pc.update(1, 3) is None
    assert pc.update(1, 10) == "pause"


@pytest.mark.parametrize("fix", [False, True])
def test_slow_burst_and_the_poll_loop(kafka, run_consumers, fix):
    topic = kafka.topic(partitions=2)
    # All slow messages on one partition, in order: a batch of 100 holds at least 3 of the
    # 6, so it takes at least 3.6 s, over the 3 s max.poll.interval.ms.
    kafka.produce(topic, n=300, partition=0, slow_every=150, slow_burst=6, slow_ms=1_200)
    with run_consumers(topic, count=1, handler_ms=1, fix_poll_loop=fix, fix_commit_after=True) as g:
        g.wait_processed(300, timeout_s=90)
    recs = g.records()
    exceeded = [r for r in recs if r["ev"] == "poll_exceeded"]
    if fix:
        gaps = [r["max_poll_gap_ms"] for r in recs if r["ev"] == "stats"]
        assert exceeded == [] and gaps and max(gaps) < 500
    else:
        assert len(exceeded) >= 1
        assert audit(recs, kafka.committed(g.group_id, topic)).duplicates > 0
