import signal
import time
import uuid

import pytest

from lagkit.audit import audit
from lagkit.eventlog import read_logs
from tests.conftest import wait_for_committed_end, wait_for_done

INLINE = {"HANDLER_MS": "2", "BATCH_SIZE": "1000"}  # 2 s a batch: under max.poll.interval.ms
LANES = {"HANDLER_MS": "25", "FIX_CONCURRENCY": "1", "FIX_POLL_LOOP": "1"}


@pytest.mark.parametrize("mode", ["inline", "lanes"])
@pytest.mark.parametrize("fix", [False, True])
def test_sigkill_loses_messages_only_without_the_fix(kafka, spawn_consumer, tmp_path, fix, mode):
    # One partition and a long batch (inline: up to 2 s; lanes: up to 500 waiting
    # messages), so the kill lands inside work that auto-commit already committed.
    topic = kafka.topic(partitions=1)
    kafka.produce(topic, n=3_000, partition=0)
    group = f"g-{uuid.uuid4().hex}"
    env = {"FIX_COMMIT_AFTER": str(int(fix)), **(INLINE if mode == "inline" else LANES)}
    first = spawn_consumer(topic, group, str(tmp_path), CONSUMER_NAME="c-1", **env)
    wait_for_done(str(tmp_path), at_least=200, timeout_s=30)
    _kill_when_committed_state_is_known(kafka, first, group, topic, str(tmp_path), ahead=not fix)
    second = spawn_consumer(topic, group, str(tmp_path), CONSUMER_NAME="c-2", **env)
    wait_for_committed_end(kafka, group, topic, timeout_s=90)
    second.terminate()
    second.wait()
    a = audit(read_logs(str(tmp_path)), kafka.committed(group, topic))
    if fix:
        assert a.lost == 0
    else:
        assert a.lost > 0


def _kill_when_committed_state_is_known(kafka, proc, group, topic, events_dir, ahead):
    """Freeze the consumer (SIGSTOP), read the committed offset and the handled offsets,
    and SIGKILL it only in the wanted state. Without the fix, the wanted state is a
    committed offset above the next unhandled offset: a crash there loses messages. With
    the fix, the committed offset must never be above it; the kill comes after the first
    commit."""
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        proc.send_signal(signal.SIGSTOP)
        done = {r["o"] for r in read_logs(events_dir) if r["ev"] == "done" and r["p"] == 0}
        committed = kafka.committed(group, topic).get(0)
        handled = 0
        while handled in done:
            handled += 1  # the first offset that is not handled
        if committed is not None:
            if not ahead:
                assert committed <= handled, (committed, handled)
                break
            if committed > handled:
                break
        proc.send_signal(signal.SIGCONT)
        time.sleep(0.05)
    else:
        raise AssertionError("the committed offset never reached the wanted state in 60 s")
    proc.kill()
    proc.wait()


def test_revoke_commits_the_handled_watermark(kafka, run_consumers):
    topic = kafka.topic(partitions=6)
    # Capacity is at most 6 partitions x 8 lanes / 30 ms = 1,600 msg/s, so 18,000
    # messages need at least 11 s: the join comes while every partition has backlog.
    # Keys by tenant/entity use all 8 lanes; pause_at 100 keeps the revoke drain short.
    kafka.produce(topic, n=18_000, fix_hot_key=True)
    with run_consumers(
        topic,
        count=2,
        handler_ms=30,
        pause_at=100,
        resume_at=50,
        fix_cooperative=True,
        fix_poll_loop=True,
        fix_concurrency=True,
        fix_commit_after=True,
    ) as g:
        _wait_each_partition_handled(g, 6)  # a state: every partition has handled work
        since = g.mark()
        g.add_consumer()  # moves partitions while the consumers are busy
        backlog = 18_000 - len({(r["p"], r["o"]) for r in g.records() if r["ev"] == "done"})
        assert backlog > 0, "the work ended before the join; the test proves nothing"
        g.wait_processed(18_000, timeout_s=120)
        recs = g.records()
        committed = kafka.committed(g.group_id, topic)
    revokes = [r for r in recs if r["ev"] == "revoke" and r["t"] >= since]
    assert revokes, "the join revoked nothing"
    checked = 0
    for rv in revokes:
        for p in rv["parts"]:
            assigned = [
                r["t"]
                for r in recs
                if r["ev"] == "assign"
                and p in r["parts"]
                and r["c"] != rv["c"]
                and r["t"] > rv["t"]
            ]
            if not assigned:
                continue
            at = min(assigned)
            done = [r for r in recs if r["ev"] == "done" and r["p"] == p]
            old = {r["o"] for r in done if r["c"] == rv["c"] and r["t"] < at}
            nxt = [r["o"] for r in done if r["c"] != rv["c"] and r["t"] > at]
            if not old or not nxt:
                continue
            watermark = min(old)
            while watermark in old:
                watermark += 1
            # The new owner starts at the committed offset: the watermark at the revoke.
            assert min(nxt) == watermark == max(old) + 1, (p, watermark, max(old), min(nxt))
            checked += 1
    assert checked >= 1
    assert audit(recs, committed).lost == 0


def _wait_each_partition_handled(g, partitions: int) -> None:
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if len({r["p"] for r in g.records() if r["ev"] == "done"}) == partitions:
            return
        time.sleep(0.1)
    raise AssertionError("not every partition handled a message in 30 s")
