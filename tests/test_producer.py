from lagkit.eventlog import EventLog, read_logs
from lagkit.messages import Event
from lagkit.producer import key_for, make_events


def test_hot_key_switch_changes_only_the_key():
    e = Event(seq=1, tenant="t-0", entity="e-7", tseq=1, eseq=1, slow_ms=0)
    assert key_for(e, fix_hot_key=False) == b"t-0"
    assert key_for(e, fix_hot_key=True) == b"t-0/e-7"


def test_make_events_hot_share_and_sequences():
    evs = list(
        make_events(
            10_000,
            tenants=20,
            entities_per_tenant=100,
            hot_share=0.5,
            slow_every=0,
            slow_burst=0,
            slow_ms=0,
            seed=1,
        )
    )
    assert 4_700 <= sum(e.tenant == "t-0" for e in evs) <= 5_300
    assert all(e.slow_ms == 0 for e in evs)
    last: dict[str, int] = {}
    for e in evs:
        assert e.eseq == last.get(e.entity, 0) + 1
        last[e.entity] = e.eseq


def test_make_events_slow_bursts():
    evs = list(
        make_events(
            3_000,
            tenants=4,
            entities_per_tenant=10,
            hot_share=0,
            slow_every=1_500,
            slow_burst=8,
            slow_ms=1_000,
            seed=1,
        )
    )
    assert [e.seq for e in evs if e.slow_ms == 1_000] == [*range(0, 8), *range(1_500, 1_508)]


def test_event_log_survives_partial_reads(tmp_path):
    log = EventLog(str(tmp_path / "c-0.jsonl"))
    for o in range(3):
        log.write({"ev": "done", "p": 0, "o": o})
    log.close()
    assert [r["o"] for r in read_logs(str(tmp_path))] == [0, 1, 2]
