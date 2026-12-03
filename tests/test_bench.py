import pytest

from bench.report import RunResult, cell, replace_readme_table
from bench.stats import count_rebalances, owners, peak_and_final, unowned_partition_seconds


def test_unowned_seconds_count_revoke_to_next_assign():
    recs = [
        {"t": 0.0, "c": "a", "ev": "assign", "parts": [0, 1]},
        {"t": 10.0, "c": "a", "ev": "revoke", "parts": [0, 1]},
        {"t": 10.5, "c": "a", "ev": "assign", "parts": [0]},
        {"t": 11.0, "c": "b", "ev": "assign", "parts": [1]},
    ]
    assert unowned_partition_seconds(recs, start_s=0.0, end_s=20.0) == pytest.approx(1.5)


def test_unowned_interval_left_open_ends_at_window_end():
    recs = [{"t": 18.0, "c": "a", "ev": "lost", "parts": [2]}]
    assert unowned_partition_seconds(recs, start_s=0.0, end_s=20.0) == pytest.approx(2.0)


def test_rebalances_group_close_callbacks():
    recs = [
        {"t": t, "c": c, "ev": "revoke", "parts": [0]}
        for t, c in [(-1.0, "a"), (5.0, "a"), (5.2, "b"), (5.9, "c"), (12.0, "a")]
    ]
    assert count_rebalances(recs, start_s=0.0, gap_s=1.0) == 2


def test_peak_and_final():
    samples = [(0.0, 0, 0.0), (1.0, 900, 4.0), (2.0, 300, 1.0)]
    assert peak_and_final(samples) == (900, 4.0, 300, 1.0)


def test_owners_replays_eager_and_incremental_callbacks():
    recs = [
        {"t": 0.0, "c": "a", "ev": "assign", "parts": [0, 1, 2]},
        {"t": 1.0, "c": "a", "ev": "revoke", "parts": [2]},
        {"t": 1.1, "c": "b", "ev": "assign", "parts": [2]},
        {"t": 2.0, "c": "b", "ev": "lost", "parts": [2]},
    ]
    assert owners(recs) == {"a": {0, 1}, "b": set()}


def _result(**kw) -> RunResult:
    base = dict(
        produced=100,
        throughput_rps=10.0,
        peak_lag=5_000,
        peak_lag_s=12.0,
        final_lag=4_000,
        final_lag_s=11.0,
        rebalances=0,
        unowned_partition_s=0.0,
        lost=0,
        duplicates=0,
        tenant_order_violations=0,
        entity_order_violations=0,
        send_lag_p99_ms=80.0,
        seconds=30.0,
    )
    base.update(kw)
    return RunResult(**base)


def test_cell_marks_producer_overload():
    assert cell(_result(), "peak_lag") == "5,000 (producer overloaded)"
    assert cell(_result(send_lag_p99_ms=3.0), "peak_lag") == "5,000"


def test_replace_readme_table_needs_markers():
    with pytest.raises(ValueError, match="markers"):
        replace_readme_table("# no table", [])


def test_replace_readme_table_rewrites_only_the_block():
    text = "intro\n<!-- results:start -->\nold\n<!-- results:end -->\noutro\n"
    out = replace_readme_table(text, [])
    assert out.startswith("intro\n") and out.endswith("outro\n") and "old" not in out
