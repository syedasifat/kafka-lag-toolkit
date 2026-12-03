import pytest


@pytest.mark.parametrize("fix, revoked_count", [(False, 6), (True, 2)])
def test_join_revokes_all_or_only_moved(kafka, run_consumers, fix, revoked_count):
    topic = kafka.topic(partitions=6)
    with run_consumers(
        topic,
        count=2,
        fix_cooperative=fix,
        fix_poll_loop=True,
        fix_concurrency=True,
        fix_commit_after=True,
    ) as g:
        since = g.mark()
        g.add_consumer()
        until = g.mark()  # close() revokes too; count only the join
        owners = g.assignments()
    revoked = {
        (r["c"], p)
        for r in g.records()
        if r["ev"] == "revoke" and since <= r["t"] < until
        for p in r["parts"]
    }
    assert len(revoked) == revoked_count
    assert sorted(p for parts in owners.values() for p in parts) == list(range(6))
    assert all(len(parts) == 2 for parts in owners.values())
