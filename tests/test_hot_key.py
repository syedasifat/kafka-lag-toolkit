import pytest

from lagkit.audit import audit


@pytest.mark.parametrize("fix", [False, True])
def test_hot_key_spread_and_the_order_trade_off(kafka, run_consumers, fix):
    topic = kafka.topic(partitions=4)
    kafka.produce(topic, n=400, hot_share=1.0, fix_hot_key=fix)
    with run_consumers(
        topic, count=1, handler_ms=10, fix_concurrency=True, fix_commit_after=True
    ) as g:
        g.wait_processed(400, timeout_s=60)
    done = [r for r in g.records() if r["ev"] == "done"]
    a = audit(g.records(), kafka.committed(g.group_id, topic))
    assert a.entity_order_violations == 0
    if fix:
        assert len({r["p"] for r in done}) == 4 and a.tenant_order_violations > 0
    else:
        assert len({r["p"] for r in done}) == 1 and a.tenant_order_violations == 0
