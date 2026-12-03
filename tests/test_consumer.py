def test_unsafe_consumer_handles_every_message(kafka, run_consumers):
    topic = kafka.topic(partitions=4)
    kafka.produce(topic, n=200)
    with run_consumers(topic, count=1, handler_ms=1) as g:
        g.wait_processed(200, timeout_s=30)
    done = [r for r in g.records() if r["ev"] == "done"]
    assert len({(r["p"], r["o"]) for r in done}) == 200
    assert any(r["ev"] == "assign" and len(r["parts"]) == 4 for r in g.records())
