import json
import time

from lagkit.cli import main
from lagkit.lag import LagReader, PartitionLag, compute_lag, render_prometheus


def test_lag_is_zero_when_caught_up():
    p = compute_lag(partition=0, committed=50, low=0, end=50, oldest_ts_ms=None, now_s=100.0)
    assert p.lag == 0 and p.lag_s == 0.0


def test_lag_without_commit_counts_from_low():
    p = compute_lag(partition=1, committed=None, low=10, end=40, oldest_ts_ms=90_000, now_s=100.0)
    assert p.lag == 30 and p.lag_s == 10.0


def test_render_prometheus():
    text = render_prometheus("g", "t", [PartitionLag(0, 5, 9, 4, 1.5)])
    assert 'kafka_consumer_group_lag_messages{group="g",topic="t",partition="0"} 4' in text
    assert 'kafka_consumer_group_lag_seconds{group="g",topic="t",partition="0"} 1.5' in text
    assert "# TYPE kafka_consumer_group_lag_messages gauge" in text and text.endswith("\n")


def test_reader_against_the_broker(kafka):
    topic = kafka.topic(partitions=2)
    kafka.produce(topic, n=10, partition=0)
    kafka.commit("g-lag", topic, {0: 4})
    reader = LagReader(kafka.bootstrap, "g-lag", topic)
    lags = {p.partition: p for p in reader.read(now_s=time.time())}
    reader.close()
    assert lags[0].committed == 4 and lags[0].lag == 6 and lags[0].lag_s >= 0.0
    assert lags[1].lag == 0 and lags[1].lag_s == 0.0


def test_cli_show_json(kafka, capsys):
    topic = kafka.topic(partitions=1)
    kafka.produce(topic, n=3)
    assert (
        main(
            ["show", "--bootstrap", kafka.bootstrap, "--group", "g-cli", "--topic", topic, "--json"]
        )
        == 0
    )
    rows = json.loads(capsys.readouterr().out)
    assert (
        rows == [{"partition": 0, "committed": None, "end": 3, "lag": 3, "lag_s": rows[0]["lag_s"]}]
        and rows[0]["lag_s"] >= 0.0
    )
