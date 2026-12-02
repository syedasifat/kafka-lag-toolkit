import uuid

import pytest

from lagkit.admin import ensure_topic, partition_count
from lagkit.settings import Settings, consumer_config


def test_from_env_reads_switches(monkeypatch):
    monkeypatch.setenv("FIX_COMMIT_AFTER", "1")
    monkeypatch.setenv("FIX_HOT_KEY", "0")
    s = Settings.from_env()
    assert s.fix_commit_after is True and s.fix_hot_key is False and s.fix_concurrency is False


def test_poll_interval_must_cover_session_timeout():
    with pytest.raises(ValueError, match="max_poll_interval_ms"):
        Settings(session_timeout_ms=3000, max_poll_interval_ms=2000)


def test_consumer_config_maps_switches():
    off = consumer_config(Settings(group="g"))
    on = consumer_config(Settings(group="g", fix_cooperative=True, fix_commit_after=True))
    assert off["partition.assignment.strategy"] == "range"
    assert on["partition.assignment.strategy"] == "cooperative-sticky"
    assert off["enable.auto.offset.store"] is True and on["enable.auto.offset.store"] is False
    assert off["enable.auto.commit"] is True and on["enable.auto.commit"] is True


def test_ensure_topic_is_idempotent(kafka):
    name = f"t-{uuid.uuid4().hex}"
    ensure_topic(kafka.bootstrap, name, partitions=6)
    ensure_topic(kafka.bootstrap, name, partitions=6)
    assert partition_count(kafka.bootstrap, name) == 6
