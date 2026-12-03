import time
import uuid
from dataclasses import dataclass

from confluent_kafka import Consumer, TopicPartition

from lagkit.settings import client_config


@dataclass(frozen=True)
class PartitionLag:
    partition: int
    committed: int | None
    end: int
    lag: int
    lag_s: float | None  # None: lag > 0, but no message was found to read its age


def compute_lag(
    partition: int,
    committed: int | None,
    low: int,
    end: int,
    oldest_ts_ms: int | None,
    now_s: float,
) -> PartitionLag:
    start = first_unread(committed, low)
    lag = max(0, end - start)
    if lag == 0:
        return PartitionLag(partition, committed, end, 0, 0.0)
    if oldest_ts_ms is None:
        return PartitionLag(partition, committed, end, lag, None)
    lag_s = max(0.0, now_s - oldest_ts_ms / 1000)
    return PartitionLag(partition, committed, end, lag, round(lag_s, 3))


def first_unread(committed: int | None, low: int) -> int:
    """Retention or delete_records can remove the committed offset: the group then
    starts at the low watermark."""
    return low if committed is None else max(committed, low)


class LagReader:
    """Lag from committed offsets: the source of kafka-consumer-groups.sh and most exporters."""

    def __init__(self, bootstrap: str, group: str, topic: str) -> None:
        self.topic = topic
        # Reads committed offsets only. It never subscribes, so it never joins the group.
        self._group = Consumer(
            {**client_config(bootstrap), "group.id": group, "enable.auto.commit": False}
        )
        # Reads one message for its timestamp. A throw-away group id; it never commits.
        self._peek = Consumer(
            {
                **client_config(bootstrap),
                "group.id": f"klag-peek-{uuid.uuid4().hex}",
                "enable.auto.commit": False,
                "enable.auto.offset.store": False,
                "queued.min.messages": 1,
                "auto.offset.reset": "earliest",
            }
        )
        md = self._group.list_topics(topic, timeout=10).topics[topic]
        self.partitions = sorted(md.partitions)

    def _oldest_timestamps(self, starts: dict[int, int], timeout_s: float = 2.0) -> dict[int, int]:
        if not starts:
            return {}
        self._peek.assign([TopicPartition(self.topic, p, o) for p, o in starts.items()])
        found: dict[int, int] = {}
        deadline = time.monotonic() + timeout_s
        while len(found) < len(starts) and time.monotonic() < deadline:
            for m in self._peek.consume(num_messages=100, timeout=0.2):
                # The first message at or after the start: the start offset can be a
                # compacted record or a transaction marker, which a consumer never gets.
                p = m.partition()
                if m.error() is None and p not in found and m.offset() >= starts.get(p, 0):
                    found[p] = m.timestamp()[1]
        self._peek.unassign()
        return found

    def read(self, now_s: float | None = None) -> list[PartitionLag]:
        tps = [TopicPartition(self.topic, p) for p in self.partitions]
        committed = {
            tp.partition: (tp.offset if tp.offset >= 0 else None)
            for tp in self._group.committed(tps, timeout=10)
        }
        marks = {
            p: self._group.get_watermark_offsets(tps[i], timeout=10)
            for i, p in enumerate(self.partitions)
        }
        starts = {}
        for p, (low, high) in marks.items():
            start = first_unread(committed[p], low)
            if high > start:
                starts[p] = start
        oldest = self._oldest_timestamps(starts)
        now = time.time() if now_s is None else now_s
        return [
            compute_lag(p, committed[p], marks[p][0], marks[p][1], oldest.get(p), now)
            for p in self.partitions
        ]

    def close(self) -> None:
        self._group.close()
        self._peek.close()


def _label(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def render_prometheus(group: str, topic: str, lags: list[PartitionLag]) -> str:
    out = []
    for name, help_text, attr in (
        ("kafka_consumer_group_lag_messages", "End offset minus committed offset.", "lag"),
        (
            "kafka_consumer_group_lag_seconds",
            "Age of the oldest message that is not committed.",
            "lag_s",
        ),
    ):
        out.append(f"# HELP {name} {help_text}")
        out.append(f"# TYPE {name} gauge")
        for p in lags:
            labels = f'group="{_label(group)}",topic="{_label(topic)}",partition="{p.partition}"'
            value = getattr(p, attr)
            out.append(f"{name}{{{labels}}} {'NaN' if value is None else value}")
    return "\n".join(out) + "\n"
