import time

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from lagkit.settings import client_config


def _admin(bootstrap: str) -> AdminClient:
    return AdminClient({**client_config(bootstrap)})


def ensure_topic(bootstrap: str, name: str, partitions: int) -> None:
    admin = _admin(bootstrap)
    futures = admin.create_topics([NewTopic(name, num_partitions=partitions, replication_factor=1)])
    try:
        futures[name].result(timeout=15)
    except KafkaException as e:
        if e.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        md = admin.list_topics(name, timeout=5).topics.get(name)
        if (
            md
            and md.error is None
            and md.partitions
            and all(p.leader >= 0 for p in md.partitions.values())
        ):
            return
        time.sleep(0.1)
    raise TimeoutError(f"topic {name} has no leader for every partition")


def partition_count(bootstrap: str, name: str) -> int:
    md = _admin(bootstrap).list_topics(name, timeout=10).topics[name]
    return len(md.partitions)


def wait_for_broker(bootstrap: str, timeout_s: float) -> None:
    admin = _admin(bootstrap)
    deadline = time.monotonic() + timeout_s
    while True:
        try:
            admin.list_topics(timeout=2)
            return
        except KafkaException:
            if time.monotonic() >= deadline:
                raise SystemExit(
                    f"Kafka is not reachable at {bootstrap}. Run make up first."
                ) from None
            time.sleep(0.5)
