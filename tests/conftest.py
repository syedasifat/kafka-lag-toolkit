import os
import uuid
from dataclasses import dataclass

import pytest

from lagkit.admin import ensure_topic, wait_for_broker

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:59092")


@dataclass
class KafkaHandle:
    bootstrap: str

    def topic(self, partitions: int) -> str:
        name = f"t-{uuid.uuid4().hex}"
        ensure_topic(self.bootstrap, name, partitions)
        return name


@pytest.fixture(scope="session")
def kafka() -> KafkaHandle:
    wait_for_broker(BOOTSTRAP, 60)
    return KafkaHandle(BOOTSTRAP)
