import time
import uuid

import pytest

from lagkit.audit import audit
from lagkit.eventlog import read_logs
from tests.conftest import wait_for_committed_end, wait_for_done


@pytest.mark.parametrize("fix", [False, True])
def test_sigkill_loses_messages_only_without_the_fix(kafka, spawn_consumer, tmp_path, fix):
    topic = kafka.topic(partitions=2)
    kafka.produce(topic, n=2_000)
    group = f"g-{uuid.uuid4().hex}"
    env = {"FIX_COMMIT_AFTER": str(int(fix)), "HANDLER_MS": "5", "BATCH_SIZE": "500"}
    first = spawn_consumer(topic, group, str(tmp_path), CONSUMER_NAME="c-1", **env)
    wait_for_done(str(tmp_path), at_least=300, timeout_s=30)
    time.sleep(0.5)  # inside the batch, after at least one auto-commit
    first.kill()
    first.wait()
    second = spawn_consumer(topic, group, str(tmp_path), CONSUMER_NAME="c-2", **env)
    wait_for_committed_end(kafka, group, topic, timeout_s=60)
    second.terminate()
    second.wait()
    a = audit(read_logs(str(tmp_path)), kafka.committed(group, topic))
    if fix:
        assert a.lost == 0
    else:
        assert a.lost > 0
