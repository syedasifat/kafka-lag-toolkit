import os
from dataclasses import dataclass, fields


def _flag(name: str) -> bool:
    return os.environ.get(name, "0") == "1"


@dataclass(frozen=True)
class Settings:
    bootstrap: str = "localhost:59092"
    topic: str = "orders"
    group: str = "lagkit"
    consumer_name: str = "c-0"
    events_path: str = "events/c-0.jsonl"
    fix_concurrency: bool = False
    fix_poll_loop: bool = False
    fix_cooperative: bool = False
    fix_hot_key: bool = False  # only the producer reads it; the consumer does not
    fix_commit_after: bool = False
    handler_ms: int = 10
    lanes: int = 8
    batch_size: int = 100
    poll_timeout_s: float = 0.1
    session_timeout_ms: int = 3000
    heartbeat_interval_ms: int = 500
    max_poll_interval_ms: int = 3000
    auto_commit_interval_ms: int = 1000
    pause_at: int = 500
    resume_at: int = 250
    drain_timeout_s: float = 2.0

    def __post_init__(self) -> None:
        if self.max_poll_interval_ms < self.session_timeout_ms:
            raise ValueError("max_poll_interval_ms must be at least session_timeout_ms")
        if self.resume_at >= self.pause_at:
            raise ValueError("resume_at must be below pause_at")

    @classmethod
    def from_env(cls) -> "Settings":
        defaults = {f.name: f.default for f in fields(cls)}
        env = os.environ
        return cls(
            bootstrap=env.get("BOOTSTRAP", defaults["bootstrap"]),
            topic=env.get("TOPIC", defaults["topic"]),
            group=env.get("GROUP", defaults["group"]),
            consumer_name=env.get("CONSUMER_NAME", defaults["consumer_name"]),
            events_path=env.get("EVENTS_PATH", defaults["events_path"]),
            fix_concurrency=_flag("FIX_CONCURRENCY"),
            fix_poll_loop=_flag("FIX_POLL_LOOP"),
            fix_cooperative=_flag("FIX_COOPERATIVE"),
            fix_hot_key=_flag("FIX_HOT_KEY"),
            fix_commit_after=_flag("FIX_COMMIT_AFTER"),
            handler_ms=int(env.get("HANDLER_MS", defaults["handler_ms"])),
            batch_size=int(env.get("BATCH_SIZE", defaults["batch_size"])),
        )


def client_config(bootstrap: str) -> dict[str, object]:
    # IPv4 only: Docker port forwards on a laptop often listen on IPv4 only, and a
    # refused ::1 connection costs a reconnect cycle in librdkafka.
    return {"bootstrap.servers": bootstrap, "broker.address.family": "v4"}


def consumer_config(s: Settings) -> dict[str, object]:
    return {
        **client_config(s.bootstrap),
        "group.id": s.group,
        "client.id": s.consumer_name,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
        "auto.commit.interval.ms": s.auto_commit_interval_ms,
        "enable.auto.offset.store": not s.fix_commit_after,
        "partition.assignment.strategy": "cooperative-sticky" if s.fix_cooperative else "range",
        "session.timeout.ms": s.session_timeout_ms,
        "heartbeat.interval.ms": s.heartbeat_interval_ms,
        "max.poll.interval.ms": s.max_poll_interval_ms,
    }
