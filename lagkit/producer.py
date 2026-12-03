import random
import threading
import time
from collections.abc import Iterator
from dataclasses import dataclass, field

from confluent_kafka import Producer

from lagkit.messages import Event, encode
from lagkit.settings import client_config


def key_for(e: Event, fix_hot_key: bool) -> bytes:
    return f"{e.tenant}/{e.entity}".encode() if fix_hot_key else e.tenant.encode()


def make_events(
    n: int,
    tenants: int,
    entities_per_tenant: int,
    hot_share: float,
    slow_every: int,
    slow_burst: int,
    slow_ms: int,
    seed: int,
) -> Iterator[Event]:
    """Tenant t-0 gets hot_share of the events. The rest spread evenly over the other
    tenants, or over all tenants when hot_share is 0. Entity names are unique across tenants."""
    rng = random.Random(seed)
    tseq: dict[int, int] = {}
    eseq: dict[int, int] = {}
    for seq in range(n):
        if hot_share > 0 and rng.random() < hot_share:
            t = 0
        elif hot_share > 0 and tenants > 1:
            t = rng.randrange(1, tenants)
        else:
            t = rng.randrange(tenants)
        ent = t * entities_per_tenant + rng.randrange(entities_per_tenant)
        tseq[t] = tseq.get(t, 0) + 1
        eseq[ent] = eseq.get(ent, 0) + 1
        slow = slow_every > 0 and seq % slow_every < slow_burst
        yield Event(
            seq=seq,
            tenant=f"t-{t}",
            entity=f"e-{ent}",
            tseq=tseq[t],
            eseq=eseq[ent],
            slow_ms=slow_ms if slow else 0,
        )


class LoadProducer:
    def __init__(self, bootstrap: str, topic: str, fix_hot_key: bool) -> None:
        self.topic = topic
        self.fix_hot_key = fix_hot_key
        self._p = Producer(
            {**client_config(bootstrap), "linger.ms": 5, "enable.idempotence": False}
        )

    def send(self, e: Event, partition: int | None = None) -> None:
        kw = {} if partition is None else {"partition": partition}
        while True:
            try:
                self._p.produce(self.topic, encode(e), key_for(e, self.fix_hot_key), **kw)
                break
            except BufferError:
                self._p.poll(0.05)
        self._p.poll(0)

    def flush(self, timeout_s: float) -> int:
        return self._p.flush(timeout_s)


@dataclass
class ProduceStats:
    sent: int
    send_lag_p99_ms: float
    late: list[tuple[float, float]] = field(default_factory=list)  # (s after start, ms)


def produce_open_loop(
    p: LoadProducer,
    events: Iterator[Event],
    rate: float,
    duration_s: float,
    stop: threading.Event | None = None,
) -> ProduceStats:
    """Open loop: event i is due at t0 + i / rate, whatever the consumers do."""
    lags: list[float] = []
    late: list[tuple[float, float]] = []
    t0 = time.monotonic()
    for i, e in enumerate(events):
        due = t0 + i / rate
        if due - t0 >= duration_s or (stop is not None and stop.is_set()):
            break
        now = time.monotonic()
        if now < due:
            time.sleep(due - now)
        lag_ms = (time.monotonic() - due) * 1000
        lags.append(lag_ms)
        if lag_ms > 20:
            late.append((round(due - t0, 3), round(lag_ms, 1)))
        p.send(e)
    p.flush(30)
    lags.sort()
    p99 = lags[min(len(lags) - 1, int(len(lags) * 0.99))] if lags else 0.0
    return ProduceStats(sent=len(lags), send_lag_p99_ms=p99, late=late)
