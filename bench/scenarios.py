from dataclasses import dataclass, field
from typing import Literal


@dataclass
class Action:
    at_s: float
    kind: Literal["join", "leave", "kill"]


@dataclass
class Scenario:
    key: str
    problem: str
    fix: str
    switch: str
    base: dict[str, str]
    partitions: int
    consumers: int
    rate: float
    duration_s: int
    handler_ms: int
    events: dict
    measures: list[str]
    actions: list[Action] = field(default_factory=list)
    drain_s: int = 5


def _on(*names: str) -> dict[str, str]:
    return {f"FIX_{n}": "1" for n in names}


def _events(**kw) -> dict:
    base = dict(
        tenants=50,
        entities_per_tenant=1_000,
        hot_share=0.0,
        slow_every=0,
        slow_burst=0,
        slow_ms=0,
        seed=11,
    )
    base.update(kw)
    return base


SCENARIOS: list[Scenario] = [
    Scenario(
        key="slow-handler",
        problem="Slow handler, one message at a time for each partition",
        fix="Key lanes: 8 for each partition, offsets committed in order",
        switch="FIX_CONCURRENCY",
        base=_on("POLL_LOOP", "COMMIT_AFTER", "COOPERATIVE"),
        partitions=4,
        consumers=1,
        rate=400,
        duration_s=25,
        handler_ms=20,
        events=_events(),
        measures=["peak_lag", "peak_lag_s", "final_lag", "throughput_rps"],
    ),
    Scenario(
        key="poll-loop",
        problem="The poll loop blocks past max.poll.interval.ms",
        fix="Poll thread only polls; pause and resume at 500 and 250 waiting",
        switch="FIX_POLL_LOOP",
        base=_on("COMMIT_AFTER", "COOPERATIVE"),
        partitions=4,
        consumers=2,
        rate=200,
        duration_s=35,
        handler_ms=2,
        events=_events(slow_every=1_500, slow_burst=8, slow_ms=1_000),
        measures=["rebalances", "duplicates", "peak_lag"],
    ),
    Scenario(
        key="eager-rebalance",
        problem="An eager rebalance stops every partition",
        fix="The cooperative-sticky assignor",
        switch="FIX_COOPERATIVE",
        # Busy consumers: a revoke must drain real work, so a stop costs time. Keys by
        # tenant/entity use all 8 lanes of each partition.
        base=_on("CONCURRENCY", "POLL_LOOP", "COMMIT_AFTER", "HOT_KEY"),
        partitions=12,
        consumers=3,
        rate=600,
        duration_s=40,
        handler_ms=150,
        events=_events(),
        actions=[
            Action(8, "join"),
            Action(16, "leave"),
            Action(24, "join"),
            Action(32, "leave"),
        ],
        measures=["unowned_partition_s", "rebalances", "peak_lag"],
    ),
    Scenario(
        key="hot-key",
        problem="One hot key: 50 % of the messages from one tenant",
        fix="Key by tenant/entity",
        switch="FIX_HOT_KEY",
        base=_on("CONCURRENCY", "POLL_LOOP", "COMMIT_AFTER", "COOPERATIVE"),
        partitions=8,
        consumers=4,
        rate=800,
        duration_s=25,
        handler_ms=10,
        events=_events(hot_share=0.5),
        measures=[
            "peak_lag",
            "final_lag",
            "final_lag_s",
            "tenant_order_violations",
            "entity_order_violations",
        ],
    ),
    Scenario(
        key="commit-at-poll",
        problem="Auto-commit stores the offset at poll time",
        fix="Store the offset after the handler finishes",
        switch="FIX_COMMIT_AFTER",
        base=_on("CONCURRENCY", "POLL_LOOP", "COOPERATIVE"),
        partitions=6,
        consumers=3,
        rate=500,
        duration_s=30,
        handler_ms=25,  # busy lanes: a kill finds fetched work that is not done
        events=_events(),
        actions=[Action(t, "kill") for t in (5, 9, 13, 17, 21, 25)],
        measures=["lost", "duplicates", "final_lag"],
    ),
]
