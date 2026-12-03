import argparse
import json
import multiprocessing
import os
import platform
import random
import shutil
import signal
import subprocess
import sys
import time
from datetime import UTC, datetime
from importlib.metadata import version
from pathlib import Path

import confluent_kafka

from bench.report import Rows, RunResult, replace_readme_table, results_md, save_json
from bench.scenarios import SCENARIOS, Scenario
from bench.stats import count_rebalances, owners, peak_and_final, unowned_partition_seconds
from lagkit.admin import ensure_topic, wait_for_broker
from lagkit.audit import audit
from lagkit.eventlog import read_logs
from lagkit.lag import LagReader
from lagkit.producer import LoadProducer, ProduceStats, make_events, produce_open_loop

BOOTSTRAP = os.environ.get("BOOTSTRAP", "localhost:59092")
EVENTS_ROOT = Path(os.environ.get("EVENTS_ROOT", "/tmp/lagkit-events"))
SAMPLE_S = 0.5


def _lower_priority() -> None:
    # The consumers yield the CPU to the producer, so the producer keeps its schedule.
    os.nice(10)


class Fleet:
    """The consumer processes of one run."""

    def __init__(self, sc: Scenario, fix: bool, topic: str, group: str, events: Path) -> None:
        self.env = {
            **os.environ,
            **sc.base,
            sc.switch: "1" if fix else "0",
            "BOOTSTRAP": BOOTSTRAP,
            "TOPIC": topic,
            "GROUP": group,
            "HANDLER_MS": str(sc.handler_ms),
        }
        self.events = events
        self.procs: list[tuple[str, subprocess.Popen]] = []
        self.rng = random.Random(7)

    def start(self) -> None:
        name = f"c-{len(self.procs)}"
        env = {**self.env, "CONSUMER_NAME": name, "EVENTS_PATH": str(self.events / f"{name}.jsonl")}
        with open(self.events / f"{name}.stderr", "ab") as err:
            p = subprocess.Popen(
                [sys.executable, "-m", "lagkit.consumer"],
                env=env,
                stdout=subprocess.DEVNULL,
                stderr=err,
                preexec_fn=_lower_priority,
            )
        self.procs.append((name, p))

    def live(self) -> list[tuple[str, subprocess.Popen]]:
        return [(n, p) for n, p in self.procs if p.poll() is None]

    def act(self, kind: str) -> None:
        if kind == "join":
            self.start()
        elif kind == "leave":
            _, p = self.live()[-1]
            p.send_signal(signal.SIGTERM)
        elif kind == "kill":
            _, p = self.rng.choice(self.live())
            p.kill()
            p.wait()
            self.start()

    def stop(self) -> None:
        for _, p in self.live():
            p.send_signal(signal.SIGTERM)
        for _, p in self.procs:
            try:
                p.wait(timeout=15)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()


def _max_age(lags) -> float:
    # A partition without a readable age (None) adds no sample.
    return max((p.lag_s for p in lags if p.lag_s is not None), default=0.0)


def _produce(topic: str, hot_key: bool, sc: Scenario, box) -> None:
    producer = LoadProducer(BOOTSTRAP, topic, fix_hot_key=hot_key)
    n = int(sc.rate * sc.duration_s) + 1
    box.put(produce_open_loop(producer, make_events(n, **sc.events), sc.rate, sc.duration_s))


def _wait_settled(
    events: Path, partitions: int, consumers: int, timeout_s: float, quiet_s: float = 1.0
) -> None:
    """Every consumer has joined, every partition has an owner, and no callback came for
    quiet_s. The cooperative protocol needs two rounds, so an owner for every partition
    alone is not enough."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        records = read_logs(str(events))
        held = owners(records)
        owned = sorted(p for parts in held.values() for p in parts)
        callbacks = [r["t"] for r in records if r["ev"] in ("assign", "revoke", "lost")]
        if (
            len(held) >= consumers
            and owned == list(range(partitions))
            and time.time() - callbacks[-1] >= quiet_s
        ):
            return
        time.sleep(0.1)
    raise SystemExit(f"partitions have no owner after {timeout_s} s; see {events}/*.stderr")


def run_once(sc: Scenario, fix: bool) -> RunResult:
    began = time.monotonic()
    label = "on" if fix else "off"
    topic = f"lagkit-{sc.key}-{label}-{int(time.time())}"
    group = f"g-{topic}"
    events = EVENTS_ROOT / f"{sc.key}-{label}"
    shutil.rmtree(events, ignore_errors=True)
    events.mkdir(parents=True)
    ensure_topic(BOOTSTRAP, topic, sc.partitions)

    fleet = Fleet(sc, fix, topic, group, events)
    for _ in range(sc.consumers):
        fleet.start()
    _wait_settled(events, sc.partitions, sc.consumers, 30)

    t0 = time.time()
    hot_key = fix if sc.switch == "FIX_HOT_KEY" else sc.base.get("FIX_HOT_KEY") == "1"
    # The producer runs in its own process, so the lag reader in this process does not
    # take the GIL from its send schedule.
    ctx = multiprocessing.get_context("spawn")
    box = ctx.Queue()
    prod = ctx.Process(target=_produce, args=(topic, hot_key, sc, box))
    prod.start()

    reader = LagReader(BOOTSTRAP, group, topic)
    actions = sorted(sc.actions, key=lambda a: a.at_s)
    samples: list[tuple[float, int, float]] = []
    end = t0 + sc.duration_s + sc.drain_s
    tick = t0
    while True:
        now = time.time()
        while actions and now - t0 >= actions[0].at_s:
            fleet.act(actions.pop(0).kind)
        if now >= end:
            break
        lags = reader.read(now)
        samples.append((now - t0, sum(p.lag for p in lags), _max_age(lags)))
        tick += SAMPLE_S
        time.sleep(max(0.0, min(tick, end) - time.time()))
    ps: ProduceStats = box.get(timeout=60)
    prod.join()
    final = reader.read(time.time())
    samples.append((time.time() - t0, sum(p.lag for p in final), _max_age(final)))
    t_end = time.time()

    fleet.stop()
    committed = {p.partition: p.committed for p in reader.read() if p.committed is not None}
    reader.close()

    (events / "samples.json").write_text(json.dumps(samples))
    (events / "late_sends.json").write_text(json.dumps(ps.late))
    records = read_logs(str(events))
    window = [r for r in records if r["t"] <= t_end]
    a = audit(records, committed)
    in_window = {(r["p"], r["o"]) for r in window if r["ev"] == "done" and r["t"] >= t0}
    peak, peak_s, fin, fin_s = peak_and_final(samples)
    return RunResult(
        produced=ps.sent,
        throughput_rps=len(in_window) / (t_end - t0),
        peak_lag=peak,
        peak_lag_s=peak_s,
        final_lag=fin,
        final_lag_s=fin_s,
        rebalances=count_rebalances(window, start_s=t0),
        unowned_partition_s=unowned_partition_seconds(window, start_s=t0, end_s=t_end),
        lost=a.lost,
        duplicates=a.duplicates,
        tenant_order_violations=a.tenant_order_violations,
        entity_order_violations=a.entity_order_violations,
        send_lag_p99_ms=ps.send_lag_p99_ms,
        seconds=time.monotonic() - began,
    )


def machine() -> str:
    mem_gib = 0.0
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemTotal:"):
                mem_gib = int(line.split()[1]) / 1024 / 1024
    except OSError:
        pass
    host = os.environ.get("HOST_DESC", "").strip()
    parts = [
        f"{platform.system()} {platform.machine()} container, {os.cpu_count()} CPUs, "
        f"{mem_gib:.0f} GiB RAM",
        f"Python {platform.python_version()}",
        f"confluent-kafka {version('confluent-kafka')} (librdkafka "
        f"{confluent_kafka.libversion()[0]})",
        "Kafka apache/kafka:3.9.0, one KRaft node",
    ]
    if host:
        parts.insert(0, f"host {host}")
    return "; ".join(parts)


def main() -> None:
    ap = argparse.ArgumentParser(description="Run each scenario with its fix off and on")
    ap.add_argument("keys", nargs="*", help="scenario keys (default: all; writes RESULTS.md)")
    args = ap.parse_args()
    wait_for_broker(BOOTSTRAP, 10)
    chosen = [sc for sc in SCENARIOS if not args.keys or sc.key in args.keys]
    started = time.monotonic()
    rows: Rows = []
    for sc in chosen:
        off = run_once(sc, fix=False)
        print(f"{sc.key} off: {off}", flush=True)
        on = run_once(sc, fix=True)
        print(f"{sc.key} on:  {on}", flush=True)
        rows.append((sc, off, on))
    total = time.monotonic() - started
    if args.keys:
        print(f"partial run, nothing written; total {total:.0f} s")
        return
    Path("RESULTS.md").write_text(results_md(rows, machine(), datetime.now(UTC)))
    save_json(Path("RESULTS.json"), rows)
    readme = Path("README.md")
    if readme.exists():
        readme.write_text(replace_readme_table(readme.read_text(), rows))
    print(f"wrote RESULTS.md and RESULTS.json; total {total:.0f} s")


if __name__ == "__main__":
    main()
