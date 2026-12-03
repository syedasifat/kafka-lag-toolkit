import math

_CALLBACKS = ("assign", "revoke", "lost")


def percentile(values: list[float], q: float) -> float:
    """Nearest rank. q is in [0, 100]."""
    if not values:
        return 0.0
    ordered = sorted(values)
    rank = max(1, math.ceil(q / 100 * len(ordered)))
    return ordered[rank - 1]


def peak_and_final(samples: list[tuple[float, int, float]]) -> tuple[int, float, int, float]:
    """samples: (time, total lag, max lag seconds)."""
    if not samples:
        return 0, 0.0, 0, 0.0
    peak = max(s[1] for s in samples)
    peak_s = max(s[2] for s in samples)
    return peak, peak_s, samples[-1][1], samples[-1][2]


def count_rebalances(records: list[dict], start_s: float, gap_s: float = 1.0) -> int:
    times = sorted(r["t"] for r in records if r["ev"] in _CALLBACKS and r["t"] >= start_s)
    count = 0
    last: float | None = None
    for t in times:
        if last is None or t - last >= gap_s:
            count += 1
        last = t
    return count


def unowned_partition_seconds(records: list[dict], start_s: float, end_s: float) -> float:
    """For each partition: from a revoke or lost record to the next assign that has it."""
    since: dict[int, float] = {}
    total = 0.0
    for r in sorted(records, key=lambda r: r["t"]):
        if r["ev"] in ("revoke", "lost"):
            for p in r["parts"]:
                since.setdefault(p, r["t"])
        elif r["ev"] == "assign":
            for p in r["parts"]:
                if p in since:
                    total += _clip(since.pop(p), r["t"], start_s, end_s)
    for t in since.values():
        total += _clip(t, end_s, start_s, end_s)
    return total


def _clip(a: float, b: float, lo: float, hi: float) -> float:
    return max(0.0, min(b, hi) - max(a, lo))


def owners(records: list[dict]) -> dict[str, set[int]]:
    """Replay the callbacks: an assign adds, a revoke or lost removes. This works for the
    eager protocol (full sets) and the cooperative protocol (only the moved partitions)."""
    out: dict[str, set[int]] = {}
    for r in sorted(records, key=lambda r: r["t"]):
        if r["ev"] == "assign":
            out.setdefault(r["c"], set()).update(r["parts"])
        elif r["ev"] in ("revoke", "lost"):
            out.setdefault(r["c"], set()).difference_update(r["parts"])
    return out
