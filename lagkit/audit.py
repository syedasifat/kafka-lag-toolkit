from dataclasses import dataclass


@dataclass
class Audit:
    unique: int
    lost: int
    duplicates: int
    tenant_order_violations: int
    entity_order_violations: int


def _order_violations(done: list[dict], group_key: str, seq_key: str) -> int:
    """Count first processings of a sequence number that come after a higher one."""
    seen: dict[str, set[int]] = {}
    highest: dict[str, int] = {}
    violations = 0
    for r in done:
        g, s = r[group_key], r[seq_key]
        firsts = seen.setdefault(g, set())
        if s in firsts:
            continue
        firsts.add(s)
        if s < highest.get(g, 0):
            violations += 1
        highest[g] = max(highest.get(g, 0), s)
    return violations


def audit(records: list[dict], committed: dict[int, int]) -> Audit:
    """Lost: an offset below the final committed offset with no done record.
    An offset at or above it is backlog, not lost. Topics start at offset 0."""
    done = sorted((r for r in records if r["ev"] == "done"), key=lambda r: r["t"])
    pairs = {(r["p"], r["o"]) for r in done}
    lost = sum(1 for p, end in committed.items() for o in range(end) if (p, o) not in pairs)
    return Audit(
        unique=len(pairs),
        lost=lost,
        duplicates=len(done) - len(pairs),
        tenant_order_violations=_order_violations(done, "tenant", "tseq"),
        entity_order_violations=_order_violations(done, "entity", "eseq"),
    )
