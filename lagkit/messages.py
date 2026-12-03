import json
from dataclasses import asdict, dataclass


@dataclass(frozen=True)
class Event:
    seq: int
    tenant: str
    entity: str
    tseq: int
    eseq: int
    slow_ms: int


def encode(e: Event) -> bytes:
    return json.dumps(asdict(e), separators=(",", ":")).encode()


def decode(b: bytes) -> Event:
    return Event(**json.loads(b))
