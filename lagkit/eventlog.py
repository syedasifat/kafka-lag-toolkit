import json
import os
import time
from pathlib import Path


class EventLog:
    """One JSON line for each event. One os.write on an O_APPEND fd writes each line."""

    def __init__(self, path: str, name: str | None = None) -> None:
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.name = name or Path(path).stem
        self._fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)

    def write(self, record: dict) -> None:
        if self._fd < 0:
            return
        line = {"t": time.time(), "c": self.name, **record}
        os.write(self._fd, (json.dumps(line, separators=(",", ":")) + "\n").encode())

    def close(self) -> None:
        if self._fd >= 0:
            os.close(self._fd)
            self._fd = -1


def read_logs(directory: str) -> list[dict]:
    records: list[dict] = []
    for path in sorted(Path(directory).glob("*.jsonl")):
        for line in path.read_text().splitlines():
            try:
                records.append(json.loads(line))
            except json.JSONDecodeError:
                continue  # a line that a writer has not finished yet
    records.sort(key=lambda r: r["t"])
    return records
