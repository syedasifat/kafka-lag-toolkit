from collections.abc import Iterable
from typing import Literal


class PauseControl:
    """Pause a partition when too many messages wait for it; resume it at a lower mark."""

    def __init__(self, pause_at: int, resume_at: int) -> None:
        if resume_at >= pause_at:
            raise ValueError("resume_at must be below pause_at")
        self.pause_at = pause_at
        self.resume_at = resume_at
        self._paused: set[int] = set()

    def update(self, partition: int, pending: int) -> Literal["pause", "resume"] | None:
        if partition in self._paused:
            if pending <= self.resume_at:
                self._paused.discard(partition)
                return "resume"
            return None
        if pending >= self.pause_at:
            self._paused.add(partition)
            return "pause"
        return None

    def forget(self, partitions: Iterable[int]) -> None:
        self._paused.difference_update(partitions)
