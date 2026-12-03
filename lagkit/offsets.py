import heapq
import threading
from collections.abc import Iterable


class _Partition:
    __slots__ = ("heap", "open", "max_done", "last")

    def __init__(self, first: int) -> None:
        self.heap: list[int] = []
        self.open: set[int] = set()
        self.max_done: int | None = None
        self.last = first  # nothing below the first offset is ours to commit


class OffsetTracker:
    """The contiguous watermark of finished offsets for each partition.

    The watermark never passes an open offset. A dropped partition ignores later
    completions, so a consumer cannot store an offset for a partition it no longer owns.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._parts: dict[int, _Partition] = {}

    def add(self, partition: int, offset: int) -> None:
        with self._lock:
            st = self._parts.get(partition)
            if st is None:
                st = self._parts[partition] = _Partition(offset)
            st.open.add(offset)
            heapq.heappush(st.heap, offset)

    def done(self, partition: int, offset: int) -> None:
        with self._lock:
            st = self._parts.get(partition)
            if st is None or offset not in st.open:
                return
            st.open.discard(offset)
            if st.max_done is None or offset > st.max_done:
                st.max_done = offset

    def peek(self, partition: int) -> int | None:
        """The new watermark, or None. It does not change the state: the caller calls
        confirm() only after the store succeeds, so a failed store can try again."""
        with self._lock:
            st = self._parts.get(partition)
            if st is None:
                return None
            while st.heap and st.heap[0] not in st.open:
                heapq.heappop(st.heap)
            if st.heap:
                candidate = st.heap[0]
            elif st.max_done is not None:
                candidate = st.max_done + 1
            else:
                return None
            return candidate if candidate > st.last else None

    def confirm(self, partition: int, offset: int) -> None:
        with self._lock:
            st = self._parts.get(partition)
            if st is not None and offset > st.last:
                st.last = offset

    def watermark(self, partition: int) -> int | None:
        wm = self.peek(partition)
        if wm is not None:
            self.confirm(partition, wm)
        return wm

    def drop(self, partitions: Iterable[int]) -> None:
        with self._lock:
            for p in partitions:
                self._parts.pop(p, None)

    def open_count(self, partition: int) -> int:
        with self._lock:
            st = self._parts.get(partition)
            return len(st.open) if st else 0
