import heapq

from gateway.models import Priority, Request

# Seconds of "head start" each class is penalised. Smaller key = served sooner.
DEFAULT_PENALTIES = {Priority.HIGH: 0.0, Priority.NORMAL: 5.0, Priority.LOW: 20.0}


class RequestQueue:
    """Double-ended priority queue: pop_min() gives the most urgent request,
    pop_max() the least urgent (used by admission control to shed load).

    key = arrival_time + penalty[priority]. The key never changes, so a plain
    heap works, yet waiting still 'ages' a request: a LOW request that arrived
    long ago has a smaller key than a HIGH request that arrived just now.
    Request ids must be unique within a run.
    """

    def __init__(self, penalties: dict | None = None):
        self.penalties = dict(DEFAULT_PENALTIES if penalties is None else penalties)
        self._min: list[tuple[float, int]] = []      # (key, seq)    -> min-heap
        self._max: list[tuple[float, int]] = []      # (-key, -seq)  -> max-heap via negation
        self._items: dict[int, tuple[float, Request]] = {}   # seq -> (key, request): source of truth
        self._seq_by_id: dict[int, int] = {}                 # NEW: request.id -> seq, for remove()
        self._seq = 0

    def key(self, request: Request) -> float:
        return request.arrival_time + self.penalties[request.priority]

    def __len__(self) -> int:
        return len(self._items)

    def push(self, request: Request) -> None:
        k, s = self.key(request), self._seq
        self._seq += 1
        self._items[s] = (k, request)
        self._seq_by_id[request.id] = s                      # NEW
        heapq.heappush(self._min, (k, s))
        heapq.heappush(self._max, (-k, -s))

    # --- lazy deletion: an entry is 'dead' if its seq is no longer in _items ---

    def _top_min(self):
        while self._min and self._min[0][1] not in self._items:
            heapq.heappop(self._min)
        return self._min[0] if self._min else None

    def _top_max(self):
        while self._max and -self._max[0][1] not in self._items:
            heapq.heappop(self._max)
        return self._max[0] if self._max else None

    def peek_min(self) -> Request | None:
        top = self._top_min()
        return None if top is None else self._items[top[1]][1]

    def peek_max(self) -> Request | None:
        top = self._top_max()
        return None if top is None else self._items[-top[1]][1]

    def pop_min(self) -> Request | None:
        top = self._top_min()
        if top is None:
            return None
        heapq.heappop(self._min)
        request = self._items.pop(top[1])[1]
        del self._seq_by_id[request.id]                      # NEW
        self._maybe_compact()
        return request

    def pop_max(self) -> Request | None:
        top = self._top_max()
        if top is None:
            return None
        heapq.heappop(self._max)
        request = self._items.pop(-top[1])[1]
        del self._seq_by_id[request.id]                      # NEW
        self._maybe_compact()
        return request

    def smallest(self, n: int) -> list[Request]:             # NEW
        """The n most urgent requests, in order, WITHOUT removing them.
        Pops n live entries off the min-heap and pushes the same entries
        straight back (same seq, so tie-breaking is untouched). O(n log m)."""
        taken = []
        while len(taken) < n:
            top = self._top_min()
            if top is None:
                break
            heapq.heappop(self._min)
            taken.append(top)
        for entry in taken:
            heapq.heappush(self._min, entry)
        return [self._items[s][1] for _, s in taken]

    def remove(self, request: Request) -> bool:              # NEW
        """Remove a specific request from anywhere in the queue (lazy deletion)."""
        s = self._seq_by_id.pop(request.id, None)
        if s is None:
            return False
        del self._items[s]
        self._maybe_compact()
        return True

    def _maybe_compact(self) -> None:
        """Rebuild the heaps when dead entries pile up. O(n), but only after
        ~n removals, so the cost is O(1) amortized per operation."""
        limit = 2 * len(self._items) + 32
        if len(self._min) > limit or len(self._max) > limit:
            self._min = [(k, s) for s, (k, _) in self._items.items()]
            self._max = [(-k, -s) for s, (k, _) in self._items.items()]
            heapq.heapify(self._min)
            heapq.heapify(self._max)