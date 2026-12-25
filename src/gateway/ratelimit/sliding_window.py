from collections import deque

from gateway.clock import Clock
from gateway.ratelimit.base import EPS, RateLimiter


class SlidingWindowLog(RateLimiter):
    """Exact: stores one timestamp per accepted request. O(limit) memory per client."""

    def __init__(self, clock: Clock, limit: int, window: float):
        super().__init__(clock)
        self.limit, self.window = limit, window
        self._log: dict[str, deque[float]] = {}

    def admit(self, client_id: str) -> float | None:
        now = self.clock.now()
        log = self._log.setdefault(client_id, deque())
        cutoff = now - self.window
        while log and log[0] <= cutoff:       # evict timestamps that left the window
            log.popleft()
        if len(log) < self.limit:
            log.append(now)
            return 0.0
        return None


class SlidingWindowCounter(RateLimiter):
    """Approximate: two counters per client, so O(1) memory."""

    def __init__(self, clock: Clock, limit: int, window: float):
        super().__init__(clock)
        self.limit, self.window = limit, window
        self._state: dict[str, tuple[int, int, int]] = {}   # client -> (window_idx, curr, prev)

    def admit(self, client_id: str) -> float | None:
        now = self.clock.now()
        idx = int(now // self.window)
        cur_idx, curr, prev = self._state.get(client_id, (idx, 0, 0))
        if idx != cur_idx:                                   # moved into a newer window
            prev = curr if idx == cur_idx + 1 else 0         # a gap of 2+ windows forgets everything
            curr, cur_idx = 0, idx
        frac = (now - idx * self.window) / self.window       # how far into this window we are
        estimate = prev * (1.0 - frac) + curr
        allowed = estimate + 1.0 <= self.limit + EPS
        if allowed:
            curr += 1
        self._state[client_id] = (cur_idx, curr, prev)
        return 0.0 if allowed else None