from gateway.clock import Clock
from gateway.ratelimit.base import EPS, RateLimiter


class LeakyBucket(RateLimiter):
    """Traffic SHAPER: releases requests at a fixed spacing instead of rejecting bursts.
    capacity = how many requests may wait in the (virtual) queue."""

    def __init__(self, clock: Clock, rate: float, capacity: int):
        super().__init__(clock)
        self.interval = 1.0 / rate            # spacing between released requests
        self.max_delay = capacity / rate      # longest wait we tolerate
        self._next_free: dict[str, float] = {}    # client -> next free release slot

    def admit(self, client_id: str) -> float | None:
        now = self.clock.now()
        slot = max(self._next_free.get(client_id, now), now)
        delay = slot - now
        if delay > self.max_delay + EPS:
            return None                       # queue full: reject, and do NOT consume a slot
        self._next_free[client_id] = slot + self.interval
        return delay