from gateway.clock import Clock
from gateway.ratelimit.base import EPS, RateLimiter


class TokenBucket(RateLimiter):
    def __init__(self, clock: Clock, rate: float, capacity: float):
        super().__init__(clock)
        self.rate = rate              # tokens added per second
        self.capacity = capacity      # maximum burst size
        self._state: dict[str, tuple[float, float]] = {}   # client -> (tokens, last_seen)

    def admit(self, client_id: str) -> float | None:
        now = self.clock.now()
        tokens, last = self._state.get(client_id, (self.capacity, now))   # new clients start full
        tokens = min(self.capacity, tokens + (now - last) * self.rate)    # lazy refill
        if tokens >= 1.0 - EPS:
            self._state[client_id] = (tokens - 1.0, now)
            return 0.0
        self._state[client_id] = (tokens, now)
        return None