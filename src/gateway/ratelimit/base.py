from abc import ABC, abstractmethod

from gateway.clock import Clock

EPS = 1e-9    # tolerance for floating-point comparisons


class RateLimiter(ABC):
    def __init__(self, clock: Clock):
        self.clock = clock

    @abstractmethod
    def admit(self, client_id: str) -> float | None:
        """Seconds to wait before proceeding (0.0 = now), or None if rejected."""