import time
from abc import ABC, abstractmethod


class Clock(ABC):
    """Anything that can tell the current time, in seconds."""

    @abstractmethod
    def now(self) -> float: ...


class SimClock(Clock):
    """Simulated time: it only moves when we tell it to."""

    def __init__(self, start: float = 0.0):
        self._now = start

    def now(self) -> float:
        return self._now

    def advance_to(self, t: float) -> None:
        if t < self._now:
            raise ValueError(f"Time cannot go backwards: {t} < {self._now}")
        self._now = t


class RealClock(Clock):
    """Wall-clock time, for the live gateway later."""

    def __init__(self):
        self._t0 = time.monotonic()

    def now(self) -> float:
        return time.monotonic() - self._t0