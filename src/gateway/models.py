from dataclasses import dataclass
from enum import Enum, IntEnum


class Priority(IntEnum):
    """Lower number = more urgent. IntEnum lets us compare priorities directly
    (Priority.HIGH < Priority.LOW), which a priority queue will need later."""
    HIGH = 0
    NORMAL = 1
    LOW = 2


class Status(Enum):
    PENDING = "pending"      # created, not yet admitted
    QUEUED = "queued"        # admitted, waiting for a backend
    RUNNING = "running"      # being served
    DONE = "done"            # finished successfully
    REJECTED = "rejected"    # refused by rate limiter / admission control
    FAILED = "failed"        # lost to a backend failure


@dataclass
class Request:
    id: int
    client_id: str
    arrival_time: float          # simulated seconds
    adapter: str                 # which LoRA adapter this request needs
    prompt_tokens: int
    output_tokens: int
    priority: Priority = Priority.NORMAL

    # Filled in by the system as the request moves through the pipeline
    status: Status = Status.PENDING
    backend_id: str | None = None
    start_time: float | None = None
    finish_time: float | None = None
    attempts: int = 0

    @property
    def latency(self) -> float | None:
        """End-to-end time from arrival to finish (None until finished)."""
        if self.finish_time is None:
            return None
        return self.finish_time - self.arrival_time

    @property
    def wait_time(self) -> float | None:
        """Time spent waiting before service started."""
        if self.start_time is None:
            return None
        return self.start_time - self.arrival_time


@dataclass(frozen=True)
class BackendSpec:
    """Static configuration of one backend. 'frozen' makes it immutable, so
    no module can accidentally change a backend's capacity mid-run.
    Live state (in-flight count, loaded adapter) comes in Module 1."""
    id: str
    max_concurrent: int          # how many requests it can serve at once
    base_latency: float          # fixed cost per request (seconds)
    per_token_latency: float     # extra seconds per output token
    swap_cost: float             # seconds to switch to a different adapter


@dataclass(frozen=True)
class Client:
    id: str
    weight: float = 1.0          # fair-share weight (used by rate limiting later)