from enum import Enum

from gateway.models import Request, Status
from gateway.scheduler.priority_queue import RequestQueue


class Decision(Enum):
    ADMITTED = "admitted"
    ADMITTED_EVICTING = "admitted_evicting"   # admitted, but a less urgent request was shed
    REJECTED = "rejected"


class AdmissionController:
    """Bounded-queue admission control.
    INVARIANT: len(queue) <= max_queue after every call to offer()."""

    def __init__(self, queue: RequestQueue, max_queue: int):
        self.queue = queue
        self.max_queue = max_queue

    def offer(self, request: Request) -> tuple[Decision, Request | None]:
        q = self.queue
        if len(q) < self.max_queue:
            q.push(request)
            request.status = Status.QUEUED
            return Decision.ADMITTED, None

        worst = q.peek_max()
        if worst is not None and q.key(request) < q.key(worst):
            q.pop_max()                       # shed the least urgent request...
            worst.status = Status.REJECTED
            q.push(request)                   # ...and take the more urgent one (size unchanged)
            request.status = Status.QUEUED
            return Decision.ADMITTED_EVICTING, worst

        request.status = Status.REJECTED
        return Decision.REJECTED, None