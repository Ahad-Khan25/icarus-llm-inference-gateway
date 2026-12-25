from gateway.backends.mock_backend import MockBackend
from gateway.balancer.base import Balancer
from gateway.models import Request
from gateway.scheduler.priority_queue import RequestQueue


class AdapterBatcher:
    """Swap-avoiding dispatch with BOUNDED urgency inversion.

    Normally we serve the most urgent request (the head). If that would force an
    adapter swap, we look at the next few requests: if one of them matches an
    adapter that is already loaded on a free backend, we serve it first, so
    same-adapter requests run back-to-back ('batches') and swaps are avoided.

    window = how many of the most urgent requests we examine (window=1 turns batching off)
    slack  = a request may only jump ahead of the head if its key is within
             `slack` seconds of the head's key. Since key >= arrival time, nothing
             that arrives more than `slack` seconds after the head can ever
             overtake it, so the head cannot be starved.
    """

    def __init__(self, window: int = 20, slack: float = 10.0):
        self.window = window
        self.slack = slack

    def pick(self, queue: RequestQueue, backends: list[MockBackend],
             balancer: Balancer) -> tuple[Request, MockBackend] | None:
        """Returns (request, backend) to start next, or None if nothing can start.
        Does NOT modify the queue: the caller removes the chosen request."""
        head = queue.peek_min()
        if head is None:
            return None
        target = balancer.select(head, backends)
        if target is None:
            return None                              # no free slot anywhere
        if not target.needs_swap(head):
            return head, target                      # head is warm somewhere: no reason to look further

        head_key = queue.key(head)
        for cand in queue.smallest(self.window)[1:]:           # skip the head itself
            if queue.key(cand) - head_key > self.slack:
                break                                          # candidates are sorted: the rest are farther
            warm = [b for b in backends if b.has_capacity() and not b.needs_swap(cand)]
            if warm:
                return cand, min(warm, key=lambda b: (b.load, b.id))
        return head, target                          # nothing suitable: accept the swap