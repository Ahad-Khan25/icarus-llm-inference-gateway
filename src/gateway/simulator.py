import heapq
import itertools
from dataclasses import dataclass, field

from gateway.backends.mock_backend import MockBackend
from gateway.balancer.base import Balancer
from gateway.clock import SimClock
from gateway.health import HealthMonitor, requeue_orphans
from gateway.models import Request, Status
from gateway.ratelimit.base import RateLimiter
from gateway.scheduler.admission import AdmissionController, Decision
from gateway.scheduler.batcher import AdapterBatcher

# Event kinds. Their ORDER is the tie-break when two events share a timestamp.
ARRIVE, ENTER, FINISH, PROBE, CRASH, RESTART = range(6)
FINAL = {Status.DONE, Status.REJECTED, Status.FAILED}


@dataclass
class SimResult:
    requests: list[Request]
    backends: list[MockBackend]
    end_time: float = 0.0
    rate_limited: list[Request] = field(default_factory=list)   # refused by the rate limiter
    shed: list[Request] = field(default_factory=list)           # refused/evicted by admission control
    failed: list[Request] = field(default_factory=list)         # gave up after max_attempts
    requeued: int = 0                                           # requests re-routed after a failure
    peak_queue: int = 0
    health_log: list[tuple[float, str, str]] = field(default_factory=list)   # (time, backend, "down"/"up")

    @property
    def done(self) -> list[Request]:
        return [r for r in self.requests if r.status == Status.DONE]

    @property
    def lost(self) -> list[Request]:
        """Conservation check: every request must end in a final state. Must be empty."""
        return [r for r in self.requests if r.status not in FINAL]


class Simulator:
    """Discrete-event simulator wiring the whole pipeline together:

        arrival -> rate limiter -> admission control -> priority queue
                -> batcher + balancer -> backend -> finish
        plus: heartbeat health monitor and injected crash/restart faults.

    Components never know a simulator exists; they only see the shared clock.
    That is what lets us replace them with real ones later."""

    def __init__(self, clock: SimClock, backends: list[MockBackend], balancer: Balancer,
                 admission: AdmissionController, batcher: AdapterBatcher | None = None,
                 limiter: RateLimiter | None = None, monitor: HealthMonitor | None = None,
                 faults: list[tuple[float, str, str]] = (), max_attempts: int = 3):
        self.clock = clock
        self.backends = backends
        self.by_id = {b.id: b for b in backends}
        self.balancer = balancer
        self.admission = admission
        self.queue = admission.queue
        self.batcher = batcher or AdapterBatcher(window=1)     # window=1 = plain head-of-queue dispatch
        self.limiter = limiter
        self.monitor = monitor
        self.faults = list(faults)                             # (time, "crash"|"restart", backend_id)
        self.max_attempts = max_attempts

    # ----- event plumbing -----

    def _push(self, t: float, kind: int, payload=None) -> None:
        heapq.heappush(self._events, (t, kind, next(self._tie), payload))   # _tie keeps tuples unique

    # ----- pipeline stages -----

    def _admit(self, r: Request) -> None:
        decision, evicted = self.admission.offer(r)
        if decision == Decision.REJECTED:
            self._result.shed.append(r)
        elif decision == Decision.ADMITTED_EVICTING:
            self._result.shed.append(evicted)
        self._result.peak_queue = max(self._result.peak_queue, len(self.queue))

    def _dispatch(self) -> None:
        now = self.clock.now()
        while len(self.queue):
            picked = self.batcher.pick(self.queue, self.backends, self.balancer)
            if picked is None:
                return                                         # no backend has a free slot
            r, b = picked
            self.queue.remove(r)
            self._push(b.start(r, now), FINISH, (b, r, r.attempts))

    def _handle_orphans(self, orphans: list[Request]) -> None:
        self._result.requeued += len(orphans)
        for r in requeue_orphans(orphans, self.admission, self.max_attempts):
            (self._result.failed if r.status == Status.FAILED else self._result.shed).append(r)

    def _probe(self, now: float) -> None:
        before = {b.id: b.healthy for b in self.backends}
        orphans = self.monitor.probe()
        for b in self.backends:
            if before[b.id] != b.healthy:
                self._result.health_log.append((now, b.id, "up" if b.healthy else "down"))
        self._handle_orphans(orphans)
        if self._events:                                       # keep probing only while other work remains
            self._push(now + self.monitor.interval, PROBE)

    # ----- main loop -----

    def run(self, requests: list[Request]) -> SimResult:
        self._events, self._tie = [], itertools.count()
        self._result = SimResult(requests=requests, backends=self.backends)

        for r in requests:
            self._push(r.arrival_time, ARRIVE, r)
        for t, action, backend_id in self.faults:
            self._push(t, CRASH if action == "crash" else RESTART, backend_id)
        if self.monitor:
            self._push(self.monitor.interval, PROBE)

        while self._events:
            now, kind, _, payload = heapq.heappop(self._events)
            self.clock.advance_to(now)                         # the ONLY place time moves

            if kind == ARRIVE:
                if self.limiter is None:
                    self._admit(payload)
                else:
                    delay = self.limiter.admit(payload.client_id)
                    if delay is None:
                        payload.status = Status.REJECTED
                        self._result.rate_limited.append(payload)
                    elif delay > 0:
                        self._push(now + delay, ENTER, payload)    # shaped: enters later
                    else:
                        self._admit(payload)
            elif kind == ENTER:
                self._admit(payload)
            elif kind == FINISH:
                b, r, attempt = payload
                # Ignore stale events: the request was restarted since (attempt differs),
                # or its backend is a black hole (crashed but not yet detected).
                if r.attempts == attempt and r.status == Status.RUNNING and not b.crashed:
                    b.finish(r, now)
            elif kind == PROBE:
                self._probe(now)
            elif kind == CRASH:
                self.by_id[payload].crash()
            else:                                              # RESTART
                self._handle_orphans(self.by_id[payload].restart())

            self._dispatch()                                   # after EVERY event, start what we can

        self._result.end_time = self.clock.now()
        return self._result