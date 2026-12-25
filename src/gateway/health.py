from gateway.backends.mock_backend import MockBackend
from gateway.models import Request, Status
from gateway.scheduler.admission import AdmissionController, Decision


class HealthMonitor:
    """Heartbeat failure detector. The simulator calls probe() every `interval` seconds.

    A backend is declared DOWN after `fail_threshold` consecutive missed heartbeats and
    UP again after `recover_threshold` consecutive good ones. Requiring several in a row
    (hysteresis) stops one lost packet from killing a backend and stops flapping.

    Detection delay after a crash is between (fail_threshold - 1) * interval and
    fail_threshold * interval, depending on where the crash falls between probes.
    """

    def __init__(self, backends: list[MockBackend], interval: float = 1.0,
                 fail_threshold: int = 3, recover_threshold: int = 2):
        self.backends = backends
        self.interval = interval
        self.fail_threshold = fail_threshold
        self.recover_threshold = recover_threshold
        self._bad = {b.id: 0 for b in backends}      # consecutive missed heartbeats
        self._good = {b.id: 0 for b in backends}     # consecutive good heartbeats

    def probe(self) -> list[Request]:
        """One heartbeat round. Returns requests orphaned by backends declared dead now."""
        orphans: list[Request] = []
        for b in self.backends:
            if b.crashed:                            # no heartbeat answer
                self._good[b.id] = 0
                self._bad[b.id] += 1
                if b.healthy and self._bad[b.id] >= self.fail_threshold:
                    orphans.extend(b.fail())
            else:                                    # heartbeat answered
                self._bad[b.id] = 0
                self._good[b.id] += 1
                if not b.healthy and self._good[b.id] >= self.recover_threshold:
                    b.recover()
        return orphans


def requeue_orphans(orphans: list[Request], admission: AdmissionController,
                    max_attempts: int = 3) -> list[Request]:
    """Put requests lost to a failure back into the queue.
    Returns the requests that could NOT be re-queued (they are now in a final state)."""
    dropped: list[Request] = []
    for r in orphans:
        r.backend_id = None
        r.start_time = None
        if r.attempts >= max_attempts:               # give up: it may be a 'poison' request
            r.status = Status.FAILED
            dropped.append(r)
            continue
        decision, evicted = admission.offer(r)       # keeps the queue bound; old arrival_time = urgent key
        if decision == Decision.REJECTED:
            dropped.append(r)
        elif decision == Decision.ADMITTED_EVICTING:
            dropped.append(evicted)
    return dropped