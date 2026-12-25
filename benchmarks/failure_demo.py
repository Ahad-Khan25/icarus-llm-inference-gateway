import heapq
import itertools

from benchmarks.scheduler_demo import make_backends
from gateway.balancer.adapter_affinity import AdapterAffinity
from gateway.health import HealthMonitor, requeue_orphans
from gateway.models import Status
from gateway.scheduler.admission import AdmissionController
from gateway.scheduler.batcher import AdapterBatcher
from gateway.scheduler.priority_queue import RequestQueue
from workloads.generator import generate, steady_profiles

DURATION = 300.0
MAX_QUEUE = 50
CRASH_AT, RESTART_AT, VICTIM = 100.0, 160.0, "big"
ARRIVE, FINISH, PROBE, CRASH, RESTART = range(5)


def simulate(requests, interval, fail_threshold, with_crash=True):
    backends = make_backends()
    by_id = {b.id: b for b in backends}
    balancer = AdapterAffinity(1.0)
    batcher = AdapterBatcher(window=20, slack=5.0)
    queue = RequestQueue()
    admission = AdmissionController(queue, MAX_QUEUE)
    monitor = HealthMonitor(backends, interval, fail_threshold, recover_threshold=2)

    events, tie = [], itertools.count()

    def push(t, kind, payload=None):
        heapq.heappush(events, (t, kind, next(tie), payload))

    for r in requests:
        push(r.arrival_time, ARRIVE, r)
    if with_crash:
        push(CRASH_AT, CRASH, VICTIM)
        push(RESTART_AT, RESTART, VICTIM)
    push(interval, PROBE)

    requeued = 0
    declared_at = None

    def handle_orphans(orphans):
        nonlocal requeued
        requeued += len(orphans)
        requeue_orphans(orphans, admission)          # dropped requests carry a final status already

    def dispatch(now):
        while len(queue):
            picked = batcher.pick(queue, backends, balancer)
            if picked is None:
                return
            r, b = picked
            queue.remove(r)
            push(b.start(r, now), FINISH, (b, r, r.attempts))

    while events:
        now, kind, _, payload = heapq.heappop(events)
        if kind == ARRIVE:
            admission.offer(payload)                 # rejections/evictions get a final status inside
        elif kind == FINISH:
            b, r, attempt = payload
            # stale if the request was restarted since, or the backend is a black hole
            if r.attempts == attempt and r.status == Status.RUNNING and not b.crashed:
                b.finish(r, now)
        elif kind == CRASH:
            by_id[payload].crash()
        elif kind == RESTART:
            handle_orphans(by_id[payload].restart())
        else:                                        # PROBE
            handle_orphans(monitor.probe())
            if declared_at is None and not by_id[VICTIM].healthy:
                declared_at = now
            if events:                               # keep probing only while other work remains
                push(now + interval, PROBE)
        dispatch(now)

    return requeued, (declared_at - CRASH_AT) if declared_at is not None else 0.0


def run(label, interval, fail_threshold, with_crash=True):
    requests = generate(steady_profiles(rate=1.0), DURATION, seed=42)
    requeued, delay = simulate(requests, interval, fail_threshold, with_crash)
    final = {Status.DONE, Status.REJECTED, Status.FAILED}
    lost = sum(1 for r in requests if r.status not in final)     # must be 0
    done = sorted(r.latency for r in requests if r.status == Status.DONE)
    failed = sum(1 for r in requests if r.status == Status.FAILED)
    rejected = sum(1 for r in requests if r.status == Status.REJECTED)
    print(f"{label:<20}{delay:>7.1f}s{requeued:>9}{sum(done) / len(done):>8.2f}s"
          f"{done[int(0.95 * (len(done) - 1))]:>8.2f}s{done[-1]:>8.1f}s{failed:>7}{rejected:>9}{lost:>6}")


if __name__ == "__main__":
    print(f"'{VICTIM}' crashes at t={CRASH_AT:.0f}s and restarts at t={RESTART_AT:.0f}s "
          f"({len(generate(steady_profiles(rate=1.0), DURATION, seed=42))} requests)\n")
    print(f"{'config':<20}{'detect':>8}{'requeued':>9}{'mean':>9}{'p95':>9}{'max':>9}{'failed':>7}{'rejected':>9}{'lost':>6}")
    run("no failure", 1.0, 3, with_crash=False)
    run("probe 0.5s x2", 0.5, 2)
    run("probe 1s x3", 1.0, 3)
    run("probe 5s x3", 5.0, 3)
    run("probe 10s x3", 10.0, 3)