import heapq
import sys

from benchmarks.scheduler_demo import make_backends, mean
from gateway.balancer.adapter_affinity import AdapterAffinity
from gateway.models import Priority
from gateway.scheduler.admission import AdmissionController, Decision
from gateway.scheduler.batcher import AdapterBatcher
from gateway.scheduler.priority_queue import RequestQueue
from workloads.generator import generate, steady_profiles

DURATION = 300.0
MAX_QUEUE = 50
ARRIVE, FINISH = 0, 1


def simulate(requests, batcher):
    backends = make_backends()
    balancer = AdapterAffinity(1.0)
    queue = RequestQueue()                       # default aging: 0 / 5 / 20 seconds
    admission = AdmissionController(queue, MAX_QUEUE)
    events = [(r.arrival_time, ARRIVE, r.id, r) for r in requests]
    heapq.heapify(events)
    rejected = []

    def dispatch(now):
        while len(queue):
            picked = batcher.pick(queue, backends, balancer)
            if picked is None:
                return
            r, b = picked
            queue.remove(r)                      # pick() only chooses; we remove
            heapq.heappush(events, (b.start(r, now), FINISH, r.id, (b, r)))

    while events:
        now, kind, _, payload = heapq.heappop(events)
        if kind == ARRIVE:
            decision, evicted = admission.offer(payload)
            if decision == Decision.REJECTED:
                rejected.append(payload)
            elif decision == Decision.ADMITTED_EVICTING:
                rejected.append(evicted)
        else:
            b, r = payload
            b.finish(r, now)
        dispatch(now)
    return backends, rejected


def run(label, rate, batcher):
    requests = generate(steady_profiles(rate=rate), DURATION, seed=42)
    backends, rejected = simulate(requests, batcher)
    done = [r for r in requests if r.latency is not None]
    cols = [mean([r.latency for r in done if r.priority == p]) for p in Priority]
    swaps = sum(b.swaps for b in backends)
    print(f"{label:<22}{swaps:>7}{cols[0]:>8.1f}s{cols[1]:>8.1f}s{cols[2]:>7.1f}s{len(rejected):>10}")


if __name__ == "__main__":
    rate = float(sys.argv[1]) if len(sys.argv) > 1 else 2.0
    print(f"Per-client rate {rate}/s, 5 clients -> {5 * rate:.1f} req/s total, queue bound {MAX_QUEUE}\n")
    print(f"{'config':<22}{'swaps':>7}{'HIGH':>9}{'NORMAL':>9}{'LOW':>8}{'rejected':>10}")
    run("no batching (w=1)", rate, AdapterBatcher(window=1))
    run("window=20 slack=5", rate, AdapterBatcher(window=20, slack=5.0))
    run("window=20 slack=15", rate, AdapterBatcher(window=20, slack=15.0))
    run("window=50 slack=30", rate, AdapterBatcher(window=50, slack=30.0))