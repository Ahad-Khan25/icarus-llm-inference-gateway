import heapq
import sys

from gateway.backends.mock_backend import MockBackend
from gateway.balancer.adapter_affinity import AdapterAffinity
from gateway.models import BackendSpec, Priority
from gateway.scheduler.admission import AdmissionController, Decision
from gateway.scheduler.priority_queue import RequestQueue
from workloads.generator import generate, steady_profiles

DURATION = 300.0
ARRIVE, FINISH = 0, 1

FIFO = {Priority.HIGH: 0.0, Priority.NORMAL: 0.0, Priority.LOW: 0.0}      # key = arrival time -> plain FIFO
STRICT = {Priority.HIGH: 0.0, Priority.NORMAL: 1e9, Priority.LOW: 2e9}    # priority always wins
AGING = None                                                              # defaults: 0 / 5 / 20 seconds


def make_backends():
    specs = [
        BackendSpec("big",   max_concurrent=10, base_latency=0.2, per_token_latency=0.008, swap_cost=2.0),
        BackendSpec("mid",   max_concurrent=8,  base_latency=0.2, per_token_latency=0.010, swap_cost=2.0),
        BackendSpec("small", max_concurrent=6,  base_latency=0.3, per_token_latency=0.014, swap_cost=2.0),
    ]
    return [MockBackend(s) for s in specs]


def simulate(requests, penalties, max_queue):
    backends = make_backends()
    balancer = AdapterAffinity(1.0)
    queue = RequestQueue(penalties)
    admission = AdmissionController(queue, max_queue)
    events = [(r.arrival_time, ARRIVE, r.id, r) for r in requests]
    heapq.heapify(events)
    rejected, peak = [], 0

    def dispatch(now):
        while len(queue):
            b = balancer.select(queue.peek_min(), backends)
            if b is None:
                return
            r = queue.pop_min()
            heapq.heappush(events, (b.start(r, now), FINISH, r.id, (b, r)))

    while events:
        now, kind, _, payload = heapq.heappop(events)
        if kind == ARRIVE:
            decision, evicted = admission.offer(payload)
            if decision == Decision.REJECTED:
                rejected.append(payload)
            elif decision == Decision.ADMITTED_EVICTING:
                rejected.append(evicted)
            peak = max(peak, len(queue))
        else:
            b, r = payload
            b.finish(r, now)
        dispatch(now)
    return rejected, peak


def mean(xs):
    return sum(xs) / len(xs) if xs else float("nan")


def run(label, rate, penalties, max_queue):
    requests = generate(steady_profiles(rate=rate), DURATION, seed=42)
    rejected, peak = simulate(requests, penalties, max_queue)
    done = [r for r in requests if r.latency is not None]
    cols = [mean([r.latency for r in done if r.priority == p]) for p in Priority]
    worst_low = max((r.latency for r in done if r.priority == Priority.LOW), default=float("nan"))
    rej = [sum(1 for r in rejected if r.priority == p) for p in Priority]
    print(f"{label:<24}{cols[0]:>7.1f}s{cols[1]:>8.1f}s{cols[2]:>7.1f}s{worst_low:>9.1f}s"
          f"   {rej[0]:>3}/{rej[1]:>3}/{rej[2]:>3}{peak:>9}")


if __name__ == "__main__":
    rate = float(sys.argv[1]) if len(sys.argv) > 1 else 2.0
    print(f"Per-client rate {rate}/s, 5 clients -> {5 * rate:.1f} req/s total\n")
    print(f"{'config':<24}{'HIGH':>8}{'NORMAL':>9}{'LOW':>8}{'LOW max':>10}   {'rejected H/N/L':<14}{'peak q':>8}")
    UNBOUNDED = 10 ** 9
    run("FIFO, no limit", rate, FIFO, UNBOUNDED)
    run("strict priority", rate, STRICT, UNBOUNDED)
    run("priority + aging", rate, AGING, UNBOUNDED)
    run("aging + bounded (50)", rate, AGING, 50)
    run("aging + bounded (20)", rate, AGING, 20)