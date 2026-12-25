import heapq
from collections import deque

from gateway.backends.mock_backend import MockBackend
from gateway.balancer.adapter_affinity import AdapterAffinity
from gateway.balancer.least_loaded import LeastLoaded
from gateway.balancer.round_robin import RandomChoice, RoundRobin
from gateway.models import BackendSpec
from workloads.generator import generate, steady_profiles

DURATION = 300.0
ARRIVE, FINISH = 0, 1


def make_backends():
    specs = [
        BackendSpec("big",   max_concurrent=10, base_latency=0.2, per_token_latency=0.008, swap_cost=2.0),
        BackendSpec("mid",   max_concurrent=8,  base_latency=0.2, per_token_latency=0.010, swap_cost=2.0),
        BackendSpec("small", max_concurrent=6,  base_latency=0.3, per_token_latency=0.014, swap_cost=2.0),
    ]
    return [MockBackend(s) for s in specs]


def simulate(requests, balancer, backends):
    """Minimal discrete-event loop. Module 7 grows this into the real simulator."""
    events = [(r.arrival_time, ARRIVE, r.id, r) for r in requests]
    heapq.heapify(events)
    queue = deque()

    def dispatch(now):
        while queue:
            b = balancer.select(queue[0], backends)
            if b is None:
                return                      # nothing has a free slot: everyone waits
            r = queue.popleft()
            heapq.heappush(events, (b.start(r, now), FINISH, r.id, (b, r)))

    end = 0.0
    while events:
        now, kind, _, payload = heapq.heappop(events)
        if kind == ARRIVE:
            queue.append(payload)
        else:
            b, r = payload
            b.finish(r, now)
            end = now
        dispatch(now)
    return end


def pct(sorted_values, p):
    return sorted_values[int(p * (len(sorted_values) - 1))]


def run(label, balancer, rate):
    requests = generate(steady_profiles(rate=rate), DURATION, seed=42)
    backends = make_backends()
    end = simulate(requests, balancer, backends)
    lat = sorted(r.latency for r in requests)
    util = " ".join(f"{b.id}:{b.busy_time / (b.spec.max_concurrent * end):4.0%}" for b in backends)
    swaps = sum(b.swaps for b in backends)
    print(f"{label:<18}{sum(lat) / len(lat):>8.2f}s{pct(lat, 0.95):>8.2f}s{swaps:>7}   {util}")


if __name__ == "__main__":
    import sys
    rate = float(sys.argv[1]) if len(sys.argv) > 1 else 1.0
    print(f"Per-client rate {rate}/s, 5 clients -> {5 * rate:.1f} req/s total\n")
    print(f"{'balancer':<18}{'mean':>9}{'p95':>9}{'swaps':>7}   utilization")
    for bal in [RandomChoice(seed=1), RoundRobin(), LeastLoaded(),
                AdapterAffinity(0.5), AdapterAffinity(1.0), AdapterAffinity(3.0)]:
        run(bal.name, bal, rate)