from benchmarks.scheduler_demo import make_backends
from gateway.balancer.adapter_affinity import AdapterAffinity
from gateway.clock import SimClock
from gateway.health import HealthMonitor
from gateway.models import Priority
from gateway.ratelimit.token_bucket import TokenBucket
from gateway.scheduler.admission import AdmissionController
from gateway.scheduler.batcher import AdapterBatcher
from gateway.scheduler.priority_queue import RequestQueue
from gateway.simulator import Simulator
from workloads.generator import ClientProfile, generate, steady_profiles

DURATION = 300.0


def build(limiter_factory=None, window=20, slack=5.0, max_queue=50, probe=None, faults=()):
    clock = SimClock()                       # ONE clock, shared by every component
    backends = make_backends()
    admission = AdmissionController(RequestQueue(), max_queue)
    limiter = limiter_factory(clock) if limiter_factory else None
    monitor = HealthMonitor(backends, probe[0], probe[1], recover_threshold=2) if probe else None
    return Simulator(clock, backends, AdapterAffinity(1.0), admission,
                     AdapterBatcher(window, slack), limiter, monitor, list(faults))


def mean(xs):
    return sum(xs) / len(xs) if xs else float("nan")


def pct(xs, p):
    xs = sorted(xs)
    return xs[int(p * (len(xs) - 1))]


def scenario_a():
    """Must reproduce batcher_demo, rate 2.0, 'window=20 slack=5'."""
    requests = generate(steady_profiles(rate=2.0), DURATION, seed=42)
    res = build().run(requests)
    by_pri = [mean([r.latency for r in res.done if r.priority == p]) for p in Priority]
    swaps = sum(b.swaps for b in res.backends)
    print("A) batching, overloaded (expect: swaps 1036, HIGH 3.0 / NORMAL 2.8 / LOW 9.9, rejected 0)")
    print(f"   swaps {swaps}, HIGH {by_pri[0]:.1f}s / NORMAL {by_pri[1]:.1f}s / LOW {by_pri[2]:.1f}s, "
          f"rejected {len(res.shed)}, lost {len(res.lost)}\n")


def scenario_b():
    """Must reproduce failure_demo, 'probe 1s x3'."""
    requests = generate(steady_profiles(rate=1.0), DURATION, seed=42)
    res = build(probe=(1.0, 3), faults=[(100.0, "crash", "big"), (160.0, "restart", "big")]).run(requests)
    lat = [r.latency for r in res.done]
    detect = next(t for t, b, s in res.health_log if s == "down") - 100.0
    print("B) crash + heartbeat (expect: detect 3.0s, requeued 10, mean 2.79, p95 5.93, max 20.4, lost 0)")
    print(f"   detect {detect:.1f}s, requeued {res.requeued}, mean {mean(lat):.2f}s, "
          f"p95 {pct(lat, 0.95):.2f}s, max {max(lat):.1f}s, lost {len(res.lost)}")
    print(f"   health log: {res.health_log}\n")


def scenario_c():
    """The whole pipeline at once: abusive client + rate limiter + admission + batching + crash."""
    abuser = ClientProfile("abuser", rate=20.0, adapters=("general",), priority_weights=(0.0, 0.0, 1.0))
    requests = generate(steady_profiles(rate=1.0) + [abuser], DURATION, seed=42)
    res = build(limiter_factory=lambda c: TokenBucket(c, rate=3.0, capacity=10),
                probe=(1.0, 3),
                faults=[(100.0, "crash", "big"), (160.0, "restart", "big")]).run(requests)
    sent = {g: sum(1 for r in requests if (r.client_id == "abuser") == (g == "abuser")) for g in ("abuser", "normal")}
    limited = {g: sum(1 for r in res.rate_limited if (r.client_id == "abuser") == (g == "abuser")) for g in ("abuser", "normal")}
    normal_lat = [r.latency for r in res.done if r.client_id != "abuser"]
    print("C) everything together: abusive client + token bucket + crash at t=100")
    print(f"   abuser: sent {sent['abuser']}, rate-limited {limited['abuser']} ({limited['abuser'] / sent['abuser']:.0%})")
    print(f"   normal: sent {sent['normal']}, rate-limited {limited['normal']} ({limited['normal'] / sent['normal']:.0%})")
    print(f"   shed by admission {len(res.shed)}, failed {len(res.failed)}, requeued {res.requeued}, "
          f"completed {len(res.done)}, lost {len(res.lost)}")
    print(f"   normal clients: mean {mean(normal_lat):.2f}s, p95 {pct(normal_lat, 0.95):.2f}s")
    accounted = len(res.done) + len(res.rate_limited) + len(res.shed) + len(res.failed)
    print(f"   accounted for: {accounted} of {len(requests)} requests")


if __name__ == "__main__":
    scenario_a()
    scenario_b()
    scenario_c()