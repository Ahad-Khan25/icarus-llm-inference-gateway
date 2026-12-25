import pytest

from gateway.backends.mock_backend import MockBackend
from gateway.balancer.least_loaded import LeastLoaded
from gateway.clock import SimClock
from gateway.health import HealthMonitor
from gateway.models import BackendSpec, Priority, Request, Status
from gateway.ratelimit.leaky_bucket import LeakyBucket
from gateway.ratelimit.token_bucket import TokenBucket
from gateway.scheduler.admission import AdmissionController
from gateway.scheduler.priority_queue import RequestQueue
from gateway.simulator import Simulator
from workloads.generator import generate, steady_profiles


def make_backend(id="b1", max_concurrent=4):
    spec = BackendSpec(id, max_concurrent, base_latency=0.1, per_token_latency=0.01, swap_cost=2.0)
    return MockBackend(spec, initial_adapter="a")        # warm: a 100-token request takes 1.1s


def req(id, arrival=0.0, client="c", out=100):
    return Request(id=id, client_id=client, arrival_time=arrival, adapter="a",
                   prompt_tokens=10, output_tokens=out)


def sim(backends, max_queue=50, limiter_factory=None, monitor_args=None, faults=()):
    clock = SimClock()
    admission = AdmissionController(RequestQueue(), max_queue)
    limiter = limiter_factory(clock) if limiter_factory else None
    monitor = HealthMonitor(backends, *monitor_args, recover_threshold=2) if monitor_args else None
    return Simulator(clock, backends, LeastLoaded(), admission,
                     limiter=limiter, monitor=monitor, faults=list(faults))


def test_single_request_completes_on_time():
    res = sim([make_backend()]).run([req(1, arrival=1.0)])
    r = res.requests[0]
    assert r.status == Status.DONE
    assert r.finish_time == pytest.approx(2.1) and r.latency == pytest.approx(1.1)
    assert res.end_time == pytest.approx(2.1) and not res.lost


def test_request_waits_when_backend_is_full():
    res = sim([make_backend(max_concurrent=1)]).run([req(1), req(2)])
    r1, r2 = res.requests
    assert r1.finish_time == pytest.approx(1.1)
    assert r2.start_time == pytest.approx(1.1)            # waited for the slot
    assert r2.finish_time == pytest.approx(2.2)


def test_rate_limiter_rejects_excess():
    res = sim([make_backend()],
              limiter_factory=lambda c: TokenBucket(c, rate=0.001, capacity=1)
              ).run([req(1), req(2), req(3)])
    assert [r.status for r in res.requests] == [Status.DONE, Status.REJECTED, Status.REJECTED]
    assert len(res.rate_limited) == 2 and not res.lost


def test_leaky_bucket_delays_entry_into_the_system():
    res = sim([make_backend()],
              limiter_factory=lambda c: LeakyBucket(c, rate=1.0, capacity=5)
              ).run([req(1), req(2), req(3)])
    starts = [r.start_time for r in res.requests]
    assert starts == pytest.approx([0.0, 1.0, 2.0])       # released one per second
    assert res.requests[2].latency == pytest.approx(2.0 + 1.1)   # latency includes the shaping delay


def test_admission_sheds_when_queue_full():
    b = make_backend(max_concurrent=1)
    res = sim([b], max_queue=1).run([req(1, 0.0), req(2, 0.1), req(3, 0.2)])
    r1, r2, r3 = res.requests
    assert r1.status == Status.DONE and r2.status == Status.DONE
    assert r3.status == Status.REJECTED and res.shed == [r3]


def test_crash_detected_and_request_rerouted():
    b1, b2 = make_backend("b1"), make_backend("b2")
    res = sim([b1, b2], monitor_args=(1.0, 2),
              faults=[(0.5, "crash", "b1")]).run([req(1)])
    r = res.requests[0]
    assert res.health_log[0] == (2.0, "b1", "down")       # probes at 1.0 and 2.0 both miss
    assert r.status == Status.DONE and r.attempts == 2 and r.backend_id == "b2"
    assert r.finish_time == pytest.approx(2.0 + 1.1)      # restarted at detection time
    assert res.requeued == 1 and not res.lost


def test_stale_finish_event_is_ignored_after_restart():
    b = make_backend("b1")
    res = sim([b], faults=[(0.2, "crash", "b1"), (0.5, "restart", "b1")]).run([req(1)])
    r = res.requests[0]
    # The first attempt's finish event (t=1.1) must NOT complete the second attempt.
    # Restarted at 0.5 with an empty server: swap 2.0 + service 1.1 -> finishes at 3.6.
    assert r.attempts == 2 and r.finish_time == pytest.approx(3.6)


def test_simulation_is_deterministic():
    def once():
        backends = [make_backend("b1", 6), make_backend("b2", 6)]
        reqs = generate(steady_profiles(rate=1.0), 60, seed=7)
        res = sim(backends, monitor_args=(1.0, 3),
                  faults=[(20.0, "crash", "b1"), (40.0, "restart", "b1")]).run(reqs)
        return [(r.id, r.status, r.finish_time) for r in res.requests]
    assert once() == once()


def test_conservation_every_request_ends_in_a_final_state():
    backends = [make_backend("b1", 3), make_backend("b2", 3)]
    reqs = generate(steady_profiles(rate=2.0), 60, seed=3)            # overloaded on purpose
    res = sim(backends, max_queue=10,
              limiter_factory=lambda c: TokenBucket(c, rate=1.5, capacity=5),
              monitor_args=(1.0, 3),
              faults=[(15.0, "crash", "b1"), (35.0, "restart", "b1")]).run(reqs)
    assert not res.lost
    assert len(res.done) + len(res.rate_limited) + len(res.shed) + len(res.failed) == len(reqs)