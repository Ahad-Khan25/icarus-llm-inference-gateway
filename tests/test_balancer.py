from gateway.backends.mock_backend import MockBackend
from gateway.balancer.adapter_affinity import AdapterAffinity
from gateway.balancer.least_loaded import LeastLoaded
from gateway.balancer.round_robin import RandomChoice, RoundRobin
from gateway.models import BackendSpec, Request


def backend(id, max_concurrent=10, adapter=None):
    spec = BackendSpec(id, max_concurrent, base_latency=0.1, per_token_latency=0.01, swap_cost=2.0)
    return MockBackend(spec, initial_adapter=adapter)


def req(id=1, adapter="a"):
    return Request(id=id, client_id="c", arrival_time=0.0, adapter=adapter,
                   prompt_tokens=10, output_tokens=100)


def fill(b, n, start_id=100):
    for i in range(n):
        b.start(req(id=start_id + i, adapter=b.loaded_adapter or "a"), 0.0)


def test_returns_none_when_no_capacity():
    b1, b2 = backend("b1", 1, "a"), backend("b2", 1, "a")
    fill(b1, 1, 100)
    fill(b2, 1, 200)
    for bal in (RoundRobin(), RandomChoice(), LeastLoaded(), AdapterAffinity()):
        assert bal.select(req(), [b1, b2]) is None


def test_unhealthy_backends_are_skipped():
    b1, b2 = backend("b1"), backend("b2")
    b1.fail()
    for bal in (RoundRobin(), RandomChoice(), LeastLoaded(), AdapterAffinity()):
        assert bal.select(req(), [b1, b2]).id == "b2"


def test_round_robin_cycles():
    bs = [backend("b1"), backend("b2"), backend("b3")]
    rr = RoundRobin()
    assert [rr.select(req(), bs).id for _ in range(6)] == ["b1", "b2", "b3"] * 2


def test_random_is_seeded():
    bs = [backend("b1"), backend("b2"), backend("b3")]
    r1, r2 = RandomChoice(seed=5), RandomChoice(seed=5)
    assert [r1.select(req(), bs).id for _ in range(20)] == [r2.select(req(), bs).id for _ in range(20)]


def test_least_loaded_uses_fraction_not_count():
    small = backend("small", max_concurrent=2)
    big = backend("big", max_concurrent=10)
    fill(small, 1)                       # 1/2 = 0.5 load
    fill(big, 2)                         # 2/10 = 0.2 load: more requests, but less loaded
    assert LeastLoaded().select(req(), [small, big]).id == "big"


def test_affinity_prefers_warm_backend():
    cold, warm = backend("cold", adapter="b"), backend("warm", adapter="a")
    assert AdapterAffinity().select(req(adapter="a"), [cold, warm]).id == "warm"


def test_affinity_load_weight_can_override_warmth():
    cold, warm = backend("cold", adapter="b"), backend("warm", adapter="a")
    fill(warm, 9)                        # warm backend is 90% loaded
    assert AdapterAffinity(load_weight=1.0).select(req(adapter="a"), [cold, warm]).id == "warm"
    assert AdapterAffinity(load_weight=3.0).select(req(adapter="a"), [cold, warm]).id == "cold"