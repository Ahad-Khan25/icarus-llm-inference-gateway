import pytest
from gateway.models import BackendSpec, Request, Status
from gateway.backends.mock_backend import MockBackend


def make_backend(max_concurrent=2, initial="a"):
    spec = BackendSpec(id="b1", max_concurrent=max_concurrent,
                       base_latency=0.1, per_token_latency=0.01, swap_cost=2.0)
    return MockBackend(spec, initial_adapter=initial)


def make_req(id=1, adapter="a", out=100, arrival=0.0):
    return Request(id=id, client_id="c", arrival_time=arrival,
                   adapter=adapter, prompt_tokens=10, output_tokens=out)


def test_service_time_warm_swap_and_cold():
    assert make_backend(initial="a").service_time(make_req(adapter="a")) == pytest.approx(1.1)
    assert make_backend(initial="a").service_time(make_req(adapter="b")) == pytest.approx(3.1)
    assert make_backend(initial=None).service_time(make_req(adapter="a")) == pytest.approx(3.1)


def test_start_and_finish_lifecycle():
    b, r = make_backend(), make_req()
    finish_at = b.start(r, now=5.0)
    assert finish_at == pytest.approx(6.1)
    assert r.status == Status.RUNNING and r.start_time == 5.0 and r.backend_id == "b1"
    b.finish(r, finish_at)
    assert r.status == Status.DONE
    assert r.latency == pytest.approx(6.1)    # arrival 0.0 -> finish 6.1
    assert b.completed == 1 and len(b.in_flight) == 0


def test_capacity_limit_and_load():
    b = make_backend(max_concurrent=2)
    b.start(make_req(id=1), 0.0)
    assert b.load == 0.5 and b.has_capacity()
    b.start(make_req(id=2), 0.0)
    assert b.load == 1.0 and not b.has_capacity()
    with pytest.raises(RuntimeError):
        b.start(make_req(id=3), 0.0)


def test_adapter_swap_is_counted():
    b = make_backend(initial="a")
    b.start(make_req(adapter="b"), 0.0)
    assert b.swaps == 1 and b.loaded_adapter == "b"


def test_failure_and_recovery():
    b = make_backend()
    b.start(make_req(id=1), 0.0)
    b.start(make_req(id=2), 0.0)
    lost = b.fail()
    assert len(lost) == 2 and all(r.status == Status.FAILED for r in lost)
    assert not b.healthy and not b.has_capacity() and b.loaded_adapter is None
    with pytest.raises(RuntimeError):
        b.start(make_req(id=3), 1.0)
    b.recover()
    assert b.healthy and b.has_capacity()