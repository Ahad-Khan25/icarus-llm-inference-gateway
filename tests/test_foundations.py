import pytest
from gateway.models import Request, Priority, Status
from gateway.clock import SimClock


def test_request_latency_and_wait():
    r = Request(id=1, client_id="a", arrival_time=10.0, adapter="legal",
                prompt_tokens=50, output_tokens=100)
    assert r.latency is None and r.wait_time is None
    r.start_time = 12.0
    r.finish_time = 15.5
    assert r.wait_time == 2.0
    assert r.latency == 5.5
    assert r.status == Status.PENDING


def test_priority_ordering():
    assert Priority.HIGH < Priority.NORMAL < Priority.LOW


def test_simclock_advances_and_rejects_going_back():
    c = SimClock()
    assert c.now() == 0.0
    c.advance_to(5.0)
    assert c.now() == 5.0
    with pytest.raises(ValueError):
        c.advance_to(3.0)