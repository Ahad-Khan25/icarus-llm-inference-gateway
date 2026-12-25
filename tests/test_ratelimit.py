import pytest

from gateway.clock import SimClock
from gateway.ratelimit.leaky_bucket import LeakyBucket
from gateway.ratelimit.sliding_window import SlidingWindowCounter, SlidingWindowLog
from gateway.ratelimit.token_bucket import TokenBucket


def burst(limiter, n, client="a"):
    return [limiter.admit(client) for _ in range(n)]


def test_token_bucket_burst_then_refill():
    c = SimClock()
    tb = TokenBucket(c, rate=2.0, capacity=5)
    assert burst(tb, 6) == [0.0] * 5 + [None]       # burst of 5 allowed, 6th rejected
    c.advance_to(0.5)                               # 0.5s x 2/s = exactly 1 token back
    assert burst(tb, 2) == [0.0, None]
    c.advance_to(1.0)
    assert tb.admit("a") == 0.0


def test_token_bucket_never_exceeds_capacity():
    c = SimClock()
    tb = TokenBucket(c, rate=2.0, capacity=5)
    burst(tb, 5)
    c.advance_to(1000.0)                            # idle for a very long time
    assert burst(tb, 20).count(0.0) == 5            # still capped at capacity


def test_leaky_bucket_spaces_requests():
    c = SimClock()
    lb = LeakyBucket(c, rate=2.0, capacity=3)
    delays = burst(lb, 5)
    assert delays[:4] == pytest.approx([0.0, 0.5, 1.0, 1.5])
    assert delays[4] is None                        # queue full
    c.advance_to(10.0)
    assert lb.admit("a") == 0.0                     # queue drained


def test_leaky_bucket_rejection_does_not_consume_slot():
    c = SimClock()
    lb = LeakyBucket(c, rate=2.0, capacity=3)
    burst(lb, 5)                                    # 4 accepted, 1 rejected
    c.advance_to(1.5)
    assert lb.admit("a") == pytest.approx(0.5)      # would be 1.0 if the reject took a slot


def test_window_log_limit_and_expiry():
    c = SimClock()
    wl = SlidingWindowLog(c, limit=3, window=10.0)
    assert burst(wl, 4) == [0.0, 0.0, 0.0, None]
    c.advance_to(9.9)
    assert wl.admit("a") is None
    c.advance_to(10.0)                              # the t=0 entries just left the window
    assert wl.admit("a") == 0.0


def test_window_counter_weighted_previous_window():
    c = SimClock()
    wc = SlidingWindowCounter(c, limit=10, window=10.0)
    assert burst(wc, 11).count(0.0) == 10
    c.advance_to(15.0)                              # halfway: previous window counts 50%
    assert burst(wc, 20).count(0.0) == 5


def test_window_counter_gap_resets():
    c = SimClock()
    wc = SlidingWindowCounter(c, limit=10, window=10.0)
    burst(wc, 10)
    c.advance_to(35.0)                              # 3 windows later: nothing remembered
    assert burst(wc, 20).count(0.0) == 10


FACTORIES = {
    "token": lambda c: TokenBucket(c, rate=2.0, capacity=5),
    "leaky": lambda c: LeakyBucket(c, rate=2.0, capacity=3),
    "window_log": lambda c: SlidingWindowLog(c, limit=5, window=10.0),
    "window_counter": lambda c: SlidingWindowCounter(c, limit=5, window=10.0),
}


@pytest.mark.parametrize("name", FACTORIES)
def test_clients_are_isolated(name):
    limiter = FACTORIES[name](SimClock())
    burst(limiter, 50, client="abuser")             # abuser exhausts its own budget
    assert limiter.admit("normal") is not None      # another client is unaffected