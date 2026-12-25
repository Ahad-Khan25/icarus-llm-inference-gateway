import math

import pytest

from gateway.backends.mock_backend import MockBackend
from gateway.balancer.least_loaded import LeastLoaded
from gateway.clock import SimClock
from gateway.metrics import jain_index, max_min_shares, percentile, summarize
from gateway.models import BackendSpec, Request
from gateway.scheduler.admission import AdmissionController
from gateway.scheduler.priority_queue import RequestQueue
from gateway.simulator import Simulator


def run_sim(requests, max_concurrent=1):
    spec = BackendSpec("b1", max_concurrent, base_latency=0.1, per_token_latency=0.01, swap_cost=2.0)
    backend = MockBackend(spec, initial_adapter="a")            # warm: a 100-token request takes 1.1s
    sim = Simulator(SimClock(), [backend], LeastLoaded(), AdmissionController(RequestQueue(), 50))
    return sim.run(requests)


def req(id, client="c", arrival=0.0):
    return Request(id=id, client_id=client, arrival_time=arrival, adapter="a",
                   prompt_tokens=10, output_tokens=100)


def test_percentile():
    xs = list(range(1, 101))
    assert percentile(xs, 0.50) == 50 and percentile(xs, 0.95) == 95 and percentile(xs, 1.0) == 100
    assert math.isnan(percentile([], 0.5))


def test_jain_index_extremes():
    assert jain_index([3, 3, 3, 3]) == pytest.approx(1.0)
    assert jain_index([1, 0, 0, 0]) == pytest.approx(0.25)       # one party gets everything: 1/n
    assert jain_index([0, 0]) == 1.0


def test_max_min_shares_water_filling():
    demands = {"a": 1.0, "b": 1.0, "c": 20.0}
    assert max_min_shares(demands, 8.0) == pytest.approx({"a": 1.0, "b": 1.0, "c": 6.0})
    assert max_min_shares(demands, 2.0) == pytest.approx({"a": 2 / 3, "b": 2 / 3, "c": 2 / 3})
    assert max_min_shares(demands, 100.0) == pytest.approx(demands)          # everyone satisfied
    assert sum(max_min_shares(demands, 8.0).values()) <= 8.0 + 1e-9


def test_summarize_counts_only_the_workload_window_and_slo():
    res = run_sim([req(1), req(2), req(3)])                      # finish at 1.1, 2.2, 3.3
    m = summarize(res, duration=2.5, slo=2.0)
    assert m.goodput == pytest.approx(2 / 2.5)                   # the 3.3s completion is outside the window
    assert m.on_time == pytest.approx(1 / 3)                     # only the 1.1s request is within the SLO
    assert m.p50 == pytest.approx(2.2) and m.worst == pytest.approx(3.3)
    assert m.utilization == pytest.approx(1.0) and m.swap_share == 0.0 and m.lost == 0


def test_summarize_excludes_the_abuser_from_victim_stats():
    res = run_sim([req(1, "good"), req(2, "abuser", 0.0), req(3, "abuser", 0.0)])
    m = summarize(res, duration=10.0, slo=1.5)
    # only the first request (the good client's) finishes within 1.5s, and it is the only one that counts
    assert m.on_time == pytest.approx(1.0)
    assert m.worst == pytest.approx(1.1)