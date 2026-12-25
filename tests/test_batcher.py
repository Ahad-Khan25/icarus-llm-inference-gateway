from gateway.backends.mock_backend import MockBackend
from gateway.balancer.adapter_affinity import AdapterAffinity
from gateway.models import BackendSpec, Request
from gateway.scheduler.batcher import AdapterBatcher
from gateway.scheduler.priority_queue import RequestQueue


def backend(id, adapter=None, max_concurrent=4):
    spec = BackendSpec(id, max_concurrent, base_latency=0.1, per_token_latency=0.01, swap_cost=2.0)
    return MockBackend(spec, initial_adapter=adapter)


def req(id, adapter, arrival):
    return Request(id=id, client_id="c", arrival_time=arrival, adapter=adapter,
                   prompt_tokens=10, output_tokens=10)


def setup(requests):
    q = RequestQueue()
    for r in requests:
        q.push(r)
    return q


def test_serves_head_when_no_swap_needed():
    b = backend("b1", "a")
    q = setup([req(1, "a", 0.0), req(2, "b", 1.0)])
    r, chosen = AdapterBatcher().pick(q, [b], AdapterAffinity())
    assert r.id == 1 and chosen is b


def test_bypasses_head_to_avoid_a_swap():
    b = backend("b1", "a")
    q = setup([req(1, "b", 0.0), req(2, "a", 1.0)])      # head needs a swap, #2 is warm
    r, chosen = AdapterBatcher(window=5, slack=10.0).pick(q, [b], AdapterAffinity())
    assert r.id == 2 and not chosen.needs_swap(r)
    assert len(q) == 2                                   # pick() never modifies the queue


def test_slack_limits_how_far_a_request_may_jump():
    b = backend("b1", "a")
    q = setup([req(1, "b", 0.0), req(2, "a", 50.0)])     # candidate is 50s behind the head
    r, _ = AdapterBatcher(window=5, slack=10.0).pick(q, [b], AdapterAffinity())
    assert r.id == 1                                     # too far behind: head goes, with a swap


def test_window_limits_how_deep_we_look():
    b = backend("b1", "a")
    q = setup([req(1, "b", 0.0), req(2, "b", 0.1), req(3, "b", 0.2), req(4, "a", 0.3)])
    assert AdapterBatcher(window=3, slack=10.0).pick(q, [b], AdapterAffinity())[0].id == 1
    assert AdapterBatcher(window=4, slack=10.0).pick(q, [b], AdapterAffinity())[0].id == 4


def test_window_one_disables_batching():
    b = backend("b1", "a")
    q = setup([req(1, "b", 0.0), req(2, "a", 0.1)])
    assert AdapterBatcher(window=1).pick(q, [b], AdapterAffinity())[0].id == 1


def test_none_when_empty_or_no_capacity():
    b = backend("b1", "a", max_concurrent=1)
    assert AdapterBatcher().pick(RequestQueue(), [b], AdapterAffinity()) is None
    b.start(req(99, "a", 0.0), 0.0)                      # backend now full
    q = setup([req(1, "a", 0.0)])
    assert AdapterBatcher().pick(q, [b], AdapterAffinity()) is None