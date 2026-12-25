import random

from gateway.models import Priority, Request, Status
from gateway.scheduler.admission import AdmissionController, Decision
from gateway.scheduler.priority_queue import RequestQueue


def req(id, priority=Priority.NORMAL, arrival=0.0):
    return Request(id=id, client_id="c", arrival_time=arrival, adapter="a",
                   prompt_tokens=10, output_tokens=10, priority=priority)


def drain_min(q):
    out = []
    while len(q):
        out.append(q.pop_min().id)
    return out


def test_priority_order_when_arrivals_equal():
    q = RequestQueue()
    q.push(req(1, Priority.LOW))
    q.push(req(2, Priority.NORMAL))
    q.push(req(3, Priority.HIGH))
    assert drain_min(q) == [3, 2, 1]


def test_fifo_within_same_priority():
    q = RequestQueue()
    for i, t in enumerate([1.0, 2.0, 3.0]):
        q.push(req(i, arrival=t))
    assert drain_min(q) == [0, 1, 2]


def test_aging_low_overtakes_late_high():
    q = RequestQueue()                                    # LOW penalty 20s
    q.push(req(1, Priority.LOW, arrival=0.0))             # key 20
    q.push(req(2, Priority.HIGH, arrival=10.0))           # key 10  -> still goes first
    q.push(req(3, Priority.HIGH, arrival=25.0))           # key 25  -> LOW has aged past it
    assert drain_min(q) == [2, 1, 3]


def test_strict_priority_starves_low():
    q = RequestQueue(penalties={Priority.HIGH: 0.0, Priority.NORMAL: 1e9, Priority.LOW: 2e9})
    q.push(req(1, Priority.LOW, arrival=0.0))
    q.push(req(2, Priority.HIGH, arrival=1000.0))
    assert drain_min(q) == [2, 1]                         # HIGH always wins, however late


def test_pop_max_returns_least_urgent():
    q = RequestQueue()
    q.push(req(1, Priority.HIGH))
    q.push(req(2, Priority.LOW))
    q.push(req(3, Priority.NORMAL))
    assert q.peek_max().id == 2
    assert q.pop_max().id == 2
    assert len(q) == 2


def test_matches_sorted_reference_with_mixed_pops_and_compaction():
    rng = random.Random(1)
    q = RequestQueue()
    reqs = [req(i, rng.choice(list(Priority)), arrival=rng.uniform(0, 100)) for i in range(1000)]
    for r in reqs:
        q.push(r)
    expected = [r.id for r in sorted(reqs, key=lambda r: (q.key(r), r.id))]   # id == push order == seq

    low = [q.pop_min().id for _ in range(600)]            # many dead entries pile up in _max -> compaction
    high = [q.pop_max().id for _ in range(300)]
    rest = drain_min(q)
    assert low == expected[:600]
    assert high == expected[::-1][:300]
    assert rest == expected[600:700]
    assert len(q) == 0 and q.pop_min() is None and q.pop_max() is None


def test_admission_admits_until_full():
    ac = AdmissionController(RequestQueue(), max_queue=2)
    r1, r2 = req(1), req(2)
    assert ac.offer(r1) == (Decision.ADMITTED, None)
    assert ac.offer(r2) == (Decision.ADMITTED, None)
    assert r1.status == Status.QUEUED and len(ac.queue) == 2


def test_admission_rejects_less_urgent_when_full():
    ac = AdmissionController(RequestQueue(), max_queue=1)
    ac.offer(req(1, Priority.HIGH))
    low = req(2, Priority.LOW)
    assert ac.offer(low) == (Decision.REJECTED, None)
    assert low.status == Status.REJECTED and len(ac.queue) == 1


def test_admission_evicts_worst_for_more_urgent_request():
    ac = AdmissionController(RequestQueue(), max_queue=2)
    low, normal = req(1, Priority.LOW), req(2, Priority.NORMAL)
    ac.offer(low)
    ac.offer(normal)
    high = req(3, Priority.HIGH)
    decision, evicted = ac.offer(high)
    assert decision == Decision.ADMITTED_EVICTING and evicted is low
    assert low.status == Status.REJECTED and high.status == Status.QUEUED
    assert len(ac.queue) == 2                             # bound still holds
    assert drain_min(ac.queue) == [3, 2]


def test_queue_bound_invariant_under_random_load():
    rng = random.Random(2)
    ac = AdmissionController(RequestQueue(), max_queue=10)
    for i in range(500):
        ac.offer(req(i, rng.choice(list(Priority)), arrival=i * 0.1))
        assert len(ac.queue) <= 10
        if rng.random() < 0.3:
            ac.queue.pop_min()

def test_smallest_does_not_disturb_queue():
    q = RequestQueue()
    for i in range(6):
        q.push(req(i, arrival=1.0))                      # equal keys: order is by push (FIFO)
    assert [r.id for r in q.smallest(3)] == [0, 1, 2]
    assert [r.id for r in q.smallest(100)] == [0, 1, 2, 3, 4, 5]
    assert len(q) == 6
    assert drain_min(q) == [0, 1, 2, 3, 4, 5]            # ties still FIFO after peeking


def test_remove_from_the_middle():
    q = RequestQueue()
    reqs = [req(i, arrival=float(i)) for i in range(5)]
    for r in reqs:
        q.push(r)
    assert q.remove(reqs[2]) is True
    assert q.remove(reqs[2]) is False                    # already gone
    assert len(q) == 4
    assert drain_min(q) == [0, 1, 3, 4]