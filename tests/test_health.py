from gateway.backends.mock_backend import MockBackend
from gateway.health import HealthMonitor, requeue_orphans
from gateway.models import BackendSpec, Priority, Request, Status
from gateway.scheduler.admission import AdmissionController
from gateway.scheduler.priority_queue import RequestQueue


def backend(id="b1", max_concurrent=4, adapter="a"):
    spec = BackendSpec(id, max_concurrent, base_latency=0.1, per_token_latency=0.01, swap_cost=2.0)
    return MockBackend(spec, initial_adapter=adapter)


def req(id, arrival=0.0, priority=Priority.NORMAL):
    return Request(id=id, client_id="c", arrival_time=arrival, adapter="a",
                   prompt_tokens=10, output_tokens=10, priority=priority)


def test_attempts_increment_on_each_start():
    b, r = backend(), req(1)
    b.start(r, 0.0)
    assert r.attempts == 1
    b.fail()
    b.recover()
    b.start(r, 1.0)
    assert r.attempts == 2


def test_crash_is_silent():
    b, r = backend(), req(1)
    b.crash()
    assert b.crashed and b.healthy and b.has_capacity()      # gateway still believes it is fine
    b.start(r, 0.0)                                          # request goes into a black hole
    assert r.id in b.in_flight


def test_monitor_needs_consecutive_misses():
    b, r = backend(), req(1)
    b.start(r, 0.0)
    b.crash()
    m = HealthMonitor([b], interval=1.0, fail_threshold=3)
    assert m.probe() == [] and b.healthy
    assert m.probe() == [] and b.healthy
    orphans = m.probe()                                      # third miss: declared down
    assert not b.healthy and orphans == [r] and r.status == Status.FAILED


def test_good_probe_resets_miss_counter():
    b = backend()
    m = HealthMonitor([b], fail_threshold=3)
    b.crash(); m.probe(); m.probe()                          # 2 misses
    b.restart(); m.probe()                                   # good probe resets the count
    b.crash(); m.probe(); m.probe()                          # 2 misses again, not 4
    assert b.healthy


def test_recovery_needs_consecutive_good_probes():
    b = backend()
    m = HealthMonitor([b], fail_threshold=1, recover_threshold=2)
    b.crash()
    m.probe()
    assert not b.healthy
    b.restart()
    m.probe()
    assert not b.healthy                                     # one good probe is not enough
    m.probe()
    assert b.healthy


def test_restart_before_detection_returns_orphans():
    b, r = backend(), req(1)
    b.start(r, 0.0)
    b.crash()
    lost = b.restart()                                       # came back before the monitor noticed
    assert lost == [r] and not b.in_flight and not b.crashed and b.loaded_adapter is None


def test_requeue_resets_request_and_keeps_original_arrival():
    q = RequestQueue()
    ac = AdmissionController(q, max_queue=10)
    old, new = req(1, arrival=5.0), req(2, arrival=50.0)
    ac.offer(new)
    b = backend()
    b.start(old, 6.0)
    orphans = b.fail()
    assert requeue_orphans(orphans, ac) == []
    assert old.status == Status.QUEUED and old.backend_id is None and old.start_time is None
    assert q.peek_min() is old                               # old arrival time -> served first


def test_requeue_gives_up_after_max_attempts():
    q = RequestQueue()
    ac = AdmissionController(q, max_queue=10)
    r = req(1)
    r.attempts = 3
    assert requeue_orphans([r], ac, max_attempts=3) == [r]
    assert r.status == Status.FAILED and len(q) == 0


def test_requeue_respects_queue_bound():
    q = RequestQueue()
    ac = AdmissionController(q, max_queue=2)
    late1, late2 = req(1, arrival=100.0), req(2, arrival=101.0)
    ac.offer(late1)
    ac.offer(late2)
    orphan = req(3, arrival=1.0)
    orphan.attempts = 1
    dropped = requeue_orphans([orphan], ac)
    assert dropped == [late2] and late2.status == Status.REJECTED    # newest/worst is shed
    assert orphan.status == Status.QUEUED and len(q) == 2