from benchmarks.scenarios import FULL, NAIVE, SCENARIOS, build_simulator
from gateway.balancer.adapter_affinity import AdapterAffinity
from gateway.balancer.round_robin import RoundRobin
from gateway.models import Priority


def test_naive_policy_switches_everything_off():
    sim = build_simulator(NAIVE, SCENARIOS[0])
    assert isinstance(sim.balancer, RoundRobin)
    assert sim.limiter is None and sim.monitor is None
    assert sim.admission.max_queue >= 10 ** 9                      # effectively unbounded
    assert set(sim.queue.penalties.values()) == {0.0}              # plain FIFO
    assert sim.batcher.window == 1


def test_full_policy_switches_everything_on():
    sim = build_simulator(FULL, SCENARIOS[0])
    assert isinstance(sim.balancer, AdapterAffinity)
    assert sim.limiter is not None and sim.monitor is not None
    assert sim.admission.max_queue == 50 and sim.batcher.window > 1
    assert sim.queue.penalties[Priority.HIGH] == 0.0
    assert sim.queue.penalties[Priority.NORMAL] == 3.0
    assert sim.queue.penalties[Priority.LOW] == 10.0


def test_scenario_faults_reach_the_simulator():
    failure = next(s for s in SCENARIOS if s.name == "failure")
    sim = build_simulator(FULL, failure)
    assert (100.0, "crash", "big") in sim.faults and (160.0, "restart", "big") in sim.faults