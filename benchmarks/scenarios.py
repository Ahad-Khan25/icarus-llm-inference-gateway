from dataclasses import dataclass

from gateway.backends.mock_backend import MockBackend
from gateway.balancer.adapter_affinity import AdapterAffinity
from gateway.balancer.least_loaded import LeastLoaded
from gateway.balancer.round_robin import RoundRobin
from gateway.clock import SimClock
from gateway.health import HealthMonitor
from gateway.models import BackendSpec, Priority
from gateway.ratelimit.token_bucket import TokenBucket
from gateway.scheduler.admission import AdmissionController
from gateway.scheduler.batcher import AdapterBatcher
from gateway.scheduler.priority_queue import RequestQueue
from gateway.simulator import Simulator
from workloads.generator import ADAPTERS, ClientProfile, steady_profiles

DURATION = 300.0


def make_backends() -> list[MockBackend]:
    specs = [
        BackendSpec("big",   max_concurrent=10, base_latency=0.2, per_token_latency=0.008, swap_cost=2.0),
        BackendSpec("mid",   max_concurrent=8,  base_latency=0.2, per_token_latency=0.010, swap_cost=2.0),
        BackendSpec("small", max_concurrent=6,  base_latency=0.3, per_token_latency=0.014, swap_cost=2.0),
    ]
    return [MockBackend(s) for s in specs]


# ---------------------------------------------------------------- scenarios

@dataclass(frozen=True)
class Scenario:
    name: str
    profiles: tuple[ClientProfile, ...]
    faults: tuple[tuple[float, str, str], ...] = ()
    description: str = ""


def _abuser() -> ClientProfile:
    return ClientProfile("abuser", rate=20.0, adapters=("general",), priority_weights=(0.0, 0.0, 1.0))


def _specialists(rate: float) -> tuple[ClientProfile, ...]:
    """Each client mostly asks for ITS OWN adapter: lots of adapter diversity."""
    out = []
    for i, own in enumerate(ADAPTERS * 2):                       # 8 clients over 4 adapters
        weights = tuple(7.0 if a == own else 1.0 for a in ADAPTERS)
        out.append(ClientProfile(f"client{i}", rate, ADAPTERS, weights))
    return tuple(out)


CRASH = ((100.0, "crash", "big"), (160.0, "restart", "big"))

SCENARIOS = [
    Scenario("steady", tuple(steady_profiles(rate=1.0)),
             description="5 clients, 5 req/s: comfortable load"),
    Scenario("spike", tuple(steady_profiles(rate=1.0, bursts=((100.0, 130.0, 5.0),))),
             description="5x traffic burst for 30 s"),
    Scenario("overload", tuple(steady_profiles(rate=2.0)),
             description="10 req/s sustained: more than the backends can serve"),
    Scenario("abusive", tuple(steady_profiles(rate=1.0)) + (_abuser(),),
             description="5 normal clients + one client sending 20 req/s"),
    Scenario("failure", tuple(steady_profiles(rate=1.0)), faults=CRASH,
             description="largest backend crashes at t=100 s, restarts at t=160 s"),
    Scenario("adapter-mix", _specialists(rate=0.75),
             description="8 specialist clients: heavy adapter diversity"),
]


# ----------------------------------------------------------------- policies

@dataclass(frozen=True)
class Policy:
    """Which parts of the gateway are switched on. All off = the naive baseline."""
    name: str
    balancer: str = "affinity"        # "round_robin" | "least_loaded" | "affinity"
    limiter: bool = True              # per-client token bucket
    bounded_queue: bool = True        # admission control
    aging: bool = True                # priority queue with aging (False = plain FIFO)
    penalties: tuple[float, float, float] | None = None   # NEW: (HIGH, NORMAL, LOW) head-start in seconds; None = queue default
    batching: bool = True             # adapter-aware batcher
    monitor: bool = True              # heartbeat health monitor


NAIVE = Policy("naive", balancer="round_robin", limiter=False, bounded_queue=False,
               aging=False, batching=False, monitor=False)

# NEW: aging penalties (HIGH, NORMAL, LOW) in seconds, chosen with benchmarks/aging_experiment.py.
# Rule of thumb from that experiment: the largest penalty should be about the response-time
# target (10 s). Much larger and LOW requests are held back although the queue is short.
FULL = Policy("full", penalties=(0.0, 3.0, 10.0))

LIMIT_RATE, LIMIT_BURST = 4.0, 20.0      # per client: sustained req/s, burst size
MAX_QUEUE = 50
FIFO = {Priority.HIGH: 0.0, Priority.NORMAL: 0.0, Priority.LOW: 0.0}


def build_simulator(policy: Policy, scenario: Scenario) -> Simulator:
    clock = SimClock()                                            # one clock for everything
    backends = make_backends()
    balancer = {"round_robin": RoundRobin, "least_loaded": LeastLoaded,
                "affinity": lambda: AdapterAffinity(1.0)}[policy.balancer]()
    if not policy.aging:                                          # NEW block: choose the queue's penalties
        penalties = FIFO
    elif policy.penalties is not None:
        penalties = dict(zip((Priority.HIGH, Priority.NORMAL, Priority.LOW), policy.penalties))
    else:
        penalties = None                                          # the queue's built-in defaults
    queue = RequestQueue(penalties)
    admission = AdmissionController(queue, MAX_QUEUE if policy.bounded_queue else 10 ** 9)
    batcher = AdapterBatcher(window=20, slack=5.0) if policy.batching else AdapterBatcher(window=1)
    limiter = TokenBucket(clock, LIMIT_RATE, LIMIT_BURST) if policy.limiter else None
    monitor = HealthMonitor(backends, interval=1.0, fail_threshold=3, recover_threshold=2) if policy.monitor else None
    return Simulator(clock, backends, balancer, admission, batcher, limiter, monitor, list(scenario.faults))