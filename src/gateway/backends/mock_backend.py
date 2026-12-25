from gateway.models import BackendSpec, Request, Status


class MockBackend:
    """Live state of one simulated backend. The BackendSpec (static config)
    lives in models.py; everything that CHANGES during a run lives here.

    Two separate notions of 'down':
      crashed = ground truth (the process is really dead)
      healthy = the GATEWAY'S BELIEF (what the balancer acts on)
    They differ until the health monitor notices the crash."""

    def __init__(self, spec: BackendSpec, initial_adapter: str | None = None):
        self.spec = spec
        self.loaded_adapter = initial_adapter     # adapter currently in memory
        self.in_flight: dict[int, Request] = {}   # request id -> request
        self.healthy = True                       # gateway's belief
        self.crashed = False                      # ground truth

        # Counters for benchmarks (Module 8)
        self.completed = 0
        self.swaps = 0
        self.busy_time = 0.0    # total service seconds handed out

    @property
    def id(self) -> str:
        return self.spec.id

    @property
    def load(self) -> float:
        """Fraction of capacity in use, 0.0 to 1.0. The balancer reads this."""
        return len(self.in_flight) / self.spec.max_concurrent

    def has_capacity(self) -> bool:
        return self.healthy and len(self.in_flight) < self.spec.max_concurrent

    def needs_swap(self, request: Request) -> bool:
        return self.loaded_adapter != request.adapter

    def service_time(self, request: Request) -> float:
        """Pure calculation: changes no state, so balancers can call it to
        compare backends before committing to one."""
        t = self.spec.base_latency + self.spec.per_token_latency * request.output_tokens
        if self.needs_swap(request):
            t += self.spec.swap_cost
        return t

    def start(self, request: Request, now: float) -> float:
        """Begin serving. Returns the simulated time at which it will finish."""
        if not self.has_capacity():
            raise RuntimeError(f"Backend {self.id} cannot accept a request right now")

        duration = self.service_time(request)   # compute BEFORE changing the adapter
        if self.needs_swap(request):
            self.swaps += 1
            self.loaded_adapter = request.adapter

        request.status = Status.RUNNING
        request.backend_id = self.id
        request.start_time = now
        request.attempts += 1                    # NEW: lets us recognise stale finish events
        self.in_flight[request.id] = request
        self.busy_time += duration
        return now + duration

    def finish(self, request: Request, now: float) -> None:
        """Called by the simulator when the finish event fires."""
        del self.in_flight[request.id]
        request.status = Status.DONE
        request.finish_time = now
        self.completed += 1

    def _drop_in_flight(self) -> list[Request]:              # NEW (shared by fail and restart)
        lost = list(self.in_flight.values())
        for r in lost:
            r.status = Status.FAILED
        self.in_flight.clear()
        self.loaded_adapter = None               # a restarted server has nothing loaded
        return lost

    def fail(self) -> list[Request]:
        """The GATEWAY declares this backend down (belief). Returns the requests
        that were in flight so they can be re-routed."""
        self.healthy = False
        return self._drop_in_flight()

    def recover(self) -> None:
        """The GATEWAY declares this backend usable again (belief)."""
        self.healthy = True

    def crash(self) -> None:                                 # NEW
        """GROUND TRUTH: the process dies silently. The gateway does not know:
        `healthy` stays True, new requests are still accepted, and nothing ever finishes."""
        self.crashed = True

    def restart(self) -> list[Request]:                      # NEW
        """GROUND TRUTH: the process comes back empty. Requests still 'in flight'
        (crash never detected) died with the old process: return them for re-routing."""
        lost = self._drop_in_flight()
        self.crashed = False
        return lost