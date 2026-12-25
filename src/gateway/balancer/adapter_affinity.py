from gateway.balancer.base import Balancer


class AdapterAffinity(Balancer):
    """Pick the backend with the lowest estimated cost:
    cost = service_time (includes swap penalty and backend speed) + load_weight * load."""

    def __init__(self, load_weight: float = 1.0):
        self.load_weight = load_weight
        self.name = f"affinity(w={load_weight:g})"

    def _choose(self, request, eligible):
        return min(eligible,
                   key=lambda b: (b.service_time(request) + self.load_weight * b.load, b.id))