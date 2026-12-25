from gateway.balancer.base import Balancer


class LeastLoaded(Balancer):
    name = "least_loaded"

    def _choose(self, request, eligible):
        # load is a FRACTION of capacity, so big and small backends compare fairly
        return min(eligible, key=lambda b: (b.load, b.id))