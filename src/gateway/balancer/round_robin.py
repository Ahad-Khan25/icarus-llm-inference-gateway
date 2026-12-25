import random

from gateway.balancer.base import Balancer


class RoundRobin(Balancer):
    name = "round_robin"

    def __init__(self):
        self._turn = 0

    def _choose(self, request, eligible):
        b = eligible[self._turn % len(eligible)]
        self._turn += 1
        return b


class RandomChoice(Balancer):
    name = "random"

    def __init__(self, seed: int = 0):
        self._rng = random.Random(seed)       # seeded, so benchmarks stay reproducible

    def _choose(self, request, eligible):
        return self._rng.choice(eligible)