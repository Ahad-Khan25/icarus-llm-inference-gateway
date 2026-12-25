from abc import ABC, abstractmethod

from gateway.backends.mock_backend import MockBackend
from gateway.models import Request


class Balancer(ABC):
    name = "base"

    def select(self, request: Request, backends: list[MockBackend]) -> MockBackend | None:
        """Template method: filter once here, so subclasses only decide WHICH."""
        eligible = [b for b in backends if b.has_capacity()]
        if not eligible:
            return None
        return self._choose(request, eligible)

    @abstractmethod
    def _choose(self, request: Request, eligible: list[MockBackend]) -> MockBackend: ...