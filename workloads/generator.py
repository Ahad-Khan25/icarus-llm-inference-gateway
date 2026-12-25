import math
import random
from collections import Counter
from dataclasses import dataclass

from gateway.models import Priority, Request


@dataclass(frozen=True)
class ClientProfile:
    client_id: str
    rate: float                                   # average requests per second
    adapters: tuple[str, ...]                     # adapters this client asks for
    adapter_weights: tuple[float, ...] | None = None   # None = uniform
    priority_weights: tuple[float, float, float] = (0.1, 0.7, 0.2)  # HIGH, NORMAL, LOW
    mean_prompt_tokens: int = 200
    mean_output_tokens: int = 150
    bursts: tuple[tuple[float, float, float], ...] = ()  # (start, end, multiplier)


def _multiplier(t: float, bursts) -> float:
    m = 1.0
    for start, end, mult in bursts:
        if start <= t < end:
            m = mult
    return m


def _arrivals(profile: ClientProfile, duration: float, rng: random.Random):
    """Non-homogeneous Poisson process via thinning."""
    peak = max([1.0] + [b[2] for b in profile.bursts])
    t = 0.0
    while True:
        t += rng.expovariate(profile.rate * peak)     # candidate at peak rate
        if t >= duration:
            return
        if rng.random() < _multiplier(t, profile.bursts) / peak:   # keep or drop
            yield t


def _tokens(rng: random.Random, mean: int, sigma: float = 0.6) -> int:
    """Lognormal: most prompts are short, a few are very long (heavy tail),
    like real LLM traffic. mu is chosen so the average comes out near `mean`."""
    mu = math.log(mean) - sigma ** 2 / 2
    return max(1, int(rng.lognormvariate(mu, sigma)))


def generate(profiles: list[ClientProfile], duration: float, seed: int = 0) -> list[Request]:
    drafts = []
    for p in profiles:
        rng = random.Random(f"{seed}-{p.client_id}")      # independent stream per client
        for t in _arrivals(p, duration, rng):
            adapter = rng.choices(p.adapters, weights=p.adapter_weights)[0]
            priority = rng.choices(list(Priority), weights=p.priority_weights)[0]
            drafts.append((t, p.client_id, adapter, priority,
                           _tokens(rng, p.mean_prompt_tokens),
                           _tokens(rng, p.mean_output_tokens)))
    drafts.sort()                                          # global arrival order
    return [Request(id=i, client_id=c, arrival_time=t, adapter=a, priority=pr,
                    prompt_tokens=pt, output_tokens=ot)
            for i, (t, c, a, pr, pt, ot) in enumerate(drafts)]


# ---------- Scenario presets (the full matrix comes in Module 8) ----------

ADAPTERS = ("legal", "medical", "code", "general")
ADAPTER_WEIGHTS = (1, 1, 2, 3)     # "general" is the most popular


def steady_profiles(n_clients: int = 5, rate: float = 2.0, bursts=()) -> list[ClientProfile]:
    return [ClientProfile(f"client{i}", rate, ADAPTERS, ADAPTER_WEIGHTS, bursts=bursts)
            for i in range(n_clients)]


def spike_profiles() -> list[ClientProfile]:
    return steady_profiles(bursts=((60.0, 90.0, 5.0),))   # 5x traffic from t=60 to t=90


def abusive_profiles() -> list[ClientProfile]:
    abuser = ClientProfile("abuser", rate=20.0, adapters=("general",),
                           priority_weights=(0.0, 0.0, 1.0))
    return steady_profiles() + [abuser]


def summarize(requests: list[Request], duration: float) -> None:
    print(f"Total requests: {len(requests)} over {duration:.0f}s "
          f"({len(requests) / duration:.1f}/s overall)")
    print("Per client (count, req/s):")
    for client, n in sorted(Counter(r.client_id for r in requests).items()):
        print(f"  {client:<10} {n:>6}  {n / duration:6.2f}/s")
    print("By priority:", dict(Counter(r.priority.name for r in requests)))
    print("By adapter: ", dict(Counter(r.adapter for r in requests)))
    mean_out = sum(r.output_tokens for r in requests) / len(requests)
    print(f"Mean output tokens: {mean_out:.0f}")


if __name__ == "__main__":
    duration = 60.0
    summarize(generate(abusive_profiles(), duration, seed=42), duration)