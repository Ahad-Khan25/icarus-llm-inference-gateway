from collections import Counter
from dataclasses import dataclass

from gateway.simulator import SimResult


def percentile(values: list[float], p: float) -> float:
    """Nearest-rank style percentile (the same method every demo so far used)."""
    xs = sorted(values)
    return xs[int(p * (len(xs) - 1))] if xs else float("nan")


def jain_index(xs: list[float]) -> float:
    """Jain's fairness index: 1.0 = perfectly equal, 1/n = one party gets everything."""
    total = sum(xs)
    squares = sum(x * x for x in xs)
    return (total * total) / (len(xs) * squares) if squares > 0 else 1.0


def max_min_shares(demands: dict[str, float], capacity: float) -> dict[str, float]:
    """Max-min fair allocation by water-filling: serve the smallest demands first;
    whatever is left is split equally among the clients that still want more."""
    shares: dict[str, float] = {}
    remaining = capacity
    pending = sorted(demands.items(), key=lambda kv: kv[1])
    for i, (client, demand) in enumerate(pending):
        fair = remaining / (len(pending) - i)
        shares[client] = min(demand, fair)
        remaining -= shares[client]
    return shares


@dataclass
class Metrics:
    goodput: float          # requests completed INSIDE the workload window, per second
    p50: float              # latency percentiles of completed requests, well-behaved clients only
    p95: float
    p99: float
    worst: float            # slowest completed request (shows what one bad failure costs)
    hi_p95: float           # p95 of HIGH-priority requests only (does priority scheduling pay off?)
    lo_p95: float           # p95 of LOW-priority requests only (what does priority scheduling cost?)
    on_time: float          # fraction of well-behaved clients' requests finished within the SLO
    limited: float          # fraction of ALL requests refused by the rate limiter
    shed: float             # fraction of ALL requests refused/evicted by admission control
    utilization: float      # backend busy time / total slot-seconds available
    swap_share: float       # fraction of busy time spent swapping adapters
    fairness: float         # Jain index of (actual / max-min fair share) per client
    lost: int               # conservation check, must be 0


def summarize(res: SimResult, duration: float, slo: float = 10.0,
              victims_exclude: str = "abuser") -> Metrics:
    reqs = res.requests
    good = [r for r in reqs if not r.client_id.startswith(victims_exclude)]
    good_done = [r for r in good if r.status.value == "done"]
    lat = [r.latency for r in good_done]
    hi_lat = [r.latency for r in good_done if r.priority.name == "HIGH"]
    lo_lat = [r.latency for r in good_done if r.priority.name == "LOW"]
    on_time = sum(1 for x in lat if x <= slo)                    # rejected requests count as NOT on time

    slot_seconds = sum(b.spec.max_concurrent for b in res.backends) * res.end_time
    busy = sum(b.busy_time for b in res.backends)
    swap_time = sum(b.swaps * b.spec.swap_cost for b in res.backends)

    # Only completions INSIDE the workload window count as served. Otherwise a system that
    # lets a backlog pile up and drains it for minutes afterwards would look like it did fine.
    in_window = [r for r in res.done if r.finish_time <= duration]

    # Fairness: compare each client's served rate with its max-min fair share of what was served.
    sent = Counter(r.client_id for r in reqs)
    served = Counter(r.client_id for r in in_window)
    demands = {c: n / duration for c, n in sent.items()}
    shares = max_min_shares(demands, len(in_window) / duration)
    ratios = [(served[c] / duration) / s for c, s in shares.items() if s > 1e-12]

    n = len(reqs)
    return Metrics(
        goodput=len(in_window) / duration,
        p50=percentile(lat, 0.50), p95=percentile(lat, 0.95), p99=percentile(lat, 0.99),
        worst=max(lat) if lat else float("nan"), hi_p95=percentile(hi_lat, 0.95),
        lo_p95=percentile(lo_lat, 0.95),
        on_time=on_time / len(good) if good else float("nan"),
        limited=len(res.rate_limited) / n,
        shed=len(res.shed) / n,
        utilization=busy / slot_seconds if slot_seconds else 0.0,
        swap_share=swap_time / busy if busy else 0.0,
        fairness=jain_index(ratios) if ratios else 1.0,
        lost=len(res.lost),
    )