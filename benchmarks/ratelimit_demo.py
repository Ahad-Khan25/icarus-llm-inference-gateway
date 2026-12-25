from collections import Counter

from gateway.clock import SimClock
from gateway.ratelimit.leaky_bucket import LeakyBucket
from gateway.ratelimit.sliding_window import SlidingWindowCounter, SlidingWindowLog
from gateway.ratelimit.token_bucket import TokenBucket
from workloads.generator import abusive_profiles, generate

DURATION = 120.0

LIMITERS = {
    "token_bucket":   lambda c: TokenBucket(c, rate=3.0, capacity=10),
    "leaky_bucket":   lambda c: LeakyBucket(c, rate=3.0, capacity=10),
    "window_log":     lambda c: SlidingWindowLog(c, limit=30, window=10.0),
    "window_counter": lambda c: SlidingWindowCounter(c, limit=30, window=10.0),
}


def run(make):
    clock = SimClock()
    limiter = make(clock)
    sent, ok, delayed, delay_sum = Counter(), Counter(), 0, 0.0
    for r in generate(abusive_profiles(), DURATION, seed=42):
        clock.advance_to(r.arrival_time)
        group = "abuser" if r.client_id == "abuser" else "normal"
        sent[group] += 1
        d = limiter.admit(r.client_id)
        if d is not None:
            ok[group] += 1
            if d > 0:
                delayed += 1
                delay_sum += d
    return sent, ok, delayed, delay_sum


if __name__ == "__main__":
    print(f"{'limiter':<16}{'abuser accepted':>17}{'normal accepted':>17}{'delayed':>9}{'mean delay':>12}")
    for name, make in LIMITERS.items():
        sent, ok, delayed, delay_sum = run(make)
        mean_delay = delay_sum / delayed if delayed else 0.0
        print(f"{name:<16}"
              f"{ok['abuser'] / sent['abuser']:>16.1%} "
              f"{ok['normal'] / sent['normal']:>16.1%} "
              f"{delayed:>9}{mean_delay:>11.2f}s")