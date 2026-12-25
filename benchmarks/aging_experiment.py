from dataclasses import replace

from benchmarks.run_benchmarks import run_avg
from benchmarks.scenarios import FULL, SCENARIOS

TRAIN_SEEDS = (1, 2, 3)          # we tune on these...
VALID_SEEDS = (11, 12, 13)       # ...and confirm on workloads the tuning never saw
SCENARIO_NAMES = ("overload", "spike", "abusive")

CANDIDATES = [
    ("FIFO 0/0/0", (0, 0, 0)),
    ("0/1/3", (0, 1, 3)),
    ("0/2/6", (0, 2, 6)),
    ("0/3/10", (0, 3, 10)),
    ("0/5/20 (old default)", (0, 5, 20)),
    ("strict 0/1e3/2e3", (0, 1e3, 2e3)),
]


def table(title, candidates, seeds):
    print(f"\n{title}  (seeds {seeds})")
    print(f"{'scenario':<10}{'penalties':<22}{'ontime':>7}{'p95':>7}{'hi95':>7}{'lo95':>7}{'p99':>7}{'max':>7}{'shed':>6}")
    by = {s.name: s for s in SCENARIOS}
    for name in SCENARIO_NAMES:
        for i, (label, pen) in enumerate(candidates):
            policy = replace(FULL, penalties=pen) if label != "FIFO 0/0/0" else replace(FULL, aging=False)
            m = run_avg(policy, by[name], seeds)
            print(f"{name if i == 0 else '':<10}{label:<22}{m.on_time:>7.0%}{m.p95:>7.1f}{m.hi_p95:>7.1f}"
                  f"{m.lo_p95:>7.1f}{m.p99:>7.1f}{m.worst:>7.1f}{m.shed:>6.0%}")


if __name__ == "__main__":
    table("TRAIN: sweep of aging penalties", CANDIDATES, TRAIN_SEEDS)
    keep = [CANDIDATES[0], CANDIDATES[2], CANDIDATES[3], CANDIDATES[4]]
    table("VALIDATION: the shortlisted settings on unseen workloads", keep, VALID_SEEDS)