import csv
import sys
import time
from dataclasses import asdict, fields, replace
from pathlib import Path

from benchmarks.scenarios import DURATION, FULL, NAIVE, SCENARIOS, Policy, Scenario, build_simulator
from gateway.metrics import Metrics, summarize
from workloads.generator import generate

SEEDS = (1, 2, 3)


def run_once(policy: Policy, scenario: Scenario, seed: int) -> Metrics:
    requests = generate(list(scenario.profiles), DURATION, seed=seed)
    result = build_simulator(policy, scenario).run(requests)
    return summarize(result, DURATION)


def run_avg(policy: Policy, scenario: Scenario, seeds=SEEDS) -> Metrics:
    """Average every metric over several seeds, so one lucky workload cannot mislead us."""
    runs = [run_once(policy, scenario, s) for s in seeds]
    avg = {f.name: sum(getattr(m, f.name) for m in runs) / len(runs) for f in fields(Metrics)}
    avg["lost"] = sum(m.lost for m in runs)                       # a total, not an average
    return Metrics(**avg)


def print_table(title: str, rows: list[tuple[str, str, Metrics]]) -> None:
    print(f"\n{title}")
    print("latencies in seconds, for well-behaved clients; goodput in req/s; hi95 = p95 of HIGH-priority requests")
    print(f"{'scenario':<12}{'policy':<12}{'goodput':>7}{'p95':>7}{'p99':>7}{'max':>7}{'hi95':>7}"
          f"{'ontime':>7}{'limit':>7}{'shed':>7}{'util':>7}{'swap':>7}{'fair':>7}{'lost':>5}")
    last = None
    for scen, pol, m in rows:
        print(f"{scen if scen != last else '':<12}{pol:<12}{m.goodput:>7.2f}{m.p95:>7.1f}{m.p99:>7.1f}"
              f"{m.worst:>7.1f}{m.hi_p95:>7.1f}{m.on_time:>7.0%}{m.limited:>7.0%}{m.shed:>7.0%}"
              f"{m.utilization:>7.0%}{m.swap_share:>7.0%}{m.fairness:>7.2f}{int(m.lost):>5}")
        last = scen


def save_csv(path: Path, rows) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["scenario", "policy"] + [f.name for f in fields(Metrics)])
        for scen, pol, m in rows:
            w.writerow([scen, pol] + [f"{v:.4f}" for v in asdict(m).values()])


def save_chart(path: Path, rows) -> None:
    import matplotlib
    matplotlib.use("Agg")                                         # draw to a file, no window needed
    import matplotlib.pyplot as plt

    scenarios = [s.name for s in SCENARIOS]
    policies = [NAIVE.name, FULL.name]
    data = {(s, p): m for s, p, m in rows}
    panels = [("p95 latency, well-behaved clients (s, log scale)", "p95", True),
              ("well-behaved requests answered within 10 s (%)", "on_time", False),
              ("fairness (Jain index vs max-min share)", "fairness", False)]
    fig, axes = plt.subplots(1, 3, figsize=(17, 4.6))
    width = 0.38
    for ax, (title, attr, log) in zip(axes, panels):
        for i, pol in enumerate(policies):
            vals = [getattr(data[(s, pol)], attr) * (100 if attr == "on_time" else 1) for s in scenarios]
            ax.bar([x + (i - 0.5) * width for x in range(len(scenarios))], vals, width, label=pol)
        ax.set_title(title, fontsize=10)
        ax.set_xticks(range(len(scenarios)))
        ax.set_xticklabels(scenarios, rotation=30, ha="right")
        if log:
            ax.set_yscale("log")
        ax.grid(axis="y", alpha=0.3)
    axes[0].legend()
    fig.tight_layout()
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(path, dpi=130)


def main() -> None:
    t0 = time.time()
    rows = [(sc.name, pol.name, run_avg(pol, sc)) for sc in SCENARIOS for pol in (NAIVE, FULL)]
    print_table(f"Naive baseline vs full gateway (mean of {len(SEEDS)} seeds, {DURATION:.0f}s each)", rows)
    save_csv(Path("results/benchmarks.csv"), rows)
    save_chart(Path("results/benchmarks.png"), rows)
    print(f"\nSaved results/benchmarks.csv and results/benchmarks.png  ({time.time() - t0:.0f}s)")

    if "--ablation" in sys.argv:
        leave_one_out = [FULL,
                         replace(FULL, name="-limiter", limiter=False),
                         replace(FULL, name="-admission", bounded_queue=False),
                         replace(FULL, name="-aging", aging=False),
                         replace(FULL, name="-batching", batching=False),
                         replace(FULL, name="-affinity", balancer="least_loaded"),
                         replace(FULL, name="-monitor", monitor=False)]
        rows = [(sc.name, pol.name, run_avg(pol, sc)) for sc in SCENARIOS for pol in leave_one_out]
        print_table("Ablation: full gateway with ONE component removed", rows)
        save_csv(Path("results/ablation.csv"), rows)


if __name__ == "__main__":
    main()