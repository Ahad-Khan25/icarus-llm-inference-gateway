# ICARUS — LoRA Adapter-Aware LLM Inference Gateway

> Algorithmic LLM serving gateway that jointly solves **warm/cold LoRA adapter routing**, **per-client token-bucket rate limiting**, **bounded admission control**, **starvation-free priority aging**, and **backend crash failover**—verified by **76 automated `pytest` tests** and discrete-event ablation benchmarks.

---

## Problem

Multi-tenant LLM clusters serving task-specific **LoRA adapters** (`code`, `medical`, `legal`, `general`) over a shared frozen base model pay a steep **cold-swap latency penalty** (`2.0s`) whenever a worker switches adapters. Naive round-robin routing + fixed per-minute caps cause:
1. **Adapter thrashing** (~45% of requests paying unnecessary swap penalties).
2. **Head-of-line blocking & queue explosion** during traffic spikes (`p95 > 88s`).
3. **Noisy-neighbor starvation** where one bursty API client drives well-behaved clients' `p95` latency past `336s`.

**ICARUS** solves rate limiting, admission/load-shedding, adapter-affinity batching, priority aging, and crash recovery as one coordinated pipeline.

---

## Request Lifecycle & Architecture

```mermaid
flowchart LR
    Req(["Incoming LLM Request<br/>(client, priority, LoRA adapter)"]) --> TB{"Per-Client<br/>Token Bucket"}
    TB -->|"Empty"| R429(["429 Rate-Limited"])
    TB -->|"Allowed"| Adm{"Bounded Admission<br/>& Eviction Guard"}
    Adm -->|"Over Capacity"| Shed(["503 Load-Shed"])
    Adm -->|"Admitted"| Sched["Priority + Aging<br/>Adapter-Batch Queue"]
    Sched --> Router["Warm-Affinity & Least-Load<br/>Backend Scorer"]
    Router --> B1[("Worker Pool<br/>Heterogeneous Slots + Active LoRA")]
    B1 -->|"Health Monitor<br/>Crash Detected"| Reroute["Automatic In-Flight<br/>Re-Queue & Failover"] --> Sched
    B1 --> Done(["Completed Response<br/>+ Telemetry"])
```

---

## Benchmark Results (`results/benchmarks.csv`)

Evaluated across 6 deterministic workload scenarios comparing **Naive Baseline** (round-robin, unbounded FIFO, no adapter affinity) against the **Full ICARUS Gateway** (metrics computed on well-behaved clients):

| Workload Scenario | Policy | Goodput (`req/s`) | `p50` (`s`) | `p95` (`s`) | `p99` (`s`) | On-Time SLO | LoRA Cold-Swap Share | Jain Fairness |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| **Steady Load** | Naive | 5.00 | 3.16 | 5.61 | 7.49 | 99.8% | 43.8% | 0.9997 |
| **Steady Load** | **ICARUS Full** | **5.02** | **1.95** | **4.42** | **5.85** | **100.0%** | **22.7%** | **0.9999** |
| **Traffic Spike** | Naive | 6.72 | 31.01 | 67.28 | 70.96 | 28.2% | 44.2% | 0.9995 |
| **Traffic Spike** | **ICARUS Full** | **5.90** | **2.59** | **6.67** | **9.08** | **83.9%** | **20.7%** | **0.9989** |
| **Sustained Overload** | Naive | 7.66 | 49.29 | 88.01 | 91.20 | 7.2% | 45.0% | 0.9987 |
| **Sustained Overload** | **ICARUS Full** | **9.96** | **2.94** | **6.25** | **8.25** | **99.7%** | **28.1%** | **0.9997** |
| **Abusive Client** | Naive | 11.37 | 181.16 | 336.21 | 350.17 | 2.3% | 20.4% | 0.7374 |
| **Abusive Client** | **ICARUS Full** | **9.03** | **2.88** | **5.43** | **7.07** | **99.9%** | **29.1%** | **0.9999** |
| **Backend Crash** | Naive | 5.00 | 3.46 | 8.78 | 11.77 | 97.4% | 43.4% | 0.9997 |
| **Backend Crash** | **ICARUS Full** | **5.02** | **2.16** | **5.10** | **7.40** | **99.8%** | **25.1%** | **0.9999** |
| **Adapter-Heavy Mix** | Naive | 5.92 | 3.28 | 5.59 | 7.70 | 99.8% | 46.3% | 0.9996 |
| **Adapter-Heavy Mix** | **ICARUS Full** | **5.94** | **2.12** | **4.56** | **6.05** | **100.0%** | **27.1%** | **0.9998** |

![ICARUS Gateway Benchmark Comparison](./results/benchmarks.png)

**Key Takeaways:**
- **`14x` lower `p95` latency under sustained overload** (`88.01s -> 6.25s`) while increasing goodput by **`+30.1%`** (`7.66 -> 9.96 req/s`).
- **`62x` lower `p95` latency for well-behaved tenants during abusive bursts** (`336.21s -> 5.43s`, fairness restored from `0.7374 -> 0.9999`).
- **`4.8x` lower worst-case tail latency on backend node crash** (`68.25s -> 14.22s`, `0` lost requests).
- Full single-component leave-one-out ablation data is available in [`results/ablation.csv`](./results/ablation.csv).

---

## Quickstart & Running the 76-Test Suite

```bash
git clone https://github.com/Ahad-Khan25/icarus-llm-inference-gateway.git
cd icarus-llm-inference-gateway
python -m venv .venv
# Windows: .venv\Scripts\activate   |   Linux/macOS: source .venv/bin/activate
pip install -e .
pip install pytest

# Run all 76 unit, invariant & failure-recovery tests:
pytest -q
```

---

## Repository Structure

```text
icarus-llm-inference-gateway/
├── src/                    # Token bucket, admission guard, aging scheduler, LoRA router & simulator
├── workloads/              # Deterministic scenario generators (steady, spike, overload, abusive, failure)
├── benchmarks/             # Benchmark & leave-one-out ablation runners
├── results/                # Verified CSV outputs & benchmark plots
├── docs/                   # End-to-end architectural deep dive & complexity invariants
├── tests/                  # 76 automated pytest unit & integration tests
├── pyproject.toml
└── LICENSE
```

## Current Scope & Roadmap

- **Simulate-First Verification:** All timing, slot concurrency, and `2.0s` LoRA swap costs currently execute against a deterministic discrete-event simulated clock so scheduling and failover edge cases are 100% reproducible without multi-GPU hardware.
- **Next Milestone:** Wrapping the core scheduler behind an async `FastAPI` HTTP/SSE proxy fronting live `vLLM` / `Ollama` multi-adapter workers.

## License

Released under the [MIT License](./LICENSE).
