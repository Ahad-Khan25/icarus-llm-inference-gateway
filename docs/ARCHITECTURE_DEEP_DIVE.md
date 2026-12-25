================================================================================================
 PROJECT CONTEXT: INTELLIGENT LLM INFERENCE GATEWAY
 (project folder name: icarus-gateway)
================================================================================================

Purpose of this file: if you read it once, from top to bottom, you should understand what this
project is, how a request flows through it from start to finish, where every piece of code
lives, what the results were, and what is NOT done yet. You do not need to have worked on the
project. All times are in seconds. All numbers quoted here come from the actual benchmark runs.


TABLE OF CONTENTS
-----------------
  1.  The project in one paragraph (and its status)
  2.  Background and the problem being solved
  3.  Glossary of terms used everywhere
  4.  The pipeline at a glance
  5.  The life of one request, step by step (with a worked example)
  6.  The simulator: how time and events work
  7.  Component reference, file by file
  8.  The configuration that was evaluated ("full gateway")
  9.  Failure handling in detail (with a timeline)
 10.  Evaluation: scenarios, metrics, results, ablation, tuning
 11.  Key design decisions and the reasons behind them
 12.  Guarantees and invariants
 13.  How to set up and run everything
 14.  Repository layout
 15.  Tests
 16.  Known limitations and open questions
 17.  Status, what is deferred, and what a live (real-backend) version needs
 18.  Gotchas for newcomers
 19.  Other documents that exist


================================================================================================
1. THE PROJECT IN ONE PARAGRAPH (AND ITS STATUS)
================================================================================================

This is an "inference gateway": a layer that sits in front of a pool of LLM servers and decides,
for every incoming request, (a) whether the client is allowed to send it, (b) whether the
system has room for it, (c) in what order waiting requests are served, and (d) which backend
server handles it. It also detects crashed servers and re-routes the requests they lost.

It is deliberately algorithm-heavy: every
component is a classical algorithm that was designed, analyzed for complexity, argued correct,
and measured. It is also meant to become the serving layer of the group's own adapter-swapping
LLM platform (ICARUS 1).

The whole thing is built and tested in SIMULATION: time is a simulated clock and the backends
are mock servers with a latency model. No real LLM is involved yet.

STATUS (as of this file):
  - DONE: all algorithms, the simulator, metrics, benchmark harness, 76 automated tests
          (all passing).
  - DEFERRED ON PURPOSE: the FastAPI web wrapper and any real LLM backend. They will be built
          later, once there is an actual working backend (see section 17).


================================================================================================
2. BACKGROUND AND THE PROBLEM BEING SOLVED
================================================================================================

An LLM server can process only a limited number of requests at the same moment (a handful of
"slots"). A popular way to specialise one base model for several tasks is LoRA: small
"adapters" (for example legal, medical, code, general) are attached to a shared frozen model.
A server keeps ONE adapter loaded; if the next request needs a different one, the server pays
a swap penalty (here: 2 seconds). So routing must care about which adapter each server holds.

A serving layer therefore faces three linked problems:

  1. LOAD BALANCING     Which backend should handle this request, given different server
                        speeds/capacities, the swap penalty, and changing load?
  2. RATE LIMITING      How much may each client send, so that bursts of legitimate clients
                        are allowed but one abusive client cannot starve everyone else?
  3. SCHEDULING UNDER   When demand exceeds capacity, which requests go first, which are
     OVERLOAD           grouped together, which wait, and which are refused?

Solved separately (for example round-robin plus a fixed per-minute cap), they give poor GPU
utilization, unfair treatment and cascading slowdowns. This project solves them TOGETHER and
measures the result against a naive baseline.


================================================================================================
3. GLOSSARY OF TERMS USED EVERYWHERE
================================================================================================

  Adapter          A small task-specific add-on (legal, medical, code, general) on a shared
                   base model. A backend holds one adapter at a time.
  Swap / swap cost Loading a different adapter into a backend. Costs 2.0 s in all experiments.
                   "Warm" backend = already holds the adapter a request needs. "Cold" = does not.
  Slot             One unit of concurrency on a backend (backend "big" has 10 slots, etc.).
  Service time     How long a request takes on a backend:
                     base_latency + per_token_latency * output_tokens  (+ swap_cost if cold)
  Client           A user/API key. Rate limits and fairness are tracked per client.
  Priority         HIGH, NORMAL or LOW (enum values 0, 1, 2; lower number = more urgent).
  Well-behaved     All clients except the one named "abuser" in experiments. Most metrics are
  clients          computed for them only, so the abuser's own requests do not hide the damage
                   it does to others.
  Token bucket     Rate limiter: a bucket of tokens that refills at a fixed rate; each request
                   spends one token; empty bucket = refuse.
  Admission        The check "is there room in the system?" It bounds the waiting queue.
  control / shed   "Shed" = refuse or evict a request because the queue is full.
  Aging            Making long-waiting low-priority requests gradually more urgent so they do
                   not wait forever (starvation).
  Key              The number a request is sorted by in the queue:
                   key = arrival_time + penalty[priority]. Smaller key is served first.
  Batch / batcher  Grouping same-adapter requests on the same backend to avoid swaps. The
                   batcher may let a slightly less urgent request jump ahead if it avoids a
                   swap (bounded by "window" and "slack").
  Head             The most urgent waiting request (smallest key).
  Heartbeat        A periodic "are you alive?" probe sent to every backend.
  Belief vs truth  A backend has TWO notions of being down: "crashed" (the truth: the process
                   is dead) and "healthy" (what the gateway BELIEVES). They differ until the
                   health monitor notices the crash.
  Black hole       A crashed-but-undetected backend still accepts requests; they never finish.
  Orphan           A request that was running on a backend that has just been declared dead.
  Attempt counter  Counts how many times a request has been started. Acts as a "fencing token"
                   so that a stale completion event from an earlier attempt is ignored.
  Hysteresis       Requiring several consecutive misses (or answers) before changing a
                   backend's state, so one lost probe does not remove a healthy backend.
  SLO              The response-time target: 10 seconds in all experiments.
  On-time          Fraction of well-behaved requests answered within the SLO (refused
                   requests count as NOT on time).
  Goodput          Requests completed INSIDE the 300 s workload window, per second.
  p95 / p99 / max  95th / 99th percentile and maximum latency of completed requests.
  Swap share       Fraction of backend busy time spent swapping adapters.
  Fairness         Jain index of (what each client got / its max-min fair share). 1.0 = fair.
  Naive baseline   Round-robin, plain FIFO queue, unbounded queue, no limiter, no batching,
                   no health monitor.
  Full gateway     Everything switched on (see section 8).
  Ablation         Rerunning the full gateway with ONE component removed to see what it is
                   worth.
  Seed             Number that makes the random workload repeatable.
  Discrete-event   A simulation that jumps from event to event instead of ticking in real
  simulation       time; a 5-minute experiment runs in milliseconds.


================================================================================================
4. THE PIPELINE AT A GLANCE
================================================================================================

     client requests
           |
           v
   +--------------------+   refuses clients above their rate        (ratelimit/)
   | 1. RATE LIMITER    |-----------------------------> REJECTED  (listed as "rate_limited")
   |   token bucket     |
   +--------------------+
           |
           v
   +--------------------+   refuses/evicts when the queue is full   (scheduler/admission.py)
   | 2. ADMISSION       |-----------------------------> REJECTED  (listed as "shed")
   |   bounded queue    |
   +--------------------+
           |
           v
   +--------------------+   sorted by key = arrival + penalty[priority]
   | 3. PRIORITY QUEUE  |   (scheduler/priority_queue.py)
   |   with aging       |
   +--------------------+
           |
           v
   +--------------------+   picks WHICH request starts next and on WHICH backend
   | 4. BATCHER +       |   (scheduler/batcher.py + balancer/)
   |    BALANCER        |
   +--------------------+
           |
           v
   +--------------------+   latency model + limited slots + one loaded adapter
   | 5. BACKENDS        |   (backends/mock_backend.py)       big / mid / small
   +--------------------+
           |
           v
         DONE

   Running alongside:
   HEALTH MONITOR (health.py): probes backends every second. When a backend is declared dead
   its in-flight requests are put back through admission control into the queue ("re-queue").

   SIMULATOR (simulator.py): the event loop that drives all of the above in time order.


================================================================================================
5. THE LIFE OF ONE REQUEST, STEP BY STEP
================================================================================================

A request is a Request object (models.py). Its status moves through:
    PENDING -> QUEUED -> RUNNING -> DONE            (the happy path)
    ... or ends in REJECTED (refused/evicted) or FAILED (gave up after 3 attempts).
A failure on a backend moves a RUNNING request back to QUEUED.

Step by step, as the Simulator handles it:

  1. ARRIVAL. An ARRIVE event fires at the request's arrival_time.
  2. RATE LIMIT. If a limiter is configured it is asked admit(client_id):
        - returns None   -> request refused: status REJECTED, recorded in result.rate_limited.
        - returns a delay > 0 (leaky bucket only) -> an ENTER event is scheduled at now+delay.
        - returns 0.0    -> continue immediately.
     (The token bucket used in the final gateway only ever answers "now" or "refuse".)
  3. ADMISSION. AdmissionController.offer(request):
        - queue has room (len < max_queue, default 50) -> push it, status QUEUED.
        - queue full: compare with the LEAST urgent queued request. If the new request is
          strictly more urgent, evict that one (status REJECTED, recorded as shed) and admit
          the new one. Otherwise refuse the new one (REJECTED, recorded as shed).
  4. DISPATCH (runs after EVERY event). Repeat while the queue is not empty:
        a. head = most urgent waiting request.
        b. The balancer picks a backend for the head among backends that are believed
           healthy and have a free slot. If none: stop (everything waits).
        c. If that backend already holds the head's adapter: serve the head there.
        d. Otherwise the batcher looks at the next (window-1) most urgent requests, but only
           those whose key is within "slack" seconds of the head's key. The first one whose
           adapter is already loaded on some backend with a free slot is started instead
           (on the least-loaded such backend). If none: serve the head and accept the swap.
        e. The chosen request is removed from the queue, the backend start()s it (status
           RUNNING, attempts += 1, adapter swapped if needed) and returns the finish time.
        f. A FINISH event is scheduled for that time, carrying the attempt number.
  5. COMPLETION. When the FINISH event fires it is honored only if (i) the request's
     attempts counter still equals the one stored in the event, (ii) the request is still
     RUNNING, and (iii) the backend has not crashed. Then backend.finish() sets DONE and the
     slot is freed (and dispatch immediately uses it).
  6. FAILURE (only if a backend dies). See section 9.

WORKED EXAMPLE (full gateway, normal operation, hypothetical moment in a run):
  Suppose backends currently hold: big=general, mid=code, small=legal, all with free slots.
  Request r1 arrives at t=12.0: client "client2", adapter "code", priority NORMAL,
  output_tokens=150.
    - Token bucket for client2 has tokens -> allowed.
    - Queue has room -> queued with key = 12.0 + 3.0 (NORMAL penalty) = 15.0.
    - Dispatch: r1 is the head. Balancer scores every eligible backend with
        cost = service_time(r1, backend) + 1.0 * load(backend)
        big : 0.2 + 0.008*150 = 1.4, + 2.0 swap  = 3.4   (cold for "code")
        mid : 0.2 + 0.010*150 = 1.7, no swap     = 1.7   (warm)
        small: 0.3 + 0.014*150 = 2.4, + 2.0 swap = 4.4   (cold)
      (plus load terms, between 0 and 1). mid wins.
    - mid already holds "code", so the batcher does not look ahead; r1 starts on mid at
      t=12.0 and a FINISH event is scheduled for t=13.7.
    - At t=13.7 the event is valid, r1 becomes DONE. Latency = 13.7 - 12.0 = 1.7 s.
  Had mid been full, the cost comparison would have moved r1 to the next-cheapest backend,
  paying a swap, unless the batcher found a warm alternative for the head.


================================================================================================
6. THE SIMULATOR: HOW TIME AND EVENTS WORK
================================================================================================

simulator.py contains class Simulator. It keeps a min-heap of events
(time, kind, tie_counter, payload) and runs:

    events <- all arrivals + injected faults + first probe
    while events is not empty:
        (t, kind, payload) <- pop earliest event
        clock.advance_to(t)           # the ONLY place where simulated time moves
        handle the event
        dispatch()                    # start whatever can start now

EVENT KINDS, in tie-break order (when two events share a timestamp the lower kind goes first):
  ARRIVE   a request arrives from the workload
  ENTER    a request delayed by the leaky bucket enters the system
  FINISH   a request completes on a backend
  PROBE    health monitor heartbeat round
  CRASH    injected fault: a backend dies silently
  RESTART  injected fault: a crashed backend comes back (empty)
The tie_counter makes every heap tuple unique, so Python never compares payload objects.
Changing this order changes results at timestamps where events coincide (for example the
probe at t=100.0 fires BEFORE the crash at t=100.0 in the failure scenario, so the first
missed heartbeat is at t=101).

Things worth knowing:
  - Components never know a simulator exists. They only read the shared clock (SimClock).
    The rate limiters are constructed WITH that clock; the Simulator advances it.
  - Dispatch after every event keeps the system "work conserving": no believed-healthy
    backend sits with a free slot while a request waits.
  - Probes keep being scheduled only while other events remain, so the simulation ends.
  - Everything is deterministic: same seed + same configuration = identical output.

run(requests) returns a SimResult with:
  requests      the same list, each now in a final status
  backends      the backend objects (counters: completed, swaps, busy_time)
  end_time      simulated time of the last event
  rate_limited  requests refused by the rate limiter
  shed          requests refused/evicted by admission control
  failed        requests that gave up after max_attempts (3)
  requeued      how many requests were re-routed after a failure (counted per orphan)
  peak_queue    largest queue length seen
  health_log    list of (time, backend_id, "down"/"up") transitions of the gateway's belief
  .done         requests with status DONE
  .lost         requests NOT in a final state at the end. MUST be empty (conservation check).


================================================================================================
7. COMPONENT REFERENCE, FILE BY FILE
================================================================================================
All paths are relative to src/gateway/ unless stated otherwise.

7.1  models.py
  Priority (IntEnum): HIGH=0, NORMAL=1, LOW=2.
  Status (Enum): PENDING, QUEUED, RUNNING, DONE, REJECTED, FAILED.
  Request (dataclass, mutable): id (must be unique in a run), client_id, arrival_time,
     adapter, prompt_tokens, output_tokens, priority, status, backend_id, start_time,
     finish_time, attempts. Properties: latency = finish_time - arrival_time (None until done),
     wait_time = start_time - arrival_time. Request objects are mutated as they move through
     the pipeline; metrics are computed afterwards from these fields.
  BackendSpec (frozen): id, max_concurrent, base_latency, per_token_latency, swap_cost.
  Client (frozen): id, weight. Defined but not used yet (weight reserved for weighted
     fairness).

7.2  clock.py
  Clock (abstract): now().
  SimClock: starts at 0.0; advance_to(t) raises ValueError if time would go backwards.
  RealClock: time.monotonic() relative to creation. Exists for the future live version.

7.3  backends/mock_backend.py  -- class MockBackend(spec, initial_adapter=None)
  State: loaded_adapter, in_flight (dict id->Request), healthy (belief), crashed (truth),
     counters completed / swaps / busy_time.
  load           in_flight / max_concurrent (0.0 to 1.0). The balancers read this.
  has_capacity() healthy AND a free slot.
  needs_swap(r)  loaded_adapter != r.adapter.
  service_time(r) pure calculation (no state change), so balancers can compare backends.
  start(r, now)  checks capacity, computes duration BEFORE changing the adapter, counts a
                 swap if needed, sets RUNNING/backend_id/start_time, attempts += 1, adds to
                 in_flight, returns now + duration (the finish time).
  finish(r, now) removes from in_flight, sets DONE and finish_time, completed += 1.
  fail()         the GATEWAY declares the backend down: healthy=False, returns all in-flight
                 requests (status FAILED), clears the table, forgets the loaded adapter.
  recover()      the GATEWAY declares it up again: healthy=True.
  crash()        GROUND TRUTH: process dies silently (crashed=True). healthy stays True, so
                 it still accepts requests; they never finish.
  restart()      GROUND TRUTH: process returns empty; returns any requests still in flight
                 (crash was never detected) so they can be re-queued.
  All experiment backends start with NO adapter loaded (first requests pay a swap).

7.4  ratelimit/  -- all share RateLimiter.admit(client_id) -> float | None
     (0.0 = proceed now, >0 = proceed after that delay, None = refused). All take the clock.
  token_bucket.py  TokenBucket(clock, rate, capacity). Per client: (tokens, last_seen). Lazy
     refill from elapsed time (no timer thread). New clients start full. Admits when
     tokens >= 1. USED IN THE FULL GATEWAY.
  leaky_bucket.py  LeakyBucket(clock, rate, capacity). Traffic SHAPER: keeps only the next
     free release slot per client; releases requests 1/rate apart; delays instead of refusing
     until the delay would exceed capacity/rate. A refused request does not consume a slot.
  sliding_window.py  SlidingWindowLog(clock, limit, window): exact, stores timestamps,
     O(limit) memory per client.  SlidingWindowCounter(clock, limit, window): approximate,
     two counters, O(1) memory (can overshoot up to roughly 2x the limit with adversarial
     timing).  Both are implemented for comparison; they are not in the final gateway.

7.5  balancer/  -- Balancer.select(request, backends) -> backend | None
  base.py: template method. select() first filters to backends with has_capacity(), returns
     None if empty, else calls the subclass's _choose(). So no balancer can pick a dead or
     full backend.
  round_robin.py: RoundRobin (takes turns among eligible), RandomChoice(seed).
  least_loaded.py: LeastLoaded: min by (load fraction, id). Load is a FRACTION of capacity so
     big and small backends compare fairly.
  adapter_affinity.py: AdapterAffinity(load_weight=1.0): min by
     (service_time(request) + load_weight * load, id). service_time already includes the
     swap penalty and the backend's speed. With weight 1.0 and swap cost 2.0 a warm backend
     always wins while it has a free slot. USED IN THE FULL GATEWAY.

7.6  scheduler/priority_queue.py  -- class RequestQueue(penalties=None)
  key(r) = arrival_time + penalty[priority]. Defaults (when penalties is None): HIGH 0,
  NORMAL 5, LOW 20 seconds. The evaluated gateway overrides these with 0 / 3 / 10.
  The key never changes, so a plain heap works, yet old low-priority requests "age" past
  newer high-priority ones. All penalties 0 = plain FIFO; huge penalties = strict priority.
  It is a DOUBLE-ENDED priority queue: a min-heap and a max-heap over the same items plus a
  dictionary (seq -> (key, request)) that is the single source of truth. Removal only deletes
  from the dictionary; stale heap entries are discarded lazily when they reach the top.
  When a heap holds more than 2*len(items)+32 entries both heaps are rebuilt (amortized O(1)).
  Methods: push, peek_min, peek_max, pop_min, pop_max, smallest(n) (the n most urgent WITHOUT
  removing them), remove(request) (from anywhere), key(request), len().
  Requirement: request ids must be unique while queued.

7.7  scheduler/admission.py  -- AdmissionController(queue, max_queue)
  offer(request) -> (Decision, evicted_request_or_None). Decision is ADMITTED,
  ADMITTED_EVICTING or REJECTED. Invariant: len(queue) <= max_queue after every call.

7.8  scheduler/batcher.py  -- AdapterBatcher(window=20, slack=10.0)
  pick(queue, backends, balancer) -> (request, backend) or None. It only CHOOSES; it does not
  modify the queue (the caller removes the request). window=1 disables batching. The
  evaluated gateway uses window=20, slack=5.0. Assumes an adapter-affinity-style balancer.
  Why it cannot starve the head: a request can jump ahead only if its key is within "slack"
  of the head's key, and key >= arrival_time, so nothing that arrives much later can ever
  overtake the head.

7.9  health.py
  HealthMonitor(backends, interval=1.0, fail_threshold=3, recover_threshold=2)
     probe() -> list of orphaned requests. For each backend: if crashed, count a miss; after
     fail_threshold consecutive misses (and still believed healthy) call backend.fail() and
     collect its in-flight requests. If it answers, count a good probe; after
     recover_threshold consecutive good probes (and believed down) call backend.recover().
     Detection delay after a crash is between (threshold-1)*interval and threshold*interval.
  requeue_orphans(orphans, admission, max_attempts=3) -> list of requests that could NOT be
     re-queued. Each orphan keeps its ORIGINAL arrival_time (so it is served ahead of newer
     work), has backend_id/start_time cleared, and goes through admission control again (so
     the queue bound still holds). If attempts >= max_attempts it is marked FAILED instead
     (protects against a "poison" request that crashes every backend).

7.10 simulator.py   (described in section 6)
  Simulator(clock, backends, balancer, admission, batcher=None, limiter=None, monitor=None,
            faults=(), max_attempts=3)
  faults is a list of (time, "crash" | "restart", backend_id).
  batcher=None means AdapterBatcher(window=1), i.e. plain head-of-queue dispatch.

7.11 metrics.py
  percentile(values, p)  nearest-rank style: sorted[int(p*(n-1))].
  jain_index(xs)         (sum x)^2 / (n * sum x^2); 1.0 = equal.
  max_min_shares(demands, capacity)  water-filling: serve the smallest demands first, split
                         the rest equally among clients that still want more.
  summarize(result, duration, slo=10.0, victims_exclude="abuser") -> Metrics with:
     goodput, p50, p95, p99, worst (max), hi_p95 (p95 of HIGH priority), lo_p95 (LOW),
     on_time, limited, shed, utilization, swap_share, fairness, lost.
  Details that matter: latency stats and on_time use only clients whose id does not start
  with "abuser"; goodput counts only completions with finish_time <= duration; fairness
  compares each client's in-window served rate with its max-min fair share of what was served.

7.12 workloads/generator.py  (top-level folder "workloads", NOT inside src/gateway)
  ClientProfile(client_id, rate, adapters, adapter_weights, priority_weights=(0.1,0.7,0.2),
                mean_prompt_tokens=200, mean_output_tokens=150, bursts=()).
  generate(profiles, duration, seed) -> list of Request sorted by arrival time, ids 0..n-1.
  Arrivals: Poisson process (exponential gaps). Bursts use THINNING: generate candidates at
  the peak rate and keep each with probability current_rate/peak_rate. Token counts are
  lognormal (sigma 0.6) around the given means. Each client gets its own random generator
  seeded with f"{seed}-{client_id}", so adding a client never changes other clients' traffic.
  Presets: steady_profiles(n_clients=5, rate=2.0, bursts=()), spike_profiles(),
  abusive_profiles(), summarize(). ADAPTERS = legal, medical, code, general with weights
  1:1:2:3. Running "python -m workloads.generator" prints a sample summary.

7.13 benchmarks/  (top-level folder, run with "python -m benchmarks.<name>")
  scenarios.py      make_backends(), the 6 SCENARIOS, the Policy dataclass, NAIVE and FULL
                    policies, build_simulator(policy, scenario). THE place to change parameters.
  run_benchmarks.py main harness: runs scenarios x policies over seeds (1,2,3), averages, prints
                    a table, writes results/benchmarks.csv and results/benchmarks.png. With
                    "--ablation" also runs the leave-one-out study (results/ablation.csv).
  aging_experiment.py sweeps aging penalties on training seeds (1-3) and re-checks the
                    shortlist on validation seeds (11-13).
  Older per-module demos (each has its own small event loop and prints one comparison; they
  were written before the Simulator existed and are kept as teaching/regression artifacts):
    ratelimit_demo.py, balancer_demo.py, scheduler_demo.py, batcher_demo.py,
    failure_demo.py, simulator_demo.py.
  NOTE: batcher_demo, failure_demo and simulator_demo import make_backends from
  scheduler_demo.py. Do not delete or rename scheduler_demo.py without fixing those.


================================================================================================
8. THE CONFIGURATION THAT WAS EVALUATED ("FULL GATEWAY")
================================================================================================

  Backends (all start with no adapter loaded, swap cost 2.0 s for all):
      name   slots   base latency   per output token
      big     10        0.20 s         0.008 s
      mid      8        0.20 s         0.010 s
      small    6        0.30 s         0.014 s

  Component                 NAIVE BASELINE              FULL GATEWAY
  ------------------------  --------------------------  ----------------------------------------
  Balancer                  RoundRobin                  AdapterAffinity, load_weight 1.0
  Rate limiter              none                        TokenBucket per client: 4 req/s, burst 20
  Queue                     FIFO (all penalties 0),     Aging queue, penalties HIGH/NORMAL/LOW =
                            unbounded                   0 / 3 / 10 s; bounded at 50 (admission)
  Batching                  none (window 1)             window 20, slack 5.0 s
  Health monitor            none                        interval 1 s, down after 3 misses,
                                                        up after 2 answers
  Max attempts per request  3 (only matters on failure) 3
  Response-time target      10 s                        10 s

  Where these live: benchmarks/scenarios.py (LIMIT_RATE, LIMIT_BURST, MAX_QUEUE, FULL, NAIVE).
  How the batcher parameters, monitor parameters and balancer are wired: build_simulator().


================================================================================================
9. FAILURE HANDLING IN DETAIL
================================================================================================

Scenario "failure": backend "big" (largest) crashes at t=100, restarts at t=160. Timeline with
the full gateway (probe every 1 s, 3 misses to declare down, 2 answers to declare up):

  t=100.0  CRASH event: big.crashed = True. Nothing else changes. big.healthy is still True,
           so the balancer keeps choosing it. Requests started on it are never completed
           (their FINISH events are ignored because backend.crashed is True).
  t=101,102,103  PROBE rounds: three consecutive misses.
  t=103.0  big.fail() is called: healthy=False. Every request that was in flight on big is
           returned as an orphan and passed to requeue_orphans(): original arrival time kept,
           status back to QUEUED through admission control, attempts already 1. The balancer
           now ignores big. This took 3.0 s of detection delay; 10 requests were orphaned.
  t=103-160  Traffic is served by mid and small only (less capacity, latency rises a little).
  t=160.0  RESTART event: big.restart() returns the process to life EMPTY (no adapter
           loaded). Any still-undetected in-flight requests would be returned here too.
  t=161,162  Two consecutive good probes.
  t=162.0  big.recover(): healthy=True; the balancer starts using it again.

Why only 10 requests were orphaned even though detection took 3 s: big has 10 slots. Once all
10 hold unfinished (black-holed) requests, has_capacity() is False and the balancer stops
choosing it by itself. Capacity limits bound the blast radius of an undetected crash.

Why a "fencing" attempt counter exists: after a failure a request is restarted (possibly on
the same backend after it recovers). The FINISH event from the first attempt is still in the
event heap. Each start() increments request.attempts and the event stores that number; when
the event fires it is ignored unless the number still matches. Without this, an old event
could complete the new attempt too early.

Without the health monitor (naive baseline) the orphans stay stuck until the RESTART event,
which is why the naive worst-case latency in that scenario is about 68 s (60 s downtime).


================================================================================================
10. EVALUATION
================================================================================================

10.1 Scenarios (each 300 simulated seconds; defined in benchmarks/scenarios.py)
  steady       5 clients x 1 req/s = 5 req/s. Comfortable load.
  spike        as steady, but traffic is 5x from t=100 to t=130 (up to 25 req/s).
  overload     5 clients x 2 req/s = 10 req/s sustained (more than the backends can serve).
  abusive      5 normal clients (1 req/s each) + client "abuser" at 20 req/s (LOW priority,
               always the "general" adapter).
  failure      as steady; backend big crashes at t=100, restarts at t=160.
  adapter-mix  8 specialist clients x 0.75 req/s, each mostly requesting its own adapter.

10.2 How the numbers are produced
  Each (scenario, policy) is run with seeds 1, 2, 3 and averaged. Naive and full see exactly
  the same seeded traffic. Latencies are for completed requests of well-behaved clients.

10.3 Three measurement pitfalls that were hit (and fixed) - read before trusting any metric
  1. DRAIN-TAIL INFLATION: counting completions after the 300 s window made the naive gateway
     look like it served 24.7 req/s (impossible). Goodput now counts only in-window completions.
  2. SURVIVORSHIP BIAS: a system that refuses slow requests has a flattering p95. Hence the
     on-time metric counts refused requests as failures. Never read p95 without on-time.
  3. FAIRNESS: Jain on raw throughput would punish throttling an abuser. The index is computed
     on actual/max-min-fair-share instead.

10.4 Main result: naive baseline vs full gateway (mean of 3 seeds)
  scenario      policy    p95 (s)   max (s)   on-time   swap share   fairness
  steady        naive       5.6      12.8       100%        44%        1.00
                full        4.4      10.7       100%        23%        1.00
  spike         naive      67.3      75.2        28%        44%        1.00
                full        6.7      16.0        84%        21%        1.00
  overload      naive      88.0      95.2         7%        45%        1.00
                full        6.3      14.0       100%        28%        1.00
  abusive       naive     336.2     354.7         2%        20%        0.74
                full        5.4      14.2       100%        29%        1.00
  failure       naive       8.8      68.3        97%        43%        1.00
                full        5.1      14.2       100%        25%        1.00
  adapter-mix   naive       5.6      13.9       100%        46%        1.00
                full        4.6      11.0       100%        27%        1.00

  Honest trade-off: in the spike the full gateway completes fewer requests inside the window
  (5.90 vs 6.72 req/s) because it refuses about 15% of traffic (4% limiter, 11% shed), yet
  84% instead of 28% of the well-behaved requests meet the 10 s target. In the abusive
  scenario the limiter refuses 63% of ALL requests, almost entirely the abuser's.

10.5 Ablation (full gateway minus one component)
  - Batching:  overload on-time 100% -> 59%, 21% shed; failure p95 5.1 -> 9.1 s.
  - Admission: spike p95 6.7 -> 22.6 s, on-time 84% -> 69%.
  - Limiter:   abusive on-time 100% -> 88%, 48% of traffic shed by the queue bound.
  - Monitor:   failure scenario worst request 14.2 -> 68.6 s (p99 barely moves: 7.4 -> 8.0 s,
               so look at the "max" column to see its value).
  - Affinity:  steady swap share 23% -> 44%.
  - Aging:     spike HIGH-priority p95 5.4 -> 6.4 s without it; costs a little overall p95 in
               overload (6.3 vs 5.5 s).
  - In the calm scenarios, removing anything except affinity changes nothing (the protections
    are free when not needed).

10.6 Parameter tuning (and how it was checked)
  - Rate limiter: first setting 3 req/s burst 10 refused ~13% of well-behaved requests in the
    spike (development run). 4 req/s burst 20 cut that to 4% with the abuser still contained.
    This was tuned on the same scenarios that are reported (see limitations).
  - Aging penalties: initial 0/5/20 hurt overload (on-time 91%) because batching had cut real
    waits to 3-5 s while LOW requests were held back up to 20 s. Swept on training seeds 1-3,
    shortlist confirmed on validation seeds 11-13: 0/3/10 keeps 100% on-time in overload and
    still helps HIGH in the spike. Rule of thumb: the LARGEST penalty should be about the
    response-time target (10 s). Aging constants must match the scale of real waiting times.


================================================================================================
11. KEY DESIGN DECISIONS AND THE REASONS BEHIND THEM
================================================================================================

  Simulate first, real later.  Reproducible, fast, lets us inject crashes/abuse on demand.
     Every algorithm reads time only from a Clock object, so the logic does not change when a
     real clock and real backends are plugged in.
  Static-key aging.  key = arrival + penalty never changes, so an ordinary heap works (O(log n))
     but waiting still raises effective priority. Recomputing scores would cost O(n) per pick.
  Double-ended heap with lazy deletion.  Serving needs the min, load shedding needs the max, and
     the batcher needs removal from the middle. Lazy deletion + compaction gives O(log n)
     amortized for everything.
  Bounded queue.  An unbounded queue turns overload into unbounded delay; a bounded one turns it
     into explicit fast refusals. By Little's law mean queue wait <= max_queue / admitted rate.
  Re-queued requests keep their original arrival time and go through admission again.  They get
     served first, and the queue bound is never violated.
  Belief vs truth for backend health.  Failure detectors are never instant; modeling that
     exposes the cost of slow detection (the "black hole").
  Hysteresis in the monitor.  Several consecutive misses/answers needed, so a single lost
     probe cannot remove a healthy backend and a flaky backend cannot flap.
  pick() chooses but does not mutate.  The batcher returns a (request, backend) pair and the
     caller removes the request; this keeps it testable and reusable in a live service.
  Policy flags + ablation.  Naive = all flags off, full = all on; ablation flips one at a time,
     which attributes every gain to a component.
  Held-out seeds for tuning.  Parameters chosen on seeds 1-3 are re-checked on seeds 11-13.
  Dependency injection.  Simulator receives its components; tests build tiny scenarios and the
     harness builds dozens of configurations through the same class.


================================================================================================
12. GUARANTEES AND INVARIANTS (all covered by tests; proofs are in the report)
================================================================================================

  P1  Token bucket: in any interval of length T a client is admitted at most
      capacity + rate*T requests.
  P2  Leaky bucket: admitted requests are released at least 1/rate apart; a refused request does
      not consume a slot.
  P3  Sliding-window log is exact: never more than `limit` admissions in any window.
  P4  Queue order: pop_min always returns the live item with the smallest (key, seq); ties are
      FIFO; peeking (smallest(n)) never disturbs order.
  P5  Admission bound: len(queue) <= max_queue after every offer().
  P6  Starvation freedom: only finitely many requests can ever overtake a given request
      (aging bound; the batcher adds at most `slack` seconds of extra overtaking window).
  P7  Exactly-once completion: a stale FINISH event (older attempt, or crashed backend) is
      ignored.
  P8  Conservation: every request ends in exactly one final state (done, rate_limited, shed or
      failed). SimResult.lost must be empty; it was empty in every run. (Needs at least one
      backend to recover eventually.)
  P9  Determinism: same seed and configuration give identical results.
  P10 Work conservation: no believed-healthy backend idles with a free slot while a request
      waits.


================================================================================================
13. HOW TO SET UP AND RUN EVERYTHING
================================================================================================
(Windows PowerShell, from the project root; Python 3.11+; the project was run on 3.13.)

  Setup (once):
      python -m venv venv
      venv\Scripts\Activate.ps1          # if blocked: Set-ExecutionPolicy -Scope CurrentUser RemoteSigned
      pip install -e . pytest matplotlib

  pyproject.toml essentials: setuptools build; package discovery in "src"; pytest settings
  testpaths=["tests"] and pythonpath=["."] (the latter lets tests import "workloads" and
  "benchmarks", which are not installed packages).

  Run:
      pytest -v                                         # expect: 76 passed
      python -m benchmarks.run_benchmarks               # naive vs full table + CSV + chart
      python -m benchmarks.run_benchmarks --ablation    # plus leave-one-out study
      python -m benchmarks.aging_experiment             # penalty sweep + validation
      python -m benchmarks.simulator_demo               # regression check + full pipeline run
      python -m workloads.generator                     # prints a sample workload summary

  Outputs go to results/ (benchmarks.csv, ablation.csv, benchmarks.png).

  Regression anchors (a correct checkout prints exactly these; they depend on seed 42):
    simulator_demo scenario A: swaps 1036, HIGH 3.0s / NORMAL 2.8s / LOW 9.9s, rejected 0, lost 0
    simulator_demo scenario B: detect 3.0s, requeued 10, mean 2.79s, p95 5.93s, max 20.4s, lost 0
  If you change anything in the pipeline and these move, you changed behavior.


================================================================================================
14. REPOSITORY LAYOUT
================================================================================================

  <project root>/
    pyproject.toml
    src/gateway/
      __init__.py
      models.py            Request, Priority, Status, BackendSpec, Client
      clock.py             Clock, SimClock, RealClock
      metrics.py           percentile, jain_index, max_min_shares, Metrics, summarize
      simulator.py         Simulator, SimResult (the event loop)
      health.py            HealthMonitor, requeue_orphans
      api.py               EMPTY placeholder for the future FastAPI wrapper
      backends/mock_backend.py
      ratelimit/           base.py, token_bucket.py, leaky_bucket.py, sliding_window.py
      balancer/            base.py, round_robin.py, least_loaded.py, adapter_affinity.py
      scheduler/           priority_queue.py, admission.py, batcher.py
    workloads/generator.py
    benchmarks/            scenarios.py, run_benchmarks.py, aging_experiment.py,
                           ratelimit_demo.py, balancer_demo.py, scheduler_demo.py,
                           batcher_demo.py, failure_demo.py, simulator_demo.py
    tests/                 test_foundations, test_backend, test_workload, test_ratelimit,
                           test_balancer, test_scheduler, test_batcher, test_health,
                           test_simulator, test_metrics, test_scenarios
    results/               benchmarks.csv, ablation.csv, benchmarks.png  (generated)
    docs/                  empty folder
  (Every folder under src/gateway has an __init__.py.)


================================================================================================
15. TESTS (76, all passing)
================================================================================================
  test_foundations.py   3   request latency fields, priority order, simulated clock
  test_backend.py       5   latency model, swap accounting, capacity, failure and recovery
  test_workload.py      6   seeded determinism, arrival rates, bursts, client independence
  test_ratelimit.py    11   burst/refill, spacing, window expiry, per-client isolation
  test_balancer.py      7   eligibility, round-robin cycle, load fraction, affinity and weight
  test_scheduler.py    12   queue order and aging, double-ended pops, sorted-reference check with
                            compaction, admission bound, smallest(), remove()
  test_batcher.py       6   bypass to avoid a swap, slack/window limits, no queue mutation
  test_health.py        9   silent crash, hysteresis, recovery, re-queue rules, attempt counter
  test_simulator.py     9   exact timings, queueing, limiter and admission integration, crash
                            re-routing, stale events, determinism, conservation
  test_metrics.py       5   percentile, Jain, water-filling, window and SLO accounting
  test_scenarios.py     3   naive/full policy wiring, fault injection


================================================================================================
16. KNOWN LIMITATIONS AND OPEN QUESTIONS
================================================================================================
  - Everything is simulated. The latency model is linear in output tokens with a fixed swap
    penalty. Real servers use continuous batching and GPU memory limits, so concurrency is not a
    fixed number of slots and swap costs vary.
  - One adapter per backend; the swap is charged to the request that triggers it.
  - Workloads are self-generated (Poisson + lognormal). Real traffic is usually burstier.
  - The rate limiter was tuned on the same scenarios that are reported. Aging penalties were
    checked on new seeds but not on new kinds of scenario. Treat both as "reasonable", not
    "proven optimal".
  - Three seeds, no confidence intervals. Do not over-read differences of a few percent.
  - Simulated heartbeats never give false alarms, so only the cost of SLOW detection is
    measured, not the cost of over-eager detection.
  - The 10 s SLO was chosen by us; sensitivity to it was not studied.
  - Unexplained observation: in the spike, LOW-priority p95 is lower WITH aging than with FIFO
    (4.8 s vs 6.8 s on training seeds) although shedding is similar. Cause not isolated; no
    claim is made that aging helps LOW traffic.
  - No worst-case guarantee for the real configuration: Graham's (2 - 1/m) list-scheduling
    bound covers identical backends without swap costs only. The underlying optimal dispatch
    problem is NP-hard (contains P||Cmax; reduction from PARTITION), so the gateway uses
    greedy heuristics with bounded look-ahead.
  - The abuser is recognised in metrics only by client ids starting with "abuser". That is an
    experiment convention, not a feature of the gateway.
  - Client.weight (weighted fairness) exists in models.py but is not used anywhere.


================================================================================================
17. STATUS, WHAT IS DEFERRED, AND WHAT A LIVE VERSION NEEDS
================================================================================================

DEFERRED BY DECISION: the FastAPI wrapper (src/gateway/api.py is an empty placeholder) and any
real LLM backend. They will be built when a real working backend exists.

What a live version must do (this is a plan, not built):
  Simulated piece                      Live equivalent
  -----------------------------------  ------------------------------------------------------
  SimClock                             RealClock (already written)
  Simulator event loop                 An async service (for example FastAPI + asyncio) that
                                       calls the SAME components on each request/completion
  MockBackend.start() returning a      A real client that sends the request to an LLM server;
  finish time                          completion arrives asynchronously and then calls
                                       backend.finish()
  MockBackend.service_time()           Still needed as an ESTIMATE for routing; calibrate
                                       base latency, per-token latency and swap cost by
                                       measuring the real server
  HealthMonitor.probe() checking       Real health requests (for example HTTP) with timeouts;
  the "crashed" flag                   then study false-alarm behavior
  Fault injection (CRASH/RESTART)      Real failures; keep the injection hooks for testing
  Components that can be reused as-is: rate limiters, RequestQueue, AdmissionController,
  AdapterBatcher, balancers, HealthMonitor.probe logic, requeue_orphans, metrics.
Things to watch: the simulator removes a request from the queue and calls start() in one atomic
step; a live service needs locking or a single-threaded event loop to keep that atomic. Request
ids must stay unique while queued.

Other ideas noted for later: token-level scheduling / continuous batching, sensitivity analysis
(SLO, queue bound, window, slack), more seeds with confidence intervals, a learned routing
policy evaluated with the existing scenario matrix and held-out seeds.


================================================================================================
18. GOTCHAS FOR NEWCOMERS
================================================================================================
  - The CRASH is silent on purpose: after crash(), healthy is still True. Look at
    backend.crashed for the truth and backend.healthy for the gateway's belief.
  - FINISH events can be stale. Never apply a completion without checking the attempt number,
    status and crashed flag (see simulator.py).
  - Event kind order is part of the behavior. Do not reorder the constants.
  - Request objects are mutated in place. A run consumes its requests; regenerate them (same
    seed) for the next run instead of reusing the list.
  - The rate limiter and the Simulator must share the SAME SimClock object.
  - The queue's built-in default penalties are 0/5/20, but the evaluated gateway uses 0/3/10
    via Policy.penalties. Tests depend on the built-in defaults, so do not change them.
  - Percentiles use the nearest-rank convention sorted[int(p*(n-1))]; do not swap in a
    different method if you want to reproduce the published numbers.
  - make_backends exists twice (benchmarks/scenarios.py and benchmarks/scheduler_demo.py) with
    identical values. The demos use the scheduler_demo copy.
  - The project folder sits inside OneDrive on the author's machine; the venv folder inside it
    can slow syncing. A .gitignore for venv/ and results/ is advisable.
  - Metrics ignore clients whose id starts with "abuser" for latency/on-time (see 7.11).


================================================================================================
19. OTHER DOCUMENTS THAT EXIST
================================================================================================
  - DAA_Group_17_Project_Proposal.docx : the 2-page project proposal (problem statement and
    solution overview).
  - DAA_Group_17_Project_Report.docx   : the 21-page final report (architecture, algorithm
    design, complexity analysis, correctness arguments, NP-hardness argument, evaluation,
    limitations). Section numbers there match the concepts in this file; the report also
    deliberately does not name the group's LLM platform.
  - results/benchmarks.csv and results/ablation.csv : raw numbers behind every table in the
    report.

================================================================================================
END OF FILE
================================================================================================