from workloads.generator import ClientProfile, generate

ADS = ("a", "b")


def key(r):
    """Everything about a request except its id (ids depend on who else is in the run)."""
    return (r.arrival_time, r.client_id, r.adapter, r.priority, r.prompt_tokens, r.output_tokens)


def test_same_seed_is_identical_and_different_seed_differs():
    p = [ClientProfile("x", 5.0, ADS)]
    assert [key(r) for r in generate(p, 50, seed=1)] == [key(r) for r in generate(p, 50, seed=1)]
    assert [key(r) for r in generate(p, 50, seed=1)] != [key(r) for r in generate(p, 50, seed=2)]


def test_sorted_ids_sequential_and_within_duration():
    reqs = generate([ClientProfile("x", 5.0, ADS), ClientProfile("y", 3.0, ADS)], 100, seed=3)
    times = [r.arrival_time for r in reqs]
    assert times == sorted(times)
    assert [r.id for r in reqs] == list(range(len(reqs)))
    assert all(0 <= t < 100 for t in times)


def test_average_rate_matches():
    reqs = generate([ClientProfile("x", 10.0, ADS)], 1000, seed=4)
    assert 9500 < len(reqs) < 10500          # expect ~10000


def test_burst_raises_rate():
    p = [ClientProfile("x", 1.0, ADS, bursts=((100.0, 200.0, 10.0),))]
    reqs = generate(p, 300, seed=5)
    inside = sum(1 for r in reqs if 100 <= r.arrival_time < 200) / 100
    outside = sum(1 for r in reqs if not 100 <= r.arrival_time < 200) / 200
    assert inside > 5 * outside              # expect ~10/s vs ~1/s


def test_adding_a_client_does_not_change_others():
    a = ClientProfile("a", 4.0, ADS)
    b = ClientProfile("b", 4.0, ADS)
    alone = [key(r) for r in generate([a], 100, seed=6)]
    together = [key(r) for r in generate([a, b], 100, seed=6) if r.client_id == "a"]
    assert alone == together


def test_priority_weights_respected():
    p = [ClientProfile("x", 20.0, ADS, priority_weights=(0.0, 0.0, 1.0))]
    assert all(r.priority.name == "LOW" for r in generate(p, 50, seed=7))