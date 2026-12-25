import pytest

from evo_planner.policy.workload import workload_delta


def snapshot(**values):
    base = dict(requests=1, input_tokens=100, uncached_tokens=80, output_tokens=10,
                causal_attention_pairs=5, verified_output_tokens=10, verify_steps=2)
    base.update(values)
    return base


def test_full_snapshot_matches_the_original_arithmetic():
    delta = workload_delta(snapshot(), snapshot(requests=2, input_tokens=200, uncached_tokens=150,
                                                output_tokens=20, causal_attention_pairs=9,
                                                verified_output_tokens=18, verify_steps=3))
    assert delta['requests'] == 1
    assert delta['uncached'] == pytest.approx(70.0)
    assert delta['cached'] == pytest.approx(30.0)
    assert delta['pairs'] == pytest.approx(4.0)
    assert delta['output'] == pytest.approx(10.0)
    assert delta['context'] == pytest.approx(105.0)
    assert delta['acceptance'] == pytest.approx(8.0)


def test_optional_counters_default_to_zero_and_acceptance_stays_one():
    delta = workload_delta(dict(requests=1, input_tokens=100, uncached_tokens=80, output_tokens=10),
                           dict(requests=2, input_tokens=200, uncached_tokens=150, output_tokens=20))
    assert delta['pairs'] == 0
    assert delta['acceptance'] == 1.0
    assert delta['output'] == pytest.approx(10.0)


def test_missing_verified_output_defaults_to_output_tokens():
    previous = dict(requests=1, input_tokens=100, uncached_tokens=80, output_tokens=10)
    current = dict(requests=2, input_tokens=200, uncached_tokens=150, output_tokens=20,
                   verify_steps=0)
    assert workload_delta(previous, current)['acceptance'] == 1.0


def test_missing_required_counter_is_named():
    with pytest.raises(ValueError, match="'uncached_tokens'"):
        workload_delta(dict(requests=1, input_tokens=100, output_tokens=10),
                       dict(requests=2, input_tokens=200, uncached_tokens=150, output_tokens=20))


def test_counter_reset_is_rejected():
    with pytest.raises(ValueError, match='reset or became invalid'):
        workload_delta(snapshot(input_tokens=100), snapshot(input_tokens=90))


def test_uncached_above_input_is_rejected():
    with pytest.raises(ValueError, match='Uncached tokens exceed input'):
        workload_delta(snapshot(), snapshot(requests=2, uncached_tokens=101))