import json

import pytest

from evo_planner.perf_model.priors import PREFILL_SHAPE_PRIORS
from evo_planner.perf_model.step_event_fit import step_events_report


START = 1000.0


def event(role, worker, step, *, at, service_ms, context=0, batch=0):
    return dict(
        schema="va32.step.v1", worker_id=worker, engine_index=0, boot_id="boot-0",
        step_id=step, role=role, scheduled_at_unix_ns=int(at * 1e9),
        _recv_unix_ns=int((at + 0.001) * 1e9), schedule_to_result_ms=service_ms,
        context_requests=2 if context else 0, context_tokens=context,
        generation_requests=batch, generation_tokens=batch)


def write_events(path, rows):
    path.write_text("\n".join(json.dumps(row) for row in rows) + "\n")
    return path


def capacities():
    return {
        "p0": dict(kv_capacity_tokens=1000, max_running_requests=8, tp_size=2,
                   context_limit_tokens=32768),
        "d0": dict(kv_capacity_tokens=1000, max_running_requests=8, tp_size=2,
                   context_limit_tokens=256000),
    }


def test_fits_each_role_from_this_runs_step_events(tmp_path):
    rows = []
    for step in range(12):
        at = START + step * 60 + 2
        rows.append(event("prefill", "p0", step + 1, at=at,
                          service_ms=100 + step * 10, context=100 + step * 10))
        rows.append(event("decode", "d0", step + 1, at=at + 1,
                          service_ms=50 + step * 5, batch=2 + step))
    path = write_events(tmp_path / "events.jsonl", rows)
    report = step_events_report(
        events_path=path, capacities=capacities(),
        roles={"p0": "prefill", "d0": "decode"}, start=START, end=START + 720,
        slice_secs=60, experts=8, top_k=2,
        prior=PREFILL_SHAPE_PRIORS["dsv4-flash-h200-tp4"],
        min_slices=3, max_missing_fraction=.1)
    assert report["source"] == "step_events"
    assert report["hold"] is False
    assert report["fit_failures"] == {}
    prefill = report["workers"]["p0"]["prefill"]["models"][0]
    decode = report["workers"]["d0"]["decode"]["models"][0]
    assert prefill["coefficients"][0] == 0.0
    assert prefill["coefficients"][1] > 0
    assert decode["coefficients"][0] > 0
    assert decode["draft_tokens"] == 1
    assert report["workers"]["p0"]["decode"]["origin"] == "same_run_role_donor"
    assert report["workers"]["d0"]["prefill"]["origin"] == "same_run_role_donor"
    assert report["workers"]["p0"]["context_limit_tokens"] == 32768
    assert report["workers"]["d0"]["context_limit_tokens"] == 256000
    assert report["step_events"]["groups"][0]["boot_id"] == "boot-0"


def test_holds_when_the_batch_sensitivity_is_not_identified(tmp_path):
    rows = []
    for step in range(12):
        at = START + step * 60 + 2
        rows.append(event("prefill", "p0", step + 1, at=at,
                          service_ms=100 + step * 10, context=100 + step * 10))
        rows.append(event("decode", "d0", step + 1, at=at + 1, service_ms=50, batch=2))
    path = write_events(tmp_path / "events.jsonl", rows)
    report = step_events_report(
        events_path=path, capacities=capacities(),
        roles={"p0": "prefill", "d0": "decode"}, start=START, end=START + 720,
        slice_secs=60, experts=8, top_k=2,
        prior=PREFILL_SHAPE_PRIORS["dsv4-flash-h200-tp4"],
        min_slices=3, max_missing_fraction=.1)
    assert report["hold"] is True
    assert any("decode" in reason for reason in report["quality_failures"])


def test_records_noisy_prefill_as_warning_without_holding_the_split(tmp_path):
    rows = []
    for step in range(12):
        at = START + step * 60 + 2
        rows.append(event("prefill", "p0", step + 1, at=at,
                          service_ms=100 if step % 2 == 0 else 5000,
                          context=100 + step * 10))
        rows.append(event("decode", "d0", step + 1, at=at + 1,
                          service_ms=50 + step * 5, batch=2 + step))
    path = write_events(tmp_path / "events.jsonl", rows)
    report = step_events_report(
        events_path=path, capacities=capacities(),
        roles={"p0": "prefill", "d0": "decode"}, start=START, end=START + 720,
        slice_secs=60, experts=8, top_k=2,
        prior=PREFILL_SHAPE_PRIORS["dsv4-flash-h200-tp4"],
        min_slices=3, max_missing_fraction=.1)
    assert report["hold"] is False
    assert any("prefill" in reason for reason in report["quality_warnings"])
    assert report["step_events"]["prefill_context_tokens"] == sum(100 + step * 10 for step in range(12))
    assert report["step_events"]["prefill_steps"] == 12


def test_counts_invalid_records_and_keeps_going(tmp_path):
    rows = []
    for step in range(12):
        at = START + step * 60 + 2
        rows.append(event("prefill", "p0", step + 1, at=at,
                          service_ms=100 + step * 10, context=100 + step * 10))
        rows.append(event("decode", "d0", step + 1, at=at + 1,
                          service_ms=50 + step * 5, batch=2 + step))
    bad = event("decode", "d0", 13, at=START + 2, service_ms=50, batch=2)
    bad["engine_index"] = "not-an-index"
    rows.append(bad)
    path = write_events(tmp_path / "events.jsonl", rows)
    report = step_events_report(
        events_path=path, capacities=capacities(),
        roles={"p0": "prefill", "d0": "decode"}, start=START, end=START + 720,
        slice_secs=60, experts=8, top_k=2,
        prior=PREFILL_SHAPE_PRIORS["dsv4-flash-h200-tp4"],
        min_slices=3, max_missing_fraction=.1)
    assert report["step_events"]["invalid_records"] == {"engine_index is not an integer": 1}


def test_rejects_a_series_with_too_many_missing_steps(tmp_path):
    rows = []
    for step in range(10):
        if step in (3, 4):
            continue
        rows.append(event("prefill", "p0", step + 1, at=START + step * 60 + 2,
                          service_ms=100, context=100))
    rows.append(event("decode", "d0", 1, at=START + 1, service_ms=50, batch=2))
    path = write_events(tmp_path / "events.jsonl", rows)
    with pytest.raises(ValueError, match="no usable step-events series"):
        step_events_report(
            events_path=path, capacities=capacities(),
            roles={"p0": "prefill", "d0": "decode"}, start=START, end=START + 600,
            slice_secs=60, experts=8, top_k=2,
            prior=PREFILL_SHAPE_PRIORS["dsv4-flash-h200-tp4"],
            min_slices=3, max_missing_fraction=.1)


def test_missing_event_file_is_an_explicit_fit_failure(tmp_path):
    with pytest.raises(ValueError, match="is missing"):
        step_events_report(
            events_path=tmp_path / "absent.jsonl", capacities=capacities(),
            roles={"p0": "prefill", "d0": "decode"}, start=START, end=START + 600,
            slice_secs=60, experts=8, top_k=2,
            prior=PREFILL_SHAPE_PRIORS["dsv4-flash-h200-tp4"],
            min_slices=3, max_missing_fraction=.1)