import json

import pytest

from evo_planner.observability.step_events import MISSING, load_capacity_table


def _summary():
    return dict(schema="va32.step.summary.v1", windows=[
        dict(role="prefill", engine_index=0, worker_id="p0", boot_id="b1", steps=2,
             context_requests=2, context_tokens=400, generation_requests=0, generation_tokens=0,
             wall_secs=2.0, schedule_to_result_ms_mean=100.0, schedule_to_result_ms_p95=120.0),
        dict(role="decode", engine_index=0, worker_id="d0", boot_id="b2", steps=4,
             context_requests=1, context_tokens=1, generation_requests=4, generation_tokens=40,
             wall_secs=4.0, schedule_to_result_ms_mean=20.0, schedule_to_result_ms_p95=30.0),
    ])


def test_loads_observed_windows_without_inventing_capacity(tmp_path):
    path = tmp_path / "summary.json"
    path.write_text(json.dumps(_summary()))
    table = load_capacity_table(path)
    assert table["schema"] == "va32.step.capacity.v1"
    assert table["observed"] is True and table["saturated"] is False
    assert table["missing"] == list(MISSING)
    rows = {row["role"]: row for row in table["workers"]}
    assert rows["prefill"]["context_tokens"] == 400
    assert rows["prefill"]["observed_context_tokens_per_sec"] == 200.0
    assert rows["prefill"]["observed_generation_tokens_per_sec"] == 0.0
    assert rows["decode"]["observed_generation_tokens_per_sec"] == 10.0
    assert rows["decode"]["observed_scheduled_requests_per_sec"] == 1.25
    assert rows["decode"]["schedule_to_result_ms_mean"] == 20.0
    assert rows["decode"]["schedule_to_result_ms_p95_max"] == 30.0


def test_rejects_an_unknown_schema(tmp_path):
    path = tmp_path / "summary.json"
    path.write_text(json.dumps({"schema": "not-va32", "windows": []}))
    with pytest.raises(ValueError, match="va32.step.summary.v1"):
        load_capacity_table(path)


def test_one_step_window_has_no_observed_rate(tmp_path):
    doc = _summary()
    doc["windows"] = [doc["windows"][0] | dict(steps=1, wall_secs=0.0)]
    path = tmp_path / "summary.json"
    path.write_text(json.dumps(doc))
    row = load_capacity_table(path)["workers"][0]
    assert row["observed_context_tokens_per_sec"] is None
    assert row["schedule_to_result_ms_mean"] == 100.0