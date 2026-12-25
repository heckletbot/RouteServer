# SPDX-FileCopyrightText: Copyright (c) 2026 The evolving-infra Authors
# SPDX-License-Identifier: MIT
import importlib.util
import json
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "configure_calibration.py"
SPEC = importlib.util.spec_from_file_location("configure_calibration", SCRIPT)
config_module = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(config_module)

BASE = dict(
    router_url="http://127.0.0.1:8004",
    role_control_token_file="/tmp/role.token",
    run_dir="/tmp/run",
    scratch_dir="/tmp/scratch",
    backend="step_events",
    prefill_shape_prior="dsv4-flash-h200-tp4",
    learning_secs=300.,
    slice_secs=20.,
    post_switch_exclusion_secs=2.,
    workers=[
        dict(node="node0", idx=0, name="p0", host=0, ip="127.0.0.1",
             url="http://127.0.0.1:8010", trace_url="http://127.0.0.1:18500",
             initial_role="prefill"),
        dict(node="node1", idx=1, name="p1", host=0, ip="127.0.0.1",
             url="http://127.0.0.1:8011", trace_url="http://127.0.0.1:18500",
             initial_role="prefill"),
        dict(node="node2", idx=2, name="d0", host=0, ip="127.0.0.1",
             url="http://127.0.0.1:8020", trace_url="http://127.0.0.1:18500",
             initial_role="decode"),
        dict(node="node3", idx=3, name="d1", host=0, ip="127.0.0.1",
             url="http://127.0.0.1:8021", trace_url="http://127.0.0.1:18500",
             initial_role="decode"),
    ],
    hosts=[dict(index=0, ip="127.0.0.1")],
)


def test_configure_swaps_every_node_and_restores_initial_roles():
    result = config_module.configure(BASE, 900.)
    assert result["backend"] == "vllm"
    assert result["prefill_cache_accounting"] == "observed"
    assert result["calibration_segments"] == [
        {"node0": "prefill", "node1": "prefill", "node2": "decode", "node3": "decode"},
        {"node0": "decode", "node1": "decode", "node2": "prefill", "node3": "prefill"},
    ]
    assert result["learning_secs"] == 900.
    assert result["workers"] == BASE["workers"]  # initial roles are unchanged


def test_configure_rejects_a_learning_interval_too_short_for_settle():
    with pytest.raises(ValueError, match="two valid slices"):
        config_module.configure(BASE, 60.)


def test_cli_writes_the_validated_config(tmp_path):
    source = tmp_path / "planner_args.json"
    source.write_text(json.dumps(BASE), encoding="utf-8")
    output = tmp_path / "calibrated.json"
    assert config_module.main(["--config", str(source), "--learning-seconds", "900",
                               "--output", str(output)]) == 0
    assert json.loads(output.read_text(encoding="utf-8"))["backend"] == "vllm"