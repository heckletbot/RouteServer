#!/usr/bin/env python3
"""Add the two-segment role-swapped calibration settings to a planner config.

The accepted task starts the formal planner at 2P2D.  This helper derives the
second segment by swapping each node's initial role, then validates the result
with the same ``PlannerArgs`` the controller uses.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from evo_planner.planner_args import PlannerArgs  # noqa: E402


def configure(config, learning_seconds, settle_seconds=120., restore_seconds=120.):
    workers = config.get("workers") or []
    if not workers:
        raise ValueError("planner config has no workers")
    first = {worker["node"]: worker["initial_role"] for worker in workers}
    if set(first.values()) - {"prefill", "decode"}:
        raise ValueError("initial roles must be prefill or decode")
    second = {node: ("decode" if role == "prefill" else "prefill")
              for node, role in first.items()}
    if not learning_seconds > 0:
        raise ValueError("learning seconds must be positive")
    result = dict(config)
    result.update(
        backend="vllm",
        disable_prefill_observation=False,
        disable_load_observation=False,
        prefill_cache_accounting="observed",
        learning_secs=float(learning_seconds),
        calibration_segments=[first, second],
        calibration_settle_secs=float(settle_seconds),
        calibration_restore_secs=float(restore_seconds),
        role_script=None,
    )
    args = PlannerArgs(**result)
    args.check()
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--learning-seconds", type=float, required=True)
    parser.add_argument("--settle-seconds", type=float, default=120.)
    parser.add_argument("--restore-seconds", type=float, default=120.)
    parser.add_argument("--run-dir", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args(argv)
    config = json.loads(args.config.read_text(encoding="utf-8"))
    result = configure(config, args.learning_seconds, args.settle_seconds, args.restore_seconds)
    if args.run_dir:
        result["run_dir"] = str(args.run_dir)
    output = args.output or args.config
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8", newline="")
    print(output)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())