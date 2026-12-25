# SPDX-FileCopyrightText: Copyright (c) 2026 The evolving-infra Authors
# SPDX-License-Identifier: MIT
"""Measured P/D windows from the VA32 step-event collector, for shadow reports.

The collector writes ``va32.step.summary.v1`` windows. This module only
reports what those windows measured: step counts, scheduled context/generation
work, and ``schedule_to_result_ms`` summaries. It is not a saturated-capacity
model, and it never fills fields the collector does not provide.
"""
from __future__ import annotations

import json
from pathlib import Path

SCHEMA = "va32.step.summary.v1"
OUT_SCHEMA = "va32.step.capacity.v1"
MISSING = (
    "attention_pairs",
    "restored_cached_tokens",
    "vision_flops",
    "expert_fraction",
    "speculative_acceptance",
    "saturated_capacity",
    "queue_tail_latency",
)


def _mean(values):
    values = [v for v in values if isinstance(v, (int, float))]
    return sum(values) / len(values) if values else None


def load_capacity_table(path) -> dict:
    """Aggregate collector windows into per-worker observed rows.

    Raises on an unknown schema or a malformed window, so a missing or stale
    file cannot silently turn into zero capacity.
    """
    doc = json.loads(Path(path).read_text())
    if not isinstance(doc, dict) or doc.get("schema") != SCHEMA:
        raise ValueError(f"{path}: expected {SCHEMA}, got {doc.get('schema') if isinstance(doc, dict) else type(doc)}")
    windows = doc.get("windows")
    if not isinstance(windows, list):
        raise ValueError(f"{path}: windows must be a list")
    rows: dict[tuple, dict] = {}
    for window in windows:
        if not isinstance(window, dict):
            raise ValueError(f"{path}: every window must be an object")
        role = window.get("role")
        if role not in ("prefill", "decode"):
            raise ValueError(f"{path}: window role must be prefill or decode, got {role!r}")
        steps = window.get("steps")
        if not isinstance(steps, int) or steps < 0:
            raise ValueError(f"{path}: window steps must be a nonnegative integer")
        key = (role, window.get("engine_index"), window.get("worker_id"), window.get("boot_id"))
        row = rows.setdefault(key, dict(
            role=role, engine_index=window.get("engine_index"), worker_id=window.get("worker_id"),
            boot_id=window.get("boot_id"), steps=0, context_requests=0, context_tokens=0,
            generation_requests=0, generation_tokens=0, wall_secs=0.0,
            latency_weighted=0.0, latency_weight=0, latency_means=[], latency_p95s=[],
            windows=0, missing_steps=0,
        ))
        row["windows"] += 1
        row["steps"] += steps
        for name in ("context_requests", "context_tokens", "generation_requests", "generation_tokens"):
            value = window.get(name, 0)
            if not isinstance(value, int) or value < 0:
                raise ValueError(f"{path}: {name} must be a nonnegative integer")
            row[name] += value
        wall = window.get("wall_secs", 0.0)
        if isinstance(wall, (int, float)) and wall > 0:
            row["wall_secs"] += float(wall)
        mean = window.get("schedule_to_result_ms_mean")
        if isinstance(mean, (int, float)) and steps:
            row["latency_weighted"] += float(mean) * steps
            row["latency_weight"] += steps
            row["latency_means"].append(float(mean))
        p95 = window.get("schedule_to_result_ms_p95")
        if isinstance(p95, (int, float)):
            row["latency_p95s"].append(float(p95))

    out = []
    for row in rows.values():
        wall = row.pop("wall_secs")
        row["observed_context_tokens_per_sec"] = row["context_tokens"] / wall if wall > 0 else None
        row["observed_generation_tokens_per_sec"] = row["generation_tokens"] / wall if wall > 0 else None
        row["observed_scheduled_requests_per_sec"] = (
            (row["context_requests"] + row["generation_requests"]) / wall if wall > 0 else None
        )
        row["schedule_to_result_ms_mean"] = (
            row["latency_weighted"] / row["latency_weight"] if row["latency_weight"] else None
        )
        row["schedule_to_result_ms_p95_max"] = max(row.pop("latency_p95s")) if row["latency_p95s"] else None
        row["schedule_to_result_ms_window_means"] = row.pop("latency_means")
        row.pop("latency_weighted")
        row.pop("latency_weight")
        out.append(row)
    out.sort(key=lambda r: (str(r["role"]), str(r["worker_id"])))
    return dict(
        schema=OUT_SCHEMA,
        source=str(path),
        observed=True,
        saturated=False,
        windows=len(windows),
        workers=out,
        missing=list(MISSING),
        note=(
            "Observed step-event windows, not saturated capacity. schedule_to_result_ms includes "
            "waiting for NPU execution and is not NPU forward time. Missing fields are recorded, not zero-filled."
        ),
    )