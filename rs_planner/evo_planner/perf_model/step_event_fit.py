# SPDX-FileCopyrightText: Copyright (c) 2026 The evolving-infra Authors
# SPDX-License-Identifier: MIT
"""Fit the frozen per-worker model from one run's VA32 ZMQ step events.

Input is the raw JSONL written by ``va32_step_events.subscribe``.  A step event
is a *host-side scheduler interval*, not a request-level TTFT/TPOT histogram:
``schedule_to_result_ms`` starts when ``schedule()`` returns and ends when
``update_from_output()`` is entered.  The fit keeps that semantic explicitly:

* prefill: ``schedule_to_result_ms = step + per_context_token * context_tokens``
* decode:  ``schedule_to_result_ms = step + per_batch * generation_requests``

The resulting coefficients are seconds, the unit ``policy.capacity`` expects.
Missing attention-pair, restore, vision and speculative-acceptance terms remain
zero and are listed as unidentified; they are not inferred from unrelated
fields.  Events are grouped by worker id, engine index and boot id, then binned
into the same ``slice_secs`` decision slices.  A series with missing steps, a
boot change inside one group, or too few complete slices is rejected.
"""
from __future__ import annotations

import json
import math
from pathlib import Path
from statistics import mean, median

import numpy as np

from evo_planner.perf_model.observation_fit import _nonnegative_two_term

SCHEMA = "va32.step.fit.v1"
ROLE_PREFILL = "prefill"
ROLE_DECODE = "decode"
REQUIRED = ("worker_id", "engine_index", "boot_id", "step_id", "role", "schedule_to_result_ms")


def _read_jsonl(path):
    records, bad = [], 0
    for line in Path(path).read_text(encoding="utf-8", errors="replace").splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            value = json.loads(line)
        except json.JSONDecodeError:
            bad += 1
            continue
        if isinstance(value, dict):
            records.append(value)
        else:
            bad += 1
    return records, bad


def _event_ns(record):
    """Collector wall time first; the publisher's scheduling time is the fallback."""
    for key in ("_recv_unix_ns", "scheduled_at_unix_ns"):
        value = record.get(key)
        if isinstance(value, (int, float)) and math.isfinite(value) and value > 0:
            return float(value)
    return None


def _invalid_reason(record):
    missing = [key for key in REQUIRED if key not in record]
    if missing:
        return f"missing required field: {missing[0]}"
    if record.get("role") not in (ROLE_PREFILL, ROLE_DECODE):
        return "unknown role"
    if not isinstance(record.get("step_id"), int):
        return "step_id is not an integer"
    engine_index = record.get("engine_index")
    if not isinstance(engine_index, int):
        return "engine_index is not an integer"
    service = record.get("schedule_to_result_ms")
    if not isinstance(service, (int, float)) or not math.isfinite(service) or service < 0:
        return "schedule_to_result_ms is not a finite non-negative number"
    if _event_ns(record) is None:
        return "no usable event time (_recv_unix_ns / scheduled_at_unix_ns)"
    return None


def _series(records, start, end, max_missing_fraction):
    """One series per worker/engine/boot; reject cross-boot and gap-heavy series."""
    groups, rejected, invalid = {}, [], {}
    for record in records:
        reason = _invalid_reason(record)
        if reason is not None:
            invalid[reason] = invalid.get(reason, 0) + 1
            continue
        at = _event_ns(record) / 1e9
        if at < start or at > end:
            continue
        key = (str(record["worker_id"]), int(record["engine_index"]), str(record["boot_id"]),
               str(record["role"]))
        groups.setdefault(key, []).append(record)

    kept = {}
    for key, rows in groups.items():
        rows.sort(key=lambda row: row["step_id"])
        unique = {}
        for row in rows:
            unique.setdefault(row["step_id"], row)
        rows = [unique[step] for step in sorted(unique)]
        if len(rows) < 2:
            rejected.append(dict(key=key, reason="fewer than two events", events=len(rows)))
            continue
        missing = rows[-1]["step_id"] - rows[0]["step_id"] + 1 - len(rows)
        fraction = missing / max(1, rows[-1]["step_id"] - rows[0]["step_id"] + 1)
        if fraction > max_missing_fraction:
            rejected.append(dict(key=key, reason="missing-step fraction exceeds limit",
                                 events=len(rows), missing=missing, fraction=fraction))
            continue
        kept[key] = rows
    return kept, rejected, invalid


def _slice_rows(rows, start, slice_secs):
    """Bin a series into wall-clock slices; rows outside the learning start are dropped."""
    bins = {}
    for row in rows:
        at = _event_ns(row) / 1e9
        index = int(math.floor((at - start) / slice_secs))
        if index < 0:
            continue
        bins.setdefault(index, []).append(row)
    return [bins[index] for index in sorted(bins)]


def _prefill_sample(rows):
    pairs = [(float(row.get("context_tokens", 0) or 0),
              float(row["schedule_to_result_ms"]) / 1000.0) for row in rows]
    pairs = [(tokens, seconds) for tokens, seconds in pairs if tokens > 0]
    if not pairs:
        return None
    return dict(tokens_per_step=mean([tokens for tokens, _ in pairs]),
                seconds=median([seconds for _, seconds in pairs]), events=len(pairs))


def _decode_sample(rows):
    pairs = [(float(row.get("generation_requests", 0) or 0),
              float(row["schedule_to_result_ms"]) / 1000.0,
              float(row.get("generation_tokens", 0) or 0)) for row in rows]
    pairs = [(batch, seconds, tokens) for batch, seconds, tokens in pairs if batch > 0]
    if not pairs:
        return None
    return dict(batch=mean([batch for batch, _, _ in pairs]),
                seconds=median([seconds for _, seconds, _ in pairs]), events=len(pairs),
                tokens=sum(tokens for _, _, tokens in pairs))


def _fit_role(rows, role, start, slice_secs, min_slices):
    samples = []
    for chunk in _slice_rows(rows, start, slice_secs):
        sample = _prefill_sample(chunk) if role == ROLE_PREFILL else _decode_sample(chunk)
        if sample is not None:
            samples.append(sample)
    if len(samples) < min_slices:
        raise ValueError(f"{role}: {len(samples)} usable slices, need {min_slices}")
    x = np.array([sample["tokens_per_step" if role == ROLE_PREFILL else "batch"] for sample in samples],
                 dtype=float)
    y = np.array([sample["seconds"] for sample in samples], dtype=float)
    (step, slope), residual, identified = _nonnegative_two_term(x, y)
    common = dict(origin="measured", method="step_events_service_level",
                  coefficients=[float(step), float(slope), 0.0] if role == ROLE_DECODE
                  else [float(step), float(slope), 0.0, 0.0],
                  validation_rms_s=float(residual), intervals=len(samples),
                  identified=dict(step=identified, per_feature=identified),
                  measured=dict(feature_mean=float(np.mean(x)), service_mean_s=float(np.mean(y))),
                  limitations=[
                      "Service time is the host-side schedule-return to update-entry interval; "
                      "it includes waiting for NPU execution and is not device-only time.",
                      "Async steps can overlap, so intervals are fitted as per-step samples, not summed.",
                  ])
    if role == ROLE_PREFILL:
        common.update(tokens_per_step=float(np.mean(x)), restored_per_cached_token=0.0,
                      unidentified_terms=["s/causal attention pair", "s/restored token",
                                          "vision matmul flops"],
                      limitations=common["limitations"] + [
                          "context_tokens is the uncached context actually counted by the scheduler; "
                          "prefix-cached input can make it much smaller than the request prompt."])
    else:
        common.update(draft_tokens=1,
                      batch_support=sorted({1} | {int(round(float(value))) for value in x}),
                      unidentified_terms=["s/expert fraction", "context length",
                                          "speculative acceptance"],
                      limitations=common["limitations"] + [
                          "generation_requests is the scheduled decode batch size, not a running gauge.",
                          "No request-level TPOT histogram is present; the step interval is the proxy."])
    return common, samples





def step_events_report(*, events_path, capacities, roles, start, end, slice_secs, experts, top_k,
                       prior, min_slices, max_missing_fraction, reason="backend=step_events"):
    """Build a report of the same shape ``capacity.py`` reads, from this run's events."""
    if not events_path:
        raise ValueError("step_events_jsonl is not set")
    path = Path(events_path)
    if not path.exists():
        raise ValueError(f"step-events file is missing: {path}")
    records, bad = _read_jsonl(path)
    series, rejected, invalid = _series(records, start, end, max_missing_fraction)
    if not series:
        raise ValueError(f"no usable step-events series in {path}; rejected={rejected[:3]!r}; "
                         f"invalid={invalid!r}")

    prefill_context_tokens = sum(
        int(row.get("context_tokens", 0) or 0)
        for key, rows in series.items() if key[3] == ROLE_PREFILL
        for row in rows)
    prefill_steps = sum(len(rows) for key, rows in series.items() if key[3] == ROLE_PREFILL)

    by_role = {ROLE_PREFILL: {}, ROLE_DECODE: {}}
    role_pool = {ROLE_PREFILL: [], ROLE_DECODE: []}
    for key, rows in series.items():
        role = key[3]
        by_role[role].setdefault(key, rows)
        try:
            model, samples = _fit_role(rows, role, start, slice_secs, min_slices)
        except ValueError:
            continue
        role_pool[role].append((key, model, samples))

    if not role_pool[ROLE_PREFILL]:
        raise ValueError("step-events fit has no usable prefill series")
    if not role_pool[ROLE_DECODE]:
        raise ValueError("step-events fit has no usable decode series")

    # A worker-specific series is used only when the deployment names it.  Otherwise the
    # role's per-engine models are pooled to a median model, and the grouping stays visible
    # in step_events.groups rather than being silently assigned to an arbitrary node.
    role_model = {}
    role_quality = {}
    per_worker = {ROLE_PREFILL: {}, ROLE_DECODE: {}}
    for role in (ROLE_PREFILL, ROLE_DECODE):
        models = [item[1] for item in role_pool[role]]
        for key, model, _ in role_pool[role]:
            per_worker[role].setdefault((key[0], key[1]), []).append((key[2], model))
        coefficients = [median(model["coefficients"][i] for model in models)
                        for i in range(len(models[0]["coefficients"]))]
        base = dict(models[0])
        identified = all(model["identified"]["step"] and model["identified"]["per_feature"]
                         for model in models)
        rms = median(model["validation_rms_s"] for model in models)
        service_mean = median(model["measured"]["service_mean_s"] for model in models)
        relative_rms = rms / service_mean if service_mean > 0 else float("inf")
        base.update(coefficients=coefficients,
                    intervals=sum(model["intervals"] for model in models),
                    validation_rms_s=rms,
                    identified=dict(step=identified, per_feature=identified),
                    origin="measured",
                    measured=dict(feature_mean=median(model["measured"]["feature_mean"]
                                                      for model in models),
                                  service_mean_s=service_mean))
        role_model[role] = base
        role_quality[role] = dict(identified=identified, relative_rms=relative_rms,
                                  relative_rms_warning=relative_rms > .80,
                                  intervals=base["intervals"], hold=not identified)

    failures, quality_failures, quality_warnings, workers = {}, [], [], {}
    for role, quality in role_quality.items():
        detail = (f"{role}: identified={quality['identified']}, "
                  f"relative_rms={quality['relative_rms']:.3f}, "
                  f"intervals={quality['intervals']}")
        if quality["hold"]:
            quality_failures.append(detail)
        elif quality["relative_rms_warning"]:
            quality_warnings.append(detail)
    for node, capacity in capacities.items():
        entry = {key: capacity[key] for key in
                 ("kv_capacity_tokens", "max_running_requests", "tp_size", "context_limit_tokens",
                  "block_size", "num_gpu_blocks")
                 if key in capacity}
        initial = roles.get(node)
        initial = initial.get("initial_role") if isinstance(initial, dict) else initial
        if initial not in (ROLE_PREFILL, ROLE_DECODE):
            failures[f"{node}:role"] = "node has no declared initial role"
            workers[node] = entry
            continue
        spec = roles.get(node) if isinstance(roles.get(node), dict) else {}
        worker_id = spec.get("step_events_worker_id")
        engine_index = spec.get("step_events_engine_index", 0)
        # A worker/engine pair can have several boots.  The deployment config cannot
        # name the boot id, so an ambiguous pair falls back to the role median rather
        # than silently picking whichever boot happened to be processed last.
        choices = per_worker[initial].get((worker_id, int(engine_index)), []) if worker_id else []
        specific = choices[0][1] if len(choices) == 1 else None
        model = dict(specific or role_model[initial])
        model["calibration_node"] = node
        if specific is not None:
            model["measured_worker_id"] = worker_id
            model["measured_engine_index"] = int(engine_index)
            model["measured_boot_id"] = choices[0][0]
        elif choices:
            model["boot_ambiguous"] = [boot for boot, _ in choices]
        other = ROLE_DECODE if initial == ROLE_PREFILL else ROLE_PREFILL
        donor = dict(role_model[other])
        donor["calibration_node"] = "same_run_donor"
        entry[initial] = dict(origin="measured", models=[model])
        entry[other] = dict(origin="same_run_role_donor", models=[donor])
        workers[node] = entry

    groups = []
    for role in (ROLE_PREFILL, ROLE_DECODE):
        for key, rows in by_role[role].items():
            groups.append(dict(worker_id=key[0], engine_index=key[1], boot_id=key[2], role=role,
                               events=len(rows), min_step=rows[0]["step_id"],
                               max_step=rows[-1]["step_id"]))
    slices_per_role = {}
    for role in role_pool:
        slices_per_role[role] = sum(item[1]["intervals"] for item in role_pool[role])
    return dict(workers=workers, fit_failures=failures, window_start=start, window_end=end,
                split_time=start + 0.7 * (end - start), experts=experts, top_k=top_k,
                parameters_frozen_after_warmup=True, prefill_shape_prior=prior,
                source="step_events", source_reason=reason,
                hold=bool(failures) or bool(quality_failures),
                quality_failures=quality_failures,
                quality_warnings=quality_warnings,
                step_events=dict(schema=SCHEMA, bad_records=bad, invalid_records=invalid,
                                 rejected=rejected[:32], groups=groups, min_slices=min_slices,
                                 slices_per_role=slices_per_role, quality=role_quality,
                                 prefill_context_tokens=prefill_context_tokens,
                                 prefill_steps=prefill_steps),
                limitations=[
                    "Fitted from this run's VA32 step events, not from /metrics or SGLang traces.",
                    "Prefill is a two-term fit (step, uncached context token); attention-pair, "
                    "restore and vision terms are not identified.",
                    "Decode is a two-term fit (step, scheduled generation batch); expert-fraction, "
                    "context and speculative-acceptance terms are not identified.",
                    "schedule_to_result_ms is host-side and includes execution wait; it is not "
                    "request-level TTFT/TPOT or device busy time.",
                    "One learning interval only; run-to-run spread is not characterized.",
                ])