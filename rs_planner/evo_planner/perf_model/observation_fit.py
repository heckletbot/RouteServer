# SPDX-FileCopyrightText: Copyright (c) 2026 The evolving-infra Authors
# SPDX-License-Identifier: MIT
"""Fit per-worker performance models from service-level observations, when scheduler traces are absent.

vLLM exports no SGLang iteration/request traces, so the trace fit cannot identify a worker there. The
engines do export cumulative prompt/generation tokens, completion counts, TTFT/TPOT histograms and the
running-request gauge; consecutive scrapes of those counters give a service-level two-term fit:

- prefill: ``ttft_mean = step + per_new_token * prompt_tokens_per_request``;
- decode:  ``tpot_mean  = step + per_batch * running_requests``.

Two terms are all the observations identify. The attention-pair, restored-token, expert-fraction,
context and speculative-acceptance terms are reported as unidentified, never invented. Each physical
node is fitted only for the role it actually served in the learning interval; the other role is a
same-run donor from a node that served it, exactly as ``calibration.fit_bundle`` does. This module is
the delivered observation path, including the metric-name, decode-field, role and donor fixes.
"""
import math
from pathlib import Path

import numpy as np
from scipy.optimize import nnls

from evo_planner.observability.load_observations import LOCAL_COMPUTE_TOTAL, read_records

PREFILL_METHOD = "observed_ttft_two_term_ls"
DECODE_METHOD = "observed_tpot_two_term_ls"
MAX_GAP_S = 8.0
# The P compute rate is measured over queue-backed compute windows, not every
# scrape.  Ten seconds smooths the one-second scrape cadence; three such
# windows are the minimum evidence for a per-node rate.
COMPUTE_WINDOW_S = 10.0
MIN_COMPUTE_S = 30.0
MIN_COMPUTE_WINDOWS = 3
# Approximate prefix-length response surface from the average prompt length of
# each accepted compute window.  The buckets are coarse on purpose: a window is
# aggregate evidence, not a per-request trace.
PREFIX_BUCKETS = ((0, 4096), (4096, 16384), (16384, 65536), (65536, None))
MIN_BUCKET_WINDOWS = 2
MIN_BUCKET_S = 20.0


def _pick_histogram(rows, *candidates):
    """The histogram sum metric the engines actually export, in candidate order.

    vLLM-ascend 0.32 renamed TPOT to ``vllm:inter_token_latency_seconds``; older builds use
    ``vllm:time_per_output_token_seconds`` or ``vllm:request_time_per_output_token_seconds``. Picking
    by presence avoids a hardcoded name that silently yields zero decode samples.
    """
    seen = set()
    for row in rows:
        totals = row.get("totals") if isinstance(row, dict) else None
        if isinstance(totals, dict):
            seen.update(totals)
    def has_observation(name):
        count = name.replace("_sum", "_count")
        previous = None
        for row in rows:
            totals = row.get("totals") if isinstance(row, dict) else None
            at = row.get("at") if isinstance(row, dict) else None
            if not isinstance(totals, dict) or not isinstance(at, (int, float)):
                continue
            if previous is not None:
                dt = at - previous[0]
                before = previous[1]
                if (0 < dt <= MAX_GAP_S
                        and totals.get(count, 0.0) - before.get(count, 0.0) > 0
                        and totals.get(name, 0.0) - before.get(name, 0.0) > 0):
                    return True
            previous = (at, totals)
        return False

    # Some builds export a histogram family whose observations stay at zero
    # while its sibling has real values. Prefer the family this role actually
    # advanced; the declared candidate order breaks ties.
    for name in candidates:
        if name in seen and has_observation(name):
            return name
    for name in candidates:
        if name in seen:
            return name
    raise ValueError("No service-level histogram found; expected one of "
                     f"{', '.join(candidates)} in the recorded totals")


def _delta_rows(rows, *, tokens_key, tokens_total, count_key, mean_sum, mean_count,
                batch_key=None, max_gap=MAX_GAP_S):
    """Closed consecutive windows: work and mean-latency deltas over one scrape interval.

    A window is used only when the elapsed time is positive and no larger than ``max_gap``, and when
    the work is nonnegative, the histogram mean is positive, and the completion count is positive. A counter
    reset, a missed scrape, or an idle worker is dropped instead of becoming a zero-work sample.
    """
    samples = []
    previous = None
    for row in rows:
        at, totals = row.get("at"), row.get("totals")
        if not isinstance(totals, dict) or not isinstance(at, (int, float)):
            continue
        if previous is not None:
            dt = at - previous["at"]
            if 0 < dt <= max_gap:
                left = previous["totals"]
                tokens = totals.get(tokens_total, 0.0) - left.get(tokens_total, 0.0)
                count = totals.get(count_key, 0.0) - left.get(count_key, 0.0)
                seconds = totals.get(mean_sum, 0.0) - left.get(mean_sum, 0.0)
                intervals = totals.get(mean_count, 0.0) - left.get(mean_count, 0.0)
                if tokens >= 0 and count > 0 and seconds > 0 and intervals > 0:
                    sample = dict(at=at, tokens_per_request=tokens / count,
                                  seconds=seconds / intervals)
                    if batch_key is None:
                        samples.append(sample)
                    else:
                        # The gauge is sampled at the interval end; a request can
                        # finish in that second and leave a zero. The batch that
                        # produced the token delta was running during the
                        # interval, so use the larger of its two endpoints.
                        current = totals.get(batch_key)
                        before = left.get(batch_key)
                        values = [v for v in (current, before)
                                  if isinstance(v, (int, float)) and math.isfinite(v)]
                        batch = max(values) if values else None
                        if batch is not None and batch > 0:
                            sample["batch"] = float(batch)
                            samples.append(sample)
        previous = dict(at=at, totals=totals)
    return samples


def _nonnegative_two_term(xs, ys):
    """NNLS fit of ``ys = step + slope * xs`` with nonnegative coefficients.

    Returns ``((step, slope), rms, identified)``. ``identified`` is false when the design has rank one
    (constant xs): the two terms then trade off arbitrarily and are not separately measured. This is
    reported, not treated as a fit failure.
    """
    xs = np.asarray(xs, dtype=float)
    ys = np.asarray(ys, dtype=float)
    if len(xs) < 3 or len(xs) != len(ys):
        raise ValueError("fewer than three closed intervals")
    if not np.all(np.isfinite(xs)) or not np.all(np.isfinite(ys)):
        raise ValueError("Nonfinite service-level observation")
    if np.any(ys <= 0):
        raise ValueError("Nonpositive service-level interval mean")
    if np.ptp(xs) == 0:
        # A constant feature identifies only the total, not the split. One intercept is the
        # nonnegative least-squares solution; the slope is reported as zero and unidentified.
        step = float(nnls(np.ones((len(ys), 1)), ys)[0][0])
        rms = float(np.sqrt(np.mean((ys - step) ** 2)))
        return (step, 0.0), rms, False
    design = np.column_stack([np.ones_like(xs), xs])
    scale = np.maximum(np.linalg.norm(design, axis=0), 1e-12)
    scaled, _ = nnls(design / scale, ys)
    coefficients = scaled / scale
    rms = float(np.sqrt(np.mean((design @ coefficients - ys) ** 2)))
    identified = bool(np.linalg.matrix_rank(design / scale) == 2)
    return (float(coefficients[0]), float(coefficients[1])), rms, identified


def _prefill_compute_rate(rows):
    """Measure local prefill compute from queue-backed windows.

    ``vllm:prompt_tokens_by_source{source="local_compute"}`` is the work the P
    engine actually did; cache hits and external transfers are excluded by the
    recorder.  A one-second queue sample can be backed by no compute (the
    engine is waiting for a transfer or a free batch), so intervals are grouped
    into ten-second windows and a window contributes only when it both saw a
    queued request and made positive local progress.  The rate is the summed
    token delta divided by the summed window seconds, never the mean of
    per-window ratios.

    The caller must pass rows from one stable role interval.  ``observation_report``
    fits the node's declared initial role; an external role change during the
    learning interval is not represented here, so such a run must not trust this
    per-node rate.
    """
    rows = [row for row in rows
            if isinstance(row, dict) and isinstance(row.get("at"), (int, float))
            and isinstance(row.get("totals"), dict)]
    if not rows:
        return dict(tps=None, seconds=0.0, windows=0, valid=False,
                    reason="no prefill observation rows")

    def waiting(row):
        value = row["totals"].get("vllm:num_requests_waiting")
        return isinstance(value, (int, float)) and math.isfinite(value) and value > 0

    def compute(row):
        value = row["totals"].get(LOCAL_COMPUTE_TOTAL)
        return value if isinstance(value, (int, float)) and math.isfinite(value) else None

    if not any(compute(row) is not None for row in rows):
        return dict(tps=None, seconds=0.0, windows=0, valid=False,
                    reason="local_compute counter is absent")

    def prompt(row):
        value = row["totals"].get("vllm:prompt_tokens_total")
        return value if isinstance(value, (int, float)) and math.isfinite(value) else None

    def requests(row):
        value = row["totals"].get("vllm:request_success_total")
        return value if isinstance(value, (int, float)) and math.isfinite(value) else None

    buckets = {}
    tokens = seconds = 0.0
    windows = 0
    missing = False
    window_tokens = window_seconds = 0.0
    window_prompt = window_requests = 0.0
    queued = False
    previous = None
    for row in rows:
        if previous is not None:
            dt = row["at"] - previous["at"]
            left, right = compute(previous), compute(row)
            if not (0 < dt <= MAX_GAP_S):
                window_tokens = window_seconds = window_prompt = window_requests = 0.0
                queued = False
                previous = row
                continue
            if left is None or right is None:
                missing = True
                window_tokens = window_seconds = window_prompt = window_requests = 0.0
                queued = False
                previous = row
                continue
            delta = right - left
            prompt_left, prompt_right = prompt(previous), prompt(row)
            requests_left, requests_right = requests(previous), requests(row)
            if delta < 0:  # counter reset; do not mix it into a window
                window_tokens = window_seconds = window_prompt = window_requests = 0.0
                queued = False
                previous = row
                continue
            window_tokens += delta
            window_seconds += dt
            if (prompt_left is not None and prompt_right is not None
                    and requests_left is not None and requests_right is not None
                    and prompt_right >= prompt_left and requests_right >= requests_left):
                window_prompt += prompt_right - prompt_left
                window_requests += requests_right - requests_left
            queued = queued or waiting(previous) or waiting(row)
            if window_seconds >= COMPUTE_WINDOW_S:
                if window_tokens > 0 and queued:
                    tokens += window_tokens
                    seconds += window_seconds
                    windows += 1
                    if window_requests > 0:
                        prefix = window_prompt / window_requests
                        bucket = next((b for b in PREFIX_BUCKETS
                                       if prefix >= b[0] and (b[1] is None or prefix < b[1])), None)
                        if bucket is not None:
                            entry = buckets.setdefault((bucket[0], bucket[1]),
                                                       dict(tokens=0.0, seconds=0.0, windows=0))
                            entry["tokens"] += window_tokens
                            entry["seconds"] += window_seconds
                            entry["windows"] += 1
                window_tokens = window_seconds = window_prompt = window_requests = 0.0
                queued = False
        previous = row

    if window_seconds >= COMPUTE_WINDOW_S and window_tokens > 0 and queued:
        tokens += window_tokens
        seconds += window_seconds
        windows += 1
        if window_requests > 0:
            prefix = window_prompt / window_requests
            bucket = next((b for b in PREFIX_BUCKETS
                           if prefix >= b[0] and (b[1] is None or prefix < b[1])), None)
            if bucket is not None:
                entry = buckets.setdefault((bucket[0], bucket[1]),
                                           dict(tokens=0.0, seconds=0.0, windows=0))
                entry["tokens"] += window_tokens
                entry["seconds"] += window_seconds
                entry["windows"] += 1

    bucket_list = []
    for (lo, hi), entry in sorted(buckets.items()):
        bucket_list.append(dict(
            prefix_lo=lo, prefix_hi=hi,
            tps=(entry["tokens"] / entry["seconds"]
                 if entry["seconds"] > 0 and entry["windows"] >= MIN_BUCKET_WINDOWS
                 and entry["seconds"] >= MIN_BUCKET_S else None),
            seconds=entry["seconds"], windows=entry["windows"]))

    if missing and windows == 0:
        reason = "local_compute counter missing in some samples"
    elif windows < MIN_COMPUTE_WINDOWS or seconds < MIN_COMPUTE_S:
        reason = (f"only {windows} queue-backed compute window(s) / "
                  f"{seconds:.0f}s; need {MIN_COMPUTE_WINDOWS} / {MIN_COMPUTE_S:.0f}s")
    elif tokens <= 0:
        reason = "no positive local_compute tokens"
    else:
        return dict(tps=tokens / seconds, seconds=seconds, windows=windows,
                    valid=True, reason=None, buckets=bucket_list)
    return dict(tps=None, seconds=seconds, windows=windows, valid=False, reason=reason,
                buckets=bucket_list)


def fit_worker(rows, role):
    """One worker's service-level model for the role it served (``prefill`` or ``decode``)."""
    rows = [row for row in rows if isinstance(row, dict) and isinstance(row.get("totals"), dict)]
    if role == "prefill":
        ttft = _pick_histogram(rows, "vllm:time_to_first_token_seconds_sum",
                               "vllm:request_prefill_time_seconds_sum")
        samples = _delta_rows(rows, tokens_key="prompt", tokens_total="vllm:prompt_tokens_total",
                              count_key="vllm:request_success_total", mean_sum=ttft,
                              mean_count=ttft.replace("_sum", "_count"))
        if len(samples) < 3:
            raise ValueError("fewer than three closed prefill intervals")
        x = np.array([sample["tokens_per_request"] for sample in samples], dtype=float)
        y = np.array([sample["seconds"] for sample in samples], dtype=float)
        (step, per_new_token), residual, identified = _nonnegative_two_term(x, y)
        unidentified = ["s/causal attention pair", "s/restored token"]
        limitations = ["Service-level TTFT includes queueing inside the measured window."]
        if not identified:
            unidentified.append("s/step vs s/new token (constant prompt length)")
            limitations.append("Prompt length was constant across windows, so the step and the "
                               "per-token terms are not separately identified.")
        compute = _prefill_compute_rate(rows)
        if not compute["valid"]:
            limitations.append(f"Measured prefill compute rate unavailable: {compute['reason']}.")
        return dict(method=PREFILL_METHOD, origin="measured_service_level",
                    coefficients=[step, per_new_token, 0.0, 0.0],
                    tokens_per_step=float(np.mean(x)), restored_per_cached_token=0.0,
                    validation_rms_s=residual, intervals=len(samples),
                    identified=dict(step=identified, per_new_token=identified),
                    measured=dict(tokens_per_request_mean=float(np.mean(x)),
                                  ttft_mean_s=float(np.mean(y))),
                    prefill_compute_tps=compute["tps"],
                    prefill_compute_seconds=compute["seconds"],
                    prefill_compute_windows=compute["windows"],
                    prefill_compute_valid=compute["valid"],
                    prefill_compute_reason=compute["reason"],
                    prefill_compute_buckets=compute.get("buckets") or [],
                    unidentified_terms=unidentified, limitations=limitations)
    if role == "decode":
        tpot = _pick_histogram(rows, "vllm:inter_token_latency_seconds_sum",
                               "vllm:time_per_output_token_seconds_sum",
                               "vllm:request_time_per_output_token_seconds_sum")
        samples = _delta_rows(rows, tokens_key="generation",
                              tokens_total="vllm:generation_tokens_total",
                              count_key="vllm:request_success_total", mean_sum=tpot,
                              mean_count=tpot.replace("_sum", "_count"),
                              batch_key="vllm:num_requests_running")
        if len(samples) < 3:
            raise ValueError("fewer than three closed decode intervals")
        x = np.array([sample["batch"] for sample in samples], dtype=float)
        y = np.array([sample["seconds"] for sample in samples], dtype=float)
        (step, per_batch), residual, identified = _nonnegative_two_term(x, y)
        batch_support = sorted({1} | {int(round(float(value))) for value in x})
        return dict(method=DECODE_METHOD, origin="measured_service_level",
                    coefficients=[step, per_batch, 0.0], draft_tokens=1,
                    batch_support=batch_support, validation_rms_s=residual,
                    intervals=len(samples),
                    identified=dict(step=identified, per_batch=identified),
                    measured=dict(batch_mean=float(np.mean(x)), tpot_mean_s=float(np.mean(y))),
                    unidentified_terms=["s/expert fraction", "context length",
                                        "speculative acceptance"],
                    limitations=["Decode TPOT includes queueing and scheduling; context and "
                                 "speculative acceptance are not identified."])
    raise ValueError(f"unknown role {role!r}")


def _node_role(spec):
    """The node's declared initial role: a role string, or the worker dict the manager passes."""
    if isinstance(spec, str):
        return spec
    if isinstance(spec, dict):
        return spec.get("initial_role") or spec.get("role")
    return None


def _segment_rows(rows, segments, node, role):
    """Rows from the one calibration segment in which ``node`` served ``role``.

    A role-swapped calibration measures both roles on every node, but in disjoint segments.  Fitting
    across a segment boundary would mix two role counter families and is deliberately rejected.
    """
    matching = [segment for segment in segments
                if (segment.get("roles") or {}).get(node) == role
                and float(segment["end"]) > float(segment["start"])]
    if len(matching) != 1:
        raise ValueError("%s:%s is measured in %d calibration segments (expected one)"
                         % (node, role, len(matching)))
    segment = matching[0]
    selected = [row for row in rows
                if float(segment["start"]) <= row["at"] <= float(segment["end"])]
    if not selected:
        raise ValueError("%s:%s has no observations in segment %r"
                         % (node, role, segment.get("name", "?")))
    return selected, segment


def observation_report(*, loads_path, capacities: dict, roles: dict, start: float, end: float,
                       experts, top_k, prior: dict, reason: str, segments=None):
    """A fit report in the shape the controller reads, built from recorded observations.

    Without ``segments`` each physical node is fitted for the role it actually served in the
    learning interval; the other role is filled with a same-run donor, exactly like ``fit_bundle``.
    With ``segments`` (a role-swapped calibration) every node is fitted in the segment where it served
    prefill and in the segment where it served decode.  Each segment is fitted separately, so a swap
    boundary is never treated as one continuous counter interval.
    """
    by_url = read_records(loads_path)
    url_of_node = {node: worker["url"] for node, worker in roles.items()}
    node_role = {node: _node_role(roles.get(node)) for node in capacities}
    if segments is not None:
        segments = list(segments)
        if not segments:
            raise ValueError("calibration segments cannot be empty")
        for segment in segments:
            if not float(segment["start"]) <= float(segment["end"]):
                raise ValueError("calibration segment end must not precede its start")
            if not isinstance(segment.get("roles"), dict):
                raise ValueError("calibration segment needs a roles map")
            if any(node not in capacities for node in segment["roles"]):
                raise ValueError("calibration segment names a node outside capacities")
        if any(float(segment["start"]) < start or float(segment["end"]) > end for segment in segments):
            raise ValueError("calibration segment lies outside the learning interval")
    failures, workers = {}, {}
    for node, capacity in capacities.items():
        url = url_of_node.get(node)
        rows = by_url.get(url, [])
        inside = [row for row in rows if start <= row["at"] <= end] or rows
        entry = {key: capacity[key] for key in ("kv_capacity_tokens", "max_running_requests")
                 if key in capacity}
        roles_to_fit = ("prefill", "decode") if segments is not None else (node_role.get(node),)
        for role in roles_to_fit:
            try:
                if role not in ("prefill", "decode"):
                    raise ValueError("node has no declared initial role")
                source_rows = inside
                segment = None
                if segments is not None:
                    source_rows, segment = _segment_rows(rows, segments, node, role)
                model = fit_worker(source_rows, role)
                model["calibration_node"] = node
                if segment is not None:
                    model["calibration_segment"] = segment.get("name")
                entry[role] = dict(origin=model["origin"], models=[model])
            except ValueError as error:
                failures["%s:%s" % (node, role)] = str(error)
        workers[node] = entry
    if segments is not None and failures:
        raise ValueError("Observation fit incomplete: %r" % (failures,))
    # Donors are MODEL dicts, not worker entries: capacity.py reads profile['coefficients'] from
    # each element of worker[role]['models'].
    donors = {role: [worker[role]["models"][0] for worker in workers.values() if role in worker]
              for role in ("prefill", "decode")}
    if not workers or any(not donor for donor in donors.values()):
        raise ValueError("Observation fit incomplete: %r" % (failures,))
    for entry in workers.values():
        for role in ("prefill", "decode"):
            if role not in entry:
                entry[role] = dict(origin="same_run_role_prior", models=donors[role])
    limitations = [
        "Fitted from the engines' service-level counters, not SGLang scheduler step traces (%s)." % reason,
        "Prefill is a two-term fit (step, new token): attention-pair and restored-token terms are not identified.",
        "Decode is a two-term fit (step, batch): expert-fraction, context and speculative acceptance are not identified.",
        "Service-level means include queueing inside the measured window.",
        "One learning interval only; run-to-run spread is not characterized.",
    ]
    if segments is None:
        limitations.append("Only the initial role is measured on each physical node; the other role uses a same-run donor.")
    else:
        limitations.append("Both roles are measured on each physical node in disjoint role-swap segments; "
                           "segment boundaries and drain windows are excluded.")
    for node, entry in sorted(workers.items()):
        for role in ("prefill", "decode"):
            if entry[role]["origin"] != "measured_service_level":
                continue
            for model in entry[role]["models"]:
                limitations.extend("%s:%s %s" % (node, role, text)
                                   for text in model.get("limitations", []))
    return dict(workers=workers, fit_failures=failures, window_start=start, window_end=end,
                split_time=start + 0.7 * (end - start), experts=experts, top_k=top_k,
                parameters_frozen_after_warmup=True, prefill_shape_prior=prior,
                calibration_segments=segments,
                source="observation", source_reason=reason, limitations=limitations)