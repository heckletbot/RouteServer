# SPDX-FileCopyrightText: Copyright (c) 2026 The evolving-infra Authors
# SPDX-License-Identifier: MIT
"""The learning-end fit end to end, through the HTTP trace path: no engines, no GPU."""
import json
import math
from pathlib import Path
import random

import pytest

pytest.importorskip("scipy")

from evo_planner.planner_args import PlannerArgs
from evo_planner.observability.trace_server import serve_traces
from evo_planner.utils import save
from evo_planner.managers.split_controller import SplitController
from evo_planner.perf_model import calibration

from planner_support import restore_record, router_snapshot


def free_port():
    import socket
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]



TRUE_P = [0.09, 4.3e-5, 1.5e-10, 4.0e-7]  # s/step, s/new token, s/pair, s/restored token



TRUE_D = [0.009, 7.0e-4, 0.011]  # s, s/request, s * expert fraction



EXPERTS, TOP_K, DRAFT = 256, 6, 6



def write_jsonl(path: Path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(json.dumps(r) + "\n" for r in rows))



def synth_prefill(rng, t0, t1, replicas=4):
    """Busy episodes of one-request chunked forwards with cached prefixes and host restores."""
    steps, reqs, restores = [], [], []
    t, it = t0, 0
    while t < t1:
        for k in range(rng.randint(3, 10)):
            n, h = rng.randint(512, 8192), rng.choice([0, rng.randint(1024, 65536)])
            restored = int(h * rng.uniform(0.0, 0.6))
            pairs = n * h + n * (n + 1) // 2
            dur = (TRUE_P[0] + TRUE_P[1] * n + TRUE_P[2] * pairs + TRUE_P[3] * restored) * rng.uniform(0.98, 1.02)
            it += 1
            steps.append(dict(forward_iter=it, ts=t + dur, launch_mono=t, dur_ms=dur * 1e3, mode="extend", bs=1,
                              after_idle=k == 0, new_prefill_tokens=n, decode_tokens=0, spec_num_draft_tokens=None,
                              launch_bs=1, launch_seq_lens_sum=n + h, prefill_attention_pairs=pairs,
                              launch_context_source="batch_sum"))
            reqs.append(dict(rid=f"r{it}", ts=t + dur, input_len=n + h, output_len=1, cached_tokens=h,
                             prefill_iters=[it], requested_output_len=1, decode_ct=0, spec_verify_ct=0))
            restores.append((t, restored * replicas))
            t += dur
        t += rng.uniform(0.3, 2.0)
    return steps, reqs, restores



def synth_decode(rng, t0, t1):
    steps, t, it = [], t0, 0
    while t < t1:
        b, first = rng.choice([4, 8, 16, 32, 64, 96, 128, 192]), True
        stop = t + rng.uniform(20, 60)
        while t < stop:
            frac = -math.expm1(b * DRAFT * math.log1p(-TOP_K / EXPERTS))
            dur = (TRUE_D[0] + TRUE_D[1] * b + TRUE_D[2] * frac) * rng.uniform(0.98, 1.02)
            it += 1
            steps.append(dict(forward_iter=it, ts=t + dur, launch_mono=t, dur_ms=dur * 1e3, mode="decode", bs=b,
                              after_idle=first, new_prefill_tokens=0, decode_tokens=int(b * 3.5),
                              spec_num_draft_tokens=DRAFT, launch_bs=b, launch_seq_lens_sum=b * 30000,
                              prefill_attention_pairs=None, launch_context_source="batch_sum"))
            t, first = t + dur, False
        t += rng.uniform(1, 5)
    return steps



def test_fit_recovers_dsv4_models_through_the_http_trace_path(tmp_path, monkeypatch):
    rng = random.Random(7)
    t0, learning = 1_700_000_000.0, 1800
    host_root, run, scratch = tmp_path / "host", tmp_path / "run", tmp_path / "scratch"
    port = free_port()
    workers = [dict(node=f"node{i}", idx=i, name=f"w0{i}", host=0, ip="127.0.0.1", url=f"http://127.0.0.1:{30000 + i}",
                    trace_url=f"http://127.0.0.1:{port}", initial_role="prefill" if i < 2 else "decode")
               for i in range(4)]
    counters = {}
    for w in workers:
        folder = host_root / w["name"]
        if w["initial_role"] == "prefill":
            steps, reqs, restores = synth_prefill(rng, t0 - 20, t0 + learning + 30)
            counters[w["idx"]] = restores
        else:
            steps, reqs = synth_decode(rng, t0 - 20, t0 + learning + 30), []
        write_jsonl(folder / "iter_trace.dp0_pp0.pid100.jsonl", steps)
        write_jsonl(folder / "req_trace.dp0_pp0.pid100.jsonl", reqs)
    # Controller-side restore telemetry every 3 s, P workers only.
    rows, t = [], t0 - 15
    while t < t0 + learning + 25:
        for idx, restores in counters.items():
            rows.append(restore_record(t, sum(v for at, v in restores if at <= t), node=idx))
        t += 3
    write_jsonl(run / "restore-observations.jsonl", rows)
    # Clock: fixed reference offset 0, exchanges every 300 s bracketing the learning interval.
    save(run / "clock-reference.json", dict(at=t0 - 60, offsets_s={"0": 0.0}))
    for k in range(8):
        at_ns = int((t0 - 60 + 300 * k) * 1e9)
        save(run / "diagnostics" / f"clock-offsets-{at_ns}.json", dict(at=at_ns / 1e9, nodes=[dict(
            node=0, host="127.0.0.1", roundtrip_s=0.001, controller_before_ns=at_ns, controller_after_ns=at_ns + 10**6,
            worker_minus_controller_s=0.0, lower_s=-0.0005, upper_s=0.0005)]))
    save(run / "learning-start.json", dict(start_wall=t0))
    save(run / "worker-capacities.json", {w["node"]: dict(kv_capacity_tokens=6461440, max_running_requests=256, tp_size=4)
                                             for w in workers})
    args = PlannerArgs(prefill_shape_prior="dsv4-flash-h200-tp4", router_url="http://router", role_control_token_file="t",
                       run_dir=str(run), scratch_dir=str(scratch), backend="sglang",
                       hosts=[dict(index=0, ip="127.0.0.1")], workers=workers, trace_port=port)
    monkeypatch.setattr(calibration, "served_experts", lambda urls: (EXPERTS, TOP_K))
    server = serve_traces(str(host_root), port)
    try:
        report = calibration.calibrate(args)
    finally:
        server.shutdown()
    assert report["fit_failures"] == {} and (run / "calibration" / "report.json").exists()
    assert (report["experts"], report["top_k"]) == (EXPERTS, TOP_K)
    for node in ("node0", "node1"):
        p = report["workers"][node]["prefill"]
        assert p["origin"] == "measured" and p["models"][0]["method"] == "per_node_four_term_nnls"
        coef = p["models"][0]["coefficients"]
        # 60-s window sums identify the step and token terms; pair and restore trade off against them,
        # so check those through the held-out window predictions.
        assert all(abs(c / t - 1) < 0.15 for c, t in zip(coef[:2], TRUE_P[:2])), coef
        errors = p["models"][0]["errors"]
        assert errors["total_relative"] < 0.05 and errors["p95_relative"] < 0.15, errors
        assert report["workers"][node]["decode"]["origin"] == "same_run_role_prior"
    for node in ("node2", "node3"):
        d = report["workers"][node]["decode"]
        assert d["origin"] == "measured" and d["models"][0]["draft_tokens"] == DRAFT
        assert all(abs(c / t - 1) < 0.1 for c, t in zip(d["models"][0]["coefficients"], TRUE_D)), d["models"][0]
    # The controller accepts this fit for the 16-worker-style node map and evaluates a decision.
    urls = {w["node"]: w["url"] for w in workers}
    roles = {w["url"]: w["initial_role"] for w in workers}
    def snap(n, pop):
        work = dict(requests=n, input_tokens=n * 40000, uncached_tokens=n * 4000,
                    causal_attention_pairs=n * (4000 * 36000 + 4000 * 4001 / 2), output_tokens=n * 600,
                    verified_output_tokens=n * 600, verify_steps=n * 170)
        return router_snapshot(roles, {w["url"]: [pop, 0, 0] for w in workers if w["initial_role"] == "decode"},
                               completed=work)
    samples = [dict(at=float(3 * k), snapshot=snap(k * 2, 40)) for k in range(0, 201)]
    controller = SplitController(report, urls, samples[0]["snapshot"], experts=EXPERTS, top_k=TOP_K)
    decision = controller.propose(samples)
    assert decision["rule"] == "minute_standard_error" and decision["slices"] == 10
    assert decision["action"] in ("hold", "switch")


def _backend_args(tmp_path, backend):
    run = tmp_path / "run"
    run.mkdir()
    save(run / "learning-start.json", dict(start_wall=1_700_000_000.0))
    save(run / "worker-capacities.json", {"node0": dict(kv_capacity_tokens=1000, max_running_requests=8, tp_size=2)})
    worker = dict(node="node0", idx=0, name="w00", host=0, ip="127.0.0.1",
                  url="http://127.0.0.1:9000", trace_url="http://127.0.0.1:9001", initial_role="prefill")
    return PlannerArgs(prefill_shape_prior="dsv4-flash-h200-tp4", router_url="http://router",
                       role_control_token_file="t", run_dir=str(run), scratch_dir=str(tmp_path / "scratch"),
                       backend=backend, hosts=[dict(index=0, ip="127.0.0.1")], workers=[worker])


def test_vllm_backend_skips_the_trace_path(tmp_path, monkeypatch):
    args = _backend_args(tmp_path, "vllm")
    monkeypatch.setattr(calibration, "served_experts", lambda urls: (8, 2))
    seen = {}

    def observation_report(**kwargs):
        seen.update(kwargs)
        return dict(workers={}, source="observation", source_reason=kwargs["reason"], limitations=[])

    monkeypatch.setattr(calibration, "observation_report", observation_report)
    monkeypatch.setattr(calibration, "capture_interval",
                        lambda *a, **k: (_ for _ in ()).throw(AssertionError("trace must not run")))
    report = calibration.calibrate(args)
    assert report["backend"] == "vllm"
    assert report["source"] == "observation"
    assert seen["reason"] == "backend=vllm"
    assert seen["segments"] is None

    segments = [dict(name="A", start=1_700_000_000.0, end=1_700_000_900.0,
                     roles={"node0": "prefill"}),
                dict(name="B", start=1_700_000_920.0, end=1_700_001_800.0,
                     roles={"node0": "decode"})]
    save(Path(args.run_dir) / "calibration" / "segments.json", segments)
    calibration.calibrate(args)
    assert seen["segments"] == segments


def test_step_events_backend_reads_one_run_and_writes_the_report(tmp_path, monkeypatch):
    run = tmp_path / "run"
    run.mkdir()
    start = 1_700_000_000.0
    save(run / "learning-start.json", dict(start_wall=start))
    workers = [dict(node="node0", idx=0, name="w00", host=0, ip="127.0.0.1",
                    url="http://127.0.0.1:9000", trace_url="http://127.0.0.1:9001",
                    initial_role="prefill"),
               dict(node="node1", idx=1, name="w01", host=0, ip="127.0.0.1",
                    url="http://127.0.0.1:9001", trace_url="http://127.0.0.1:9001",
                    initial_role="decode")]
    save(run / "worker-capacities.json",
         {"node0": dict(kv_capacity_tokens=1000, max_running_requests=8, tp_size=2),
          "node1": dict(kv_capacity_tokens=1000, max_running_requests=8, tp_size=2)})
    rows = []
    for step in range(12):
        at = start + step * 60 + 2
        rows.append(dict(schema="va32.step.v1", worker_id="p0", engine_index=0, boot_id="b0",
                         step_id=step + 1, role="prefill", scheduled_at_unix_ns=int(at * 1e9),
                         _recv_unix_ns=int((at + .001) * 1e9),
                         schedule_to_result_ms=100 + step * 10, context_requests=1,
                         context_tokens=100 + step * 10, generation_requests=0, generation_tokens=0))
        rows.append(dict(schema="va32.step.v1", worker_id="d0", engine_index=0, boot_id="b0",
                         step_id=step + 1, role="decode", scheduled_at_unix_ns=int((at + 1) * 1e9),
                         _recv_unix_ns=int((at + 1.001) * 1e9),
                         schedule_to_result_ms=50 + step * 5, context_requests=1,
                         context_tokens=1, generation_requests=2 + step, generation_tokens=8))
    events = run / "step-events.jsonl"
    events.write_text("".join(json.dumps(row) + "\n" for row in rows))
    args = PlannerArgs(prefill_shape_prior="dsv4-flash-h200-tp4", router_url="http://router",
                       role_control_token_file="t", run_dir=str(run), scratch_dir=str(tmp_path / "scratch"),
                       backend="step_events", hosts=[dict(index=0, ip="127.0.0.1")],
                       workers=workers, step_events_jsonl=str(events))
    monkeypatch.setattr(calibration, "served_experts", lambda urls: (8, 2))
    report = calibration.calibrate(args)
    assert report["backend"] == "step_events" and report["source"] == "step_events"
    assert report["clock_audit"] is None and report["hold"] is False
    assert (run / "calibration" / "report.json").exists()
    assert report["workers"]["node0"]["prefill"]["origin"] == "measured"
    assert report["workers"]["node0"]["decode"]["origin"] == "same_run_role_donor"


def test_sglang_backend_does_not_silently_fall_back(tmp_path, monkeypatch):
    args = _backend_args(tmp_path, "sglang")
    monkeypatch.setattr(calibration, "served_experts", lambda urls: (8, 2))
    monkeypatch.setattr(calibration, "capture_interval",
                        lambda *a, **k: (_ for _ in ()).throw(ValueError("no trace stream")))
    with pytest.raises(RuntimeError, match="backend=sglang"):
        calibration.calibrate(args)
