"""End-to-end controller test: real fit subprocess and real HTTP CAS against a small test router.

The only fakes are the router HTTP server and the inference engines (no vLLM); the planner's fit,
report loading, window checks, scoring, role intent and CAS confirmation are the production paths.
"""
import json
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import pytest

from evo_planner.managers import planner_manager, split_controller
from evo_planner.planner_args import PlannerArgs

WALL0 = 1_700_000_000.0
WORKERS = [
    dict(node=f"node{i}", idx=i, name=f"w{i}", host=0, ip="127.0.0.1",
         url=f"http://127.0.0.1:9{i:03d}", trace_url="http://127.0.0.1:19412",
         initial_role="prefill" if i < 2 else "decode", kv_capacity_tokens=2_000_000,
         max_running_requests=256, tp_size=2, context_limit_tokens=32768,
         step_events_worker_id=f"node{i}", step_events_engine_index=i)
    for i in range(4)
]
URLS = [w["url"] for w in WORKERS]
WORK = dict(requests=100, input_tokens=1_200_000, uncached_tokens=800_000,
            causal_attention_pairs=10_000_000, output_tokens=800,
            verified_output_tokens=800, verify_steps=100)


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def event(worker, step, at, context, batch):
    p = worker["initial_role"] == "prefill"
    service = (0.02 + 0.0002 * context) if p else (0.01 + 0.002 * batch)
    return dict(schema="va32.step.v1", worker_id=worker["step_events_worker_id"],
                engine_index=worker["step_events_engine_index"], boot_id=f"boot-{worker['node']}",
                step_id=step, scheduled_at_unix_ns=int(at * 1e9),
                schedule_to_result_ms=service * 1000, role=worker["initial_role"],
                hostname="127.0.0.1", pid=1, kv_role="kv_both",
                context_requests=1 if p else 0, context_tokens=context if p else 0,
                generation_requests=0 if p else batch,
                generation_tokens=0 if p else batch * 7,
                dropped_total=0, queue_depth=0)


class State:
    def __init__(self):
        self.roles = {w["url"]: w["initial_role"] for w in WORKERS}
        self.epoch = "e2e"
        self.revision = 0
        self.puts = []
        self.work = {k: 0 for k in WORK}

    def snapshot(self, now):
        elapsed = max(0.0, now - (WALL0 + 1000))
        n = int(elapsed)
        self.work["requests"] = 2 * n
        self.work["input_tokens"] = 2400 * n
        self.work["uncached_tokens"] = 1000 * n
        self.work["causal_attention_pairs"] = 20000 * n
        self.work["output_tokens"] = 8 * n
        self.work["verified_output_tokens"] = 8 * n
        self.work["verify_steps"] = n
        return dict(assignment=dict(epoch=self.epoch, revision=self.revision,
                                    roles=dict(self.roles)),
                    completed_workload=dict(self.work),
                    decode_population=dict(fields=["p_completed", "p_pending", "unknown"],
                                           workers={u: [4, 0, 0] for u, r in self.roles.items()
                                                    if r == "decode"}),
                    draining={})

    def window(self, start, end, slice_secs):
        count = max(1, int(round((end - start) / slice_secs)))
        slices = []
        for i in range(count):
            left, right = start + i * slice_secs, start + (i + 1) * slice_secs
            part = {k: v / count for k, v in WORK.items()}
            slices.append(dict(index=i, start=left, end=right, observed=True, complete=True,
                               work=part, population=dict(p_completed=4., p_pending=0.,
                                                          potential=4., covered_s=slice_secs)))
        return dict(schema="route_server.planner.window.v1", start=start, end=end,
                    slice_secs=slice_secs, assignment=dict(epoch=self.epoch, revision=self.revision,
                                                           roles=dict(self.roles)),
                    draining=False, work=dict(WORK),
                    population=dict(p_completed=4., p_pending=0., potential=4., covered_s=end - start),
                    coverage=dict(observed_s=end - start, missing_s=0.,
                                  samples=max(2, int(end - start)), complete=True),
                    slices=slices)


class Handler(BaseHTTPRequestHandler):
    state = None
    token = "secret"

    def log_message(self, *args):
        pass

    def send(self, code, payload):
        body = json.dumps(payload).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def authorized(self):
        if self.headers.get("Authorization") != f"Bearer {self.token}":
            self.send(401, dict(error="unauthorized"))
            return False
        return True

    def do_GET(self):
        now = WALL0 + self.server.clock()
        u = urlparse(self.path)
        if u.path == "/symmetric_pd/backend/loads":
            return self.send(200, dict(workers={x: dict(active_prefill_reqs=0,
                                                           unknown_prefill_reqs=0) for x in URLS}))
        if not self.authorized():
            return
        if u.path == "/symmetric_pd/roles":
            return self.send(200, self.state.snapshot(now))
        if u.path == "/symmetric_pd/window":
            q = parse_qs(u.query)
            return self.send(200, self.state.window(float(q["start"][0]), float(q["end"][0]),
                                                    float(q["slice_secs"][0])))
        self.send(404, dict(error="not found"))

    def do_PUT(self):
        if not self.authorized():
            return
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.state.puts.append(body)
        a = dict(epoch=self.state.epoch, revision=self.state.revision, roles=dict(self.state.roles))
        if [body["epoch"], body["revision"], body["expected"]] != [a["epoch"], a["revision"], a["roles"]]:
            return self.send(409, dict(error="conflict"))
        self.state.roles = dict(body["desired"])
        self.state.revision += 1
        self.send(200, dict(assignment=dict(epoch=self.state.epoch, revision=self.state.revision,
                                           roles=dict(self.state.roles)), draining={}))


class Clock:
    def __init__(self):
        self.m = 0.0

    def monotonic(self):
        return self.m

    def time(self):
        return WALL0 + self.m

    def sleep(self, seconds):
        self.m += seconds


@pytest.fixture
def e2e(tmp_path, monkeypatch):
    run = tmp_path / "run"
    run.mkdir()
    (tmp_path / "token").write_text("secret\n")
    model = tmp_path / "model"
    model.mkdir()
    (model / "config.json").write_text(json.dumps(dict(n_routed_experts=8,
                                                       num_experts_per_tok=2)))
    monkeypatch.setenv("EVOLVING_INFRA_PLANNER_MODEL_CONFIG", str(model))
    events = run / "step-events.jsonl"
    rows = []
    # Every worker emits one event per 10 s; each 60 s slice has one context/batch.
    for i in range(0, 300):
        at = WALL0 + 1000 + i * 10
        ctx = 2000 + 500 * ((i // 6) % 20)
        batch = 1 + (i // 6) % 24
        for w in WORKERS:
            rows.append(event(w, i + 1, at, ctx, batch))
    events.write_text("\n".join(json.dumps(r) for r in rows) + "\n")

    clock = Clock()
    fake_time = type("T", (), dict(monotonic=clock.monotonic, time=clock.time, sleep=clock.sleep))
    for module in (planner_manager, split_controller):
        monkeypatch.setattr(module, "time", fake_time)

    class FakeClock:
        def __init__(self, *a):
            pass

        def observe(self):
            return dict(at=clock.time(), nodes=[])

    class SyncFuture:
        def __init__(self, fn, *a, **k):
            try:
                self.value, self.error = fn(*a, **k), None
            except Exception as e:  # noqa: BLE001
                self.value, self.error = None, e

        def done(self):
            return True

        def result(self, timeout=None):
            if self.error:
                raise self.error
            return self.value

    class SyncPool:
        def __init__(self, *a, **k):
            pass

        def submit(self, fn, *a, **k):
            return SyncFuture(fn, *a, **k)

        def shutdown(self, *a, **k):
            pass

    monkeypatch.setattr(planner_manager, "Clock", FakeClock)
    monkeypatch.setattr(planner_manager, "ThreadPoolExecutor", SyncPool)
    monkeypatch.setattr(planner_manager, "Mirror", lambda *a: None)

    port = free_port()
    state = State()
    handler = type("H", (Handler,), dict(state=state, token="secret"))
    server = ThreadingHTTPServer(("127.0.0.1", port), handler)
    server.clock = clock.monotonic
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        args = PlannerArgs(
            router_url=f"http://127.0.0.1:{port}",
            role_control_token_file=str(tmp_path / "token"),
            run_dir=str(run), scratch_dir=str(tmp_path / "scratch"),
            hosts=[dict(index=0, ip="127.0.0.1")], workers=WORKERS,
            backend="step_events", disable_load_observation=True,
            step_events_jsonl=str(events), step_events_min_slices=3,
            learning_secs=240., decision_period_secs=180., slice_secs=60.,
            post_switch_exclusion_secs=1., router_poll_interval_secs=10.,
            cold_start_max_wait_secs=900., switch_standard_errors=1.,
            prefill_shape_prior="dsv4-flash-h200-tp4")
        loop = planner_manager.PlannerManager(args)
        deadline = time.time() + 60
        while time.time() < deadline:
            loop.poll()
            clock.m += args.router_poll_interval_secs
            if state.revision or loop.fit_failed:
                break
            time.sleep(0.01)
        yield run, state, loop
        loop.log.close()
        loop.observations.close()
    finally:
        server.shutdown()
        server.server_close()


def test_real_fit_and_active_cas(e2e):
    run, state, loop = e2e
    rows = [json.loads(l) for l in (run / "role-decisions.jsonl").read_text().splitlines()]
    names = [r["event"] for r in rows]
    assert "warmup_fit_started" in names
    assert "fit_report_loaded" in names, names[-20:]
    assert loop.report_hold is False
    assert (run / "calibration" / "report.json").exists()
    assert state.puts, names[-20:]
    assert names.count("role_update_intent") == 1
    assert names.count("role_update_confirmed") == 1
    assert state.revision == 1
    print("REPORT", loop.report_source, loop.report_sha)
    for r in rows:
        if r["event"] in ("fit_report_loaded", "role_update_intent", "role_update_confirmed"):
            print(r)