# SPDX-FileCopyrightText: Copyright (c) 2026 The evolving-infra Authors
# SPDX-License-Identifier: MIT
import importlib.util
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "calibration_probe.py"
SPEC = importlib.util.spec_from_file_location("calibration_probe", SCRIPT)
probe = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(probe)


class _Server:
    def __init__(self, fail=False):
        self.requests = []
        self.active = 0
        self.peak = 0
        self.lock = threading.Lock()
        outer = self
        self.fail = fail

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                payload = json.loads(self.rfile.read(length) or b"{}")
                with outer.lock:
                    outer.requests.append(payload)
                    outer.active += 1
                    outer.peak = max(outer.peak, outer.active)
                import time
                time.sleep(.01)
                with outer.lock:
                    outer.active -= 1
                if outer.fail:
                    self.send_response(500)
                    self.end_headers()
                    return
                content = payload["messages"][0]["content"]
                body = json.dumps({"choices": [{"message": {"content": "ok"}}],
                                   "usage": {"prompt_tokens": len(content.split()),
                                             "completion_tokens": 1}}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    @property
    def url(self):
        return f"http://127.0.0.1:{self.server.server_port}"

    def close(self):
        self.server.shutdown()
        self.server.server_close()


def test_probe_sends_prefix_warms_and_decode_batches(tmp_path, capsys):
    server = _Server()
    try:
        status = probe.main(["--base-url", server.url, "--passes", "1",
                             "--p-prefixes", "1024,8192", "--p-new-tokens", "2048",
                             "--p-requests", "1", "--p-concurrency", "2",
                             "--d-concurrencies", "2", "--d-requests", "3",
                             "--d-input", "4096", "--d-output", "128",
                             "--output", str(tmp_path / "probe.json")])
    finally:
        server.close()
    assert status == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["p_requests"] == 2 and payload["d_requests"] == 3
    assert payload["passes"] == 1
    assert server.peak <= 5  # P and D run concurrently; D concurrency is 2, P is 1
    assert len(server.requests) == 4 + 3
    contents = [r["messages"][0]["content"] for r in server.requests]
    p_contents = [content for content in contents
                  if content.startswith("prefix") or content.startswith("new")]
    d_contents = [content for content in contents if content.startswith("decode")]
    assert len(p_contents) == 4 and len(d_contents) == 3
    assert sum("new" not in content for content in p_contents) == 2  # one warm per prefix
    assert all("prefix" in content and "new" in content
               for content in p_contents if "new" in content)
    d_requests = [request for request in server.requests
                  if request["messages"][0]["content"].startswith("decode")]
    assert all(request["max_tokens"] == 128 for request in d_requests)
    assert (tmp_path / "probe.json").exists()


def test_probe_dry_run_does_not_contact_the_server(tmp_path, capsys):
    server = _Server()
    try:
        status = probe.main(["--base-url", server.url, "--dry-run"])
    finally:
        server.close()
    assert status == 0
    assert server.requests == []
    assert json.loads(capsys.readouterr().out)["dry_run"] is True


def test_probe_reports_failed_requests_without_inventing_usage(capsys):
    server = _Server(fail=True)
    try:
        status = probe.main(["--base-url", server.url, "--passes", "1",
                             "--p-prefixes", "1024", "--d-concurrencies", "1",
                             "--d-requests", "1"])
    finally:
        server.close()
    assert status == 2
    payload = json.loads(capsys.readouterr().out)
    assert payload["errors"] and payload["p_requests"] == 0 and payload["d_requests"] == 0