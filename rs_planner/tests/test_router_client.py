# SPDX-FileCopyrightText: Copyright (c) 2026 The evolving-infra Authors
# SPDX-License-Identifier: MIT
"""The RouteServer window read is one authenticated GET with the decision interval."""
import io
import json
from unittest import mock
from urllib.error import HTTPError

from evo_planner import router_client


def test_window_client_gets_one_authenticated_slice_batch():
    body = {"schema": "route_server.planner.window.v1", "start": 100., "end": 700., "slice_secs": 60.}
    with mock.patch.object(router_client, "open_url",
                           return_value=io.BytesIO(json.dumps(body).encode())) as opened:
        got = router_client.WindowClient("http://router:8004/", "/symmetric_pd/window",
                                         "secret", lambda row: None).request(100., 700., 60.)
    assert got == body
    request = opened.call_args.args[0]
    assert request.method == "GET"
    assert request.full_url == ("http://router:8004/symmetric_pd/window"
                                "?start=100.000&end=700.000&slice_secs=60.000")
    assert request.get_header("Authorization") == "Bearer secret"


def test_window_client_journals_a_conflict_and_raises():
    journal = []
    error = HTTPError("http://router/window", 409, "Conflict", {},
                      io.BytesIO(b'{"error":"window_unavailable","detail":"missing coverage"}'))
    with mock.patch.object(router_client, "open_url", side_effect=error):
        try:
            router_client.WindowClient("http://router", "/window", "secret",
                                       journal.append).request(100., 700., 60.)
        except HTTPError:
            pass
        else:
            raise AssertionError("an unavailable window must not look usable")
    assert journal == [{"event": "router_window_http_error", "status": 409,
                        "reason": "Conflict",
                        "response_body": '{"error":"window_unavailable","detail":"missing coverage"}'}]