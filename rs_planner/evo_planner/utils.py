# SPDX-FileCopyrightText: Copyright (c) 2026 The evolving-infra Authors
# SPDX-License-Identifier: MIT
"""Helpers shared across the planner: JSON files, HTTP without proxies, and a number check."""
import json
import math
from pathlib import Path
import urllib.request

# Every planner request goes to a cluster-internal endpoint (router, engines, trace servers), so none of them is
# sent through a proxy configured in the environment.
_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def open_url(request, timeout):
    """Open a URL string or a ``urllib.request.Request`` without any proxy."""
    return _OPENER.open(request, timeout=timeout)


def http_json(url: str, timeout: float = 10, headers: dict | None = None):
    request = urllib.request.Request(url, headers=headers or {})
    with open_url(request, timeout) as response:
        return json.loads(response.read())


def save(path: Path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=2) + "\n")
    tmp.replace(path)


def complete_lines(stream, limit=None):
    """Newline-terminated lines from the stream position up to byte `limit` (default: the end).

    The first incomplete line ends the read: a live writer may not have finished it.
    """
    while True:
        line = stream.readline(-1 if limit is None else limit - stream.tell())
        if not line.endswith(b'\n'):
            return
        yield line


def json_lines(path):
    with Path(path).open('rb') as stream:
        for line in complete_lines(stream):
            yield json.loads(line)


# Prometheus text exposition, as every engine and the router export it. A metric name is the text before
# the label set; labels are only needed for vLLM's cache_config_info. Values must be finite: NaN/Inf are
# dropped rather than propagated into a fit or a counter delta.
def parse_prometheus(text):
    """Yield ``(name, labels, value)`` for every finite sample of a Prometheus text payload."""
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith('#'):
            continue
        parts = line.split()
        if len(parts) < 2:
            continue
        head, raw = parts[0], parts[1]
        try:
            value = float(raw)
        except ValueError:
            continue
        if not math.isfinite(value):
            continue
        if '{' in head and head.endswith('}'):
            name, body = head.split('{', 1)
            labels = {k: v for k, v in _LABEL.findall(body)}
            labels = {k: _unescape_label(v) for k, v in labels.items()}
        else:
            name, labels = head, {}
        yield name, labels, value


def prometheus_totals(text):
    """Sum every series of every metric by name (labeled counters export one series per label value)."""
    totals = {}
    for name, _, value in parse_prometheus(text):
        totals[name] = totals.get(name, 0.0) + value
    return totals


import re as _re

_LABEL = _re.compile(r'([A-Za-z_][A-Za-z0-9_]*)="((?:[^"\\]|\\.)*)"')


def _unescape_label(value):
    return (value.replace('\\n', '\n').replace('\\"', '"').replace('\\\\', '\\'))


def positive(value, name):
    if isinstance(value, bool) or not math.isfinite(value) or value <= 0:
        raise ValueError('Nonpositive/nonfinite ' + name)
    return value
