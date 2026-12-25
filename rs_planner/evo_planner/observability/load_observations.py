# SPDX-FileCopyrightText: Copyright (c) 2026 The evolving-infra Authors
# SPDX-License-Identifier: MIT
"""Service-level load observations: every worker's ``/metrics`` scraped once per period.

vLLM exports the counters and histograms the observation fit needs, but no SGLang scheduler step
traces. This module records one JSON line per worker scrape (``load-observations.jsonl``) and reads
the records back for ``perf_model.observation_fit``. A failed scrape is recorded, not raised: a fit
can then exclude that window instead of losing the whole learning interval.

The keep list is the delivered fix: vLLM-ascend 0.32 exports
``vllm:inter_token_latency_seconds`` and ``vllm:request_time_per_output_token_seconds``; a recorder
that kept only the old ``vllm:time_per_output_token_seconds`` left the decode fit with zero samples.

``vllm:prompt_tokens_by_source`` is kept source-by-source: ``local_compute`` is the P engine's own
prefill work, while ``local_cache_hit`` and ``external_kv_transfer`` are not.  Summing those labels
would make a P-compute rate too large.
"""
from concurrent.futures import ThreadPoolExecutor
import json
import math
from pathlib import Path
import threading
import time

from evo_planner import envs
from evo_planner.utils import open_url, parse_prometheus

# A metric is kept when its base name equals a prefix or continues it with ``_sum`` / ``_count``.
# Histogram buckets are dropped: the fit needs the sum and the count, not each le-bucket.
KEEP_PREFIXES = (
    "vllm:time_to_first_token_seconds",
    "vllm:time_per_output_token_seconds",
    "vllm:inter_token_latency_seconds",
    "vllm:request_time_per_output_token_seconds",
    "vllm:e2e_request_latency_seconds",
    "vllm:prompt_tokens_total",
    "vllm:prompt_tokens_by_source",
    "vllm:generation_tokens_total",
    "vllm:request_success_total",
    "vllm:prefix_cache_hits_total",
    "vllm:prefix_cache_queries_total",
    "vllm:num_requests_running",
    "vllm:num_requests_waiting",
    "vllm:kv_cache_usage_perc",
)

# vLLM labels prompt tokens by where they came from.  Only local_compute is
# work the P engine actually performed; cache hits and external transfers are
# not prefill compute.  Keep the source label in a synthetic key so the
# generic by-name summation below cannot merge the three series.
PROMPT_BY_SOURCE = "vllm:prompt_tokens_by_source"
LOCAL_COMPUTE_TOTAL = PROMPT_BY_SOURCE + "_total.local_compute"


def _prompt_source(name):
    """True for the base metric and for Prometheus' ``_total`` exposition suffix."""
    return name in (PROMPT_BY_SOURCE, PROMPT_BY_SOURCE + "_total")


def filtered_totals(text):
    """Sum every kept series by name; labeled counters export one series per label value.

    ``vllm:prompt_tokens_by_source`` additionally keeps each source under its
    own key: the generic sum is retained for the usual counter invariant, but
    P compute must use ``local_compute`` alone, not cache hits and external
    transfers.
    """
    totals = {}
    for name, labels, value in parse_prometheus(text):
        if not _keep(name):
            continue
        totals[name] = totals.get(name, 0.0) + value
        if _prompt_source(name):
            source = labels.get("source")
            if source:
                key = f"{PROMPT_BY_SOURCE}_total.{source}"
                totals[key] = totals.get(key, 0.0) + value
    return totals


def _keep(name):
    if name.endswith("_bucket"):
        return False
    for prefix in KEEP_PREFIXES:
        if name == prefix or name.startswith(prefix + "_"):
            return True
    return False


class LoadObservation(threading.Thread):
    """Scrape every worker's ``/metrics`` every period, one append-only record per worker."""

    def __init__(self, workers: list[dict], path: Path, period_s: float):
        super().__init__(daemon=True)
        self.workers, self.path, self.period = workers, Path(path), period_s
        self.halt, self.error = threading.Event(), None

    def scrape(self, worker):
        at = time.time()
        record = dict(at=at, worker=worker["url"], node=worker["node"])
        try:
            with open_url(worker["url"].rstrip("/") + "/metrics",
                          envs.EVOLVING_INFRA_PLANNER_METRICS_TIMEOUT_SECS) as response:
                text = response.read().decode(errors="replace")
            record["totals"] = filtered_totals(text)
        except Exception as error:  # noqa: BLE001 - recorded; the fit excludes windows without records
            record.update(totals={}, errors=dict(metrics=repr(error)))
        return record

    def run(self):
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            with self.path.open("a", buffering=1) as out, \
                    ThreadPoolExecutor(len(self.workers)) as pool:
                while not self.halt.is_set():
                    began = time.monotonic()
                    for record in pool.map(self.scrape, self.workers):
                        out.write(json.dumps(record) + "\n")
                    self.halt.wait(max(0.0, self.period - (time.monotonic() - began)))
        except Exception as error:  # noqa: BLE001 - raised to the control loop, which restarts the thread
            self.error = error


def read_records(path):
    """{worker url: [ {at, totals}, ... ]} from ``load-observations.jsonl``, sorted by ``at``.

    Rows with a failed scrape have no totals and are excluded here; their error stays in the file
    so an operator can see why a fit window was empty.
    """
    path = Path(path)
    if not path.exists():
        raise ValueError(f"Load observations not found: {path}. Start the controller first, or "
                         "give the fit the same --run-dir.")
    by_worker = {}
    for line in path.read_bytes().decode(errors="replace").splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(row, dict):
            continue
        totals, at, worker = row.get("totals"), row.get("at"), row.get("worker")
        if not isinstance(totals, dict) or not totals:
            continue
        if not all(isinstance(value, (int, float)) and not isinstance(value, bool)
                   and math.isfinite(value) for value in totals.values()):
            continue
        if not isinstance(at, (int, float)) or isinstance(at, bool) or not math.isfinite(at):
            continue
        if not isinstance(worker, str):
            continue
        by_worker.setdefault(worker, []).append(dict(at=float(at), totals=totals))
    for rows in by_worker.values():
        rows.sort(key=lambda row: row["at"])
    return by_worker