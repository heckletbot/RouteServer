# SPDX-FileCopyrightText: Copyright (c) 2026 The evolving-infra Authors
# SPDX-License-Identifier: MIT
"""The engine endpoints the planner reads: capacities and TP size at start, the served model's expert counts.

SGLang exposes ``/server_info`` and ``/model_info``. vLLM (0.11 / vllm-ascend 0.32) does not: capacity
comes from ``vllm:cache_config_info`` plus the launch overrides in ``envs``, and the model path from
``/v1/models`` (its ``root``) or ``EVOLVING_INFRA_PLANNER_MODEL_CONFIG``. A missing value is an error,
never a silent zero: a zero KV capacity makes the decode estimate useless instead of failing visibly.
"""
import json
from pathlib import Path

from evo_planner import envs
from evo_planner.utils import http_json, open_url, parse_prometheus

CACHE_CONFIG_METRIC = "vllm:cache_config_info"


def _config_counts(path):
    """(routed experts, experts per token) from a model directory or a config.json."""
    path = Path(path)
    config = json.loads((path / "config.json" if path.is_dir() else path).read_text())
    if "n_routed_experts" not in config:  # a multimodal model keeps the language model's settings apart
        config = config.get("text_config") or config
    routed = config.get("n_routed_experts", config.get("num_experts"))
    if routed is None:
        raise KeyError("n_routed_experts")
    return int(routed), int(config["num_experts_per_tok"])


def _model_info_path(url, timeout):
    with open_url(url.rstrip("/") + "/model_info", timeout) as response:
        return Path(json.load(response)["model_path"])


def _models_path(url, timeout):
    """vLLM's /v1/models: the first entry's ``root`` is the model directory on the engine host."""
    data = http_json(url.rstrip("/") + "/v1/models", timeout=timeout).get("data") or []
    if not data:
        raise ValueError("no model in /v1/models")
    root = data[0].get("root")
    if not root:
        raise ValueError("/v1/models has no root")
    return Path(root)


def served_experts(urls, timeout=None):
    """Routed experts and experts per token of the one model all engines serve.

    Each engine's `/model_info` names its model path; vLLM serves `/v1/models` instead, whose first
    entry's `root` is the same directory. The counts come from that model's config.json (its
    `text_config` for a multimodal model), which must be readable on this host.
    """
    counts = set()
    timeout = envs.EVOLVING_INFRA_PLANNER_MODEL_INFO_TIMEOUT_SECS if timeout is None else timeout
    for url in urls:
        try:
            path = _model_info_path(url, timeout)
        except (OSError, ValueError, KeyError, TypeError) as info_error:
            try:
                path = _models_path(url, timeout)
            except (OSError, ValueError, KeyError, TypeError) as models_error:
                configured = envs.EVOLVING_INFRA_PLANNER_MODEL_CONFIG
                if not configured:
                    raise ValueError(
                        f"{url}: cannot locate the model config (model_info: {info_error!r}; "
                        f"v1/models: {models_error!r}); set "
                        "EVOLVING_INFRA_PLANNER_MODEL_CONFIG to the model directory or config.json"
                    ) from info_error
                path = Path(configured)
        counts.add(_config_counts(path))
    if len(counts) != 1:
        raise ValueError("Engines do not serve one expert configuration: " + repr(counts))
    return counts.pop()


def _vllm_capacity(worker, server_error):
    """Capacity of one vLLM engine from env overrides and, when needed, its cache_config_info."""
    tp_size = envs.EVOLVING_INFRA_PLANNER_VLLM_TP_SIZE
    max_running = envs.EVOLVING_INFRA_PLANNER_VLLM_MAX_RUNNING_REQUESTS
    if tp_size is None or max_running is None:
        raise ValueError(
            f"{worker['url']}: /server_info failed ({server_error!r}) and the vLLM overrides are "
            "unset; set EVOLVING_INFRA_PLANNER_VLLM_TP_SIZE and "
            "EVOLVING_INFRA_PLANNER_VLLM_MAX_RUNNING_REQUESTS")
    kv_capacity = envs.EVOLVING_INFRA_PLANNER_VLLM_KV_CAPACITY_TOKENS
    if kv_capacity is None:
        timeout = envs.EVOLVING_INFRA_PLANNER_SERVER_INFO_TIMEOUT_SECS
        try:
            with open_url(worker["url"].rstrip("/") + "/metrics", timeout) as response:
                text = response.read().decode(errors="replace")
        except OSError as error:
            raise ValueError(f"{worker['url']}: cannot read /metrics for {CACHE_CONFIG_METRIC}: "
                             f"{error!r}; set EVOLVING_INFRA_PLANNER_VLLM_KV_CAPACITY_TOKENS") from error
        labels = next((labels for name, labels, _ in parse_prometheus(text)
                       if name == CACHE_CONFIG_METRIC), None)
        if labels is None:
            raise ValueError(f"{worker['url']}: {CACHE_CONFIG_METRIC} is missing; set "
                             "EVOLVING_INFRA_PLANNER_VLLM_KV_CAPACITY_TOKENS")
        try:
            kv_capacity = int(float(labels["num_gpu_blocks"])) * int(float(labels["block_size"]))
        except (KeyError, ValueError) as error:
            raise ValueError(f"{worker['url']}: {CACHE_CONFIG_METRIC} has no usable "
                             f"num_gpu_blocks/block_size ({labels!r}); set "
                             "EVOLVING_INFRA_PLANNER_VLLM_KV_CAPACITY_TOKENS") from error
    if int(kv_capacity) <= 0 or int(max_running) <= 0 or int(tp_size) <= 0:
        raise ValueError(f"{worker['url']}: vLLM capacity overrides must be positive "
                         f"(kv={kv_capacity}, max_running={max_running}, tp={tp_size})")
    return dict(kv_capacity_tokens=int(kv_capacity), max_running_requests=int(max_running),
                tp_size=int(tp_size))


def config_capacities(workers):
    """Capacity of every configured worker without contacting the engine or its /metrics.

    The step-events backend deliberately has no HTTP fallback: a missing capacity is a
    configuration error, not an invitation to scrape a metric the planner was told not
    to read. ``context_limit_tokens`` is optional because older deployment files do
    not name it; when present it is carried into the report for the context check.
    """
    out = {}
    for worker in workers:
        node = worker["node"]
        missing = [key for key in ("kv_capacity_tokens", "max_running_requests", "tp_size")
                   if key not in worker]
        if missing:
            raise ValueError(f"{node}: step-events capacity needs {missing} in the worker config")
        values = {key: int(worker[key]) for key in
                  ("kv_capacity_tokens", "max_running_requests", "tp_size")}
        for key in ("context_limit_tokens", "block_size", "num_gpu_blocks"):
            if key in worker and worker[key] is not None:
                values[key] = int(worker[key])
        if any(values[key] <= 0 for key in
               ("kv_capacity_tokens", "max_running_requests", "tp_size", "context_limit_tokens",
                "block_size", "num_gpu_blocks") if key in values):
            raise ValueError(f"{node}: configured capacities must be positive, got {values!r}")
        out[node] = values
    return out


def worker_capacities(workers):
    """{node: kv_capacity_tokens, max_running_requests, tp_size} from every engine.

    SGLang is read from ``/server_info``; the request cap is the launch flag when the engine was given
    one, otherwise the sum of the value each data-parallel scheduler reports. A vLLM engine without
    ``/server_info`` falls back to the launch overrides and ``vllm:cache_config_info``.
    """
    capacities = {}
    for worker in workers:
        try:
            info = http_json(worker["url"] + "/server_info",
                             timeout=envs.EVOLVING_INFRA_PLANNER_SERVER_INFO_TIMEOUT_SECS)
            cap = info.get("max_running_requests")
            if cap is None:
                cap = sum(int(state["effective_max_running_requests_per_dp"])
                          for state in info["internal_states"])
            capacities[worker["node"]] = dict(kv_capacity_tokens=int(info["max_total_num_tokens"]),
                                              max_running_requests=int(cap),
                                              tp_size=int(info["tp_size"]))
        except (OSError, ValueError, KeyError, TypeError) as server_error:
            capacities[worker["node"]] = _vllm_capacity(worker, server_error)
    return capacities