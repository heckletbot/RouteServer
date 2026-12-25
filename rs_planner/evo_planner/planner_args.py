# SPDX-FileCopyrightText: Copyright (c) 2026 The evolving-infra Authors
# SPDX-License-Identifier: MIT
"""Planner arguments: every launch parameter with its default, in the style of SGLang's ``ServerArgs``.

Each field of ``PlannerArgs`` is one command-line flag, derived from its name (``learning_secs`` ->
``--learning-secs``). ``--config FILE`` reads a JSON object of field names; a flag given on the command line overrides
the file, and the file overrides the default. ``python -m evo_planner control --help`` lists every flag.
The controller logs the resolved arguments at startup and saves them to ``<run_dir>/planner_args.json``; the
learning-end fit subprocess reads that file, so both use the same values.

Internals that are not part of the method (HTTP timeouts, clock probe exchanges) are environment variables
(``envs``). Thresholds of the fit (train fraction, minimum windows, error limits) and the D memory bound are fixed in
the modules that use them.
"""
import argparse
import dataclasses
import json
import math
from pathlib import Path
from typing import Annotated as A, Any, get_type_hints

from evo_planner.observability.trace_server import TRACE_PORT
from evo_planner.perf_model.priors import PREFILL_SHAPE_PRIORS, resolve_prior

VALUE, JSON, FLAG, PRIOR = "value", "json", "flag", "prior"


@dataclasses.dataclass(frozen=True)
class Arg:
    """CLI metadata of a field: its help text and how a command-line string becomes a value."""
    help: str
    kind: str = VALUE



@dataclasses.dataclass
class PlannerArgs:
    # ------------------------------------------------------------------------------------------- deployment
    router_url: A[str, Arg("URL of the router (sgl-router), which must run with --symmetric-pd-external-role-control.")] = None
    role_control_token_file: A[str, Arg(
        "File with the router's role-control token (the router's EVOLVING_INFRA_ROLE_CONTROL_TOKEN_FILE).")] = None
    run_dir: A[str, Arg("Directory for the journals, the fit report and the resolved arguments.")] = None
    scratch_dir: A[str, Arg("Directory for trace copies and snapshots (large; node-local is fine).")] = None
    workers: A[list, Arg(
        "Workers as a JSON list of {node: 'node<idx>', idx, name (its trace subdirectory on the host), host (host "
        "index), ip, url (engine), trace_url (the host's trace server), initial_role ('prefill' or 'decode')}; the "
        "router starts with these roles.", JSON)] = None
    hosts: A[list, Arg("Worker hosts as a JSON list of {index, ip}.", JSON)] = None
    prefill_shape_prior: A[Any, Arg(
        "Prefill step-model shape for a worker whose own fit is not identifiable: a built-in name ("
        + ", ".join(sorted(PREFILL_SHAPE_PRIORS)) + ") or a JSON object with 'coefficients'.", PRIOR)] = None
    prefill_shape_prior_sha256: A[str, Arg("Optional sha256 of the prior, to pin the exact shape.")] = None
    backend: A[str, Arg(
        "Global fitting backend, one of 'sglang', 'vllm' or 'step_events'. There is no implicit default: "
        "select the backend explicitly. 'sglang' uses scheduler traces; 'vllm' uses service-level "
        "/metrics observations; 'step_events' fits the VA32 ZMQ step events collected for this run.")] = None

    # ------------------------------------------------------------------------------------------- learning and decisions
    learning_secs: A[float, Arg("Learning interval, from the end of the cold start to the fit.")] = 1800.
    calibration_segments: A[list, Arg(
        "Optional role-swapped calibration: a JSON list of node -> role maps, one per learning segment. "
        "The first segment must equal the declared initial roles; the planner swaps roles at segment "
        "boundaries, restores the initial split, then runs the one fit. Both roles are fitted for every node.",
        JSON)] = None
    calibration_settle_secs: A[float, Arg(
        "Samples skipped after a calibration role swap, while old-role requests drain and the new split settles.")] = 120.
    calibration_restore_secs: A[float, Arg(
        "Samples and fit time skipped after the post-learning restore to the initial roles.")] = 120.
    decision_period_secs: A[float, Arg("Time between two decisions.")] = 600.
    slice_secs: A[float, Arg(
        "Slice length. Decisions compare the splits slice by slice, the cold start compares the cached share of "
        "consecutive slices, and the P step model is fitted, and the P workers re-observed, on windows of this "
        "length.")] = 60.
    switch_standard_errors: A[float, Arg(
        "A split is chosen only when its mean per-slice gain exceeds this many standard errors of that mean.")] = 2.
    post_switch_exclusion_secs: A[float, Arg(
        "Decision samples skipped after a role change has drained, so the next decision measures the new split.")] = 120.
    transition_hold_max_secs: A[float, Arg(
        "Longest time a decision waits while an earlier role change is still visible on the workers (old-role "
        "requests, an unknown decode population); a drain is always waited for.")] = 5.
    observation_gap_max_secs: A[float, Arg(
        "Largest gap between two router observations within a decision interval; a larger gap skips that "
        "decision.")] = 15.
    disable_prefill_observation: A[bool, Arg(
        "Do not re-observe the P workers' restore ratio and packing before each decision.", FLAG)] = False
    prefill_cache_accounting: A[str, Arg(
        "How decision windows account for P work: 'observed' (default) uses the completed window's actual "
        "uncached/cached split; 'fixed' keeps the old 60% prefix-hit assumption for A/B comparison only.")] = "observed"

    # ------------------------------------------------------------------------------------------- cold start
    cold_start_stable_change: A[float, Arg(
        "The cold start is over when the cached share of a slice is at most this above the previous slice's "
        "(0.003 is 0.3 percentage points).")] = .003
    cold_start_max_wait_secs: A[float, Arg(
        "Learning starts at the latest this long after the first completed request.")] = 1800.

    # ------------------------------------------------------------------------------------------- observation
    router_poll_interval_secs: A[float, Arg("Interval between two reads of the router's roles and completed work.")] = 3.
    restore_scrape_interval_secs: A[float, Arg(
        "Interval between two scrapes of the P workers' restored-token counters.")] = 3.
    loads_scrape_interval_secs: A[float, Arg(
        "Interval between two scrapes of every worker's service-level counters (/metrics).")] = 1.
    disable_load_observation: A[bool, Arg(
        "Do not scrape the service-level counters; the observation fit then has no records.", FLAG)] = False
    clock_probe_interval_secs: A[float, Arg("Interval between two clock probes of every worker host.")] = 300.
    clock_tolerance_secs: A[float, Arg(
        "Largest allowed change of a host's clock offset from the one measured at start.")] = .5
    trace_port: A[int, Arg("Port of the trace server (serve-traces) on every worker host.")] = TRACE_PORT

    # ------------------------------------------------------------------------------------------- testing
    role_script: A[list, Arg(
        "Testing only: role changes instead of decisions, as a JSON list [[seconds after the learning start, "
        "{node: role}], ...], all after the fit.", JSON)] = None
    shadow: A[bool, Arg(
        "Testing only: compute and journal decisions without applying role changes to the router. "
        "The router still supplies roles and completed workload.", FLAG)] = False
    step_events_summary: A[str, Arg(
        "Optional path to a VA32 collector window summary (va32.step.summary.v1). Shadow reports read its "
        "observed P/D work and latency. It is not a saturated-capacity model; absent fields are recorded.")] = None
    step_events_jsonl: A[str, Arg(
        "Raw events written by va32_step_events.subscribe during this run. Defaults to "
        "<run_dir>/step-events.jsonl. Required with --backend step_events.")] = None
    step_events_min_slices: A[int, Arg(
        "Minimum number of complete learning slices per role for a step-events fit.")] = 3
    step_events_max_missing_fraction: A[float, Arg(
        "Largest missing-step fraction tolerated in a worker/boot series used by the step-events fit.")] = .1
    router_window_path: A[str, Arg(
        "RouteServer path returning the aggregated decision window (slices, workload, population and "
        "coverage). Defaults to /symmetric_pd/window.")] = "/symmetric_pd/window"

    REQUIRED = ("router_url", "role_control_token_file", "run_dir", "scratch_dir", "workers", "hosts",
                "prefill_shape_prior", "backend")

    # ------------------------------------------------------------------------------------------- CLI

    @staticmethod
    def add_cli_args(parser: argparse.ArgumentParser):
        parser.add_argument("--config", type=Path, default=argparse.SUPPRESS,
                            help="JSON file of planner arguments (field names); flags given here override it.")
        for field, (kind, text) in _field_specs().items():
            flag = "--" + field.replace("_", "-")
            default = PlannerArgs.__dataclass_fields__[field].default
            shown = f"{text} Default: {default}." if default is not None else f"{text} Required." \
                if field in PlannerArgs.REQUIRED else text
            if kind == FLAG:
                parser.add_argument(flag, action="store_true", default=argparse.SUPPRESS, help=text)
            else:
                parser.add_argument(flag, type=_PARSERS[kind](field), default=argparse.SUPPRESS,
                                    metavar=field.upper(), help=shown.replace("%", "%%"))

    @classmethod
    def from_cli_args(cls, namespace: argparse.Namespace) -> "PlannerArgs":
        """Defaults, then the --config file, then the flags given on the command line."""
        values = {}
        if getattr(namespace, "config", None) is not None:
            values.update(load_config_file(namespace.config))
        values.update({k: v for k, v in vars(namespace).items() if k in cls.__dataclass_fields__})
        return cls(**values)

    # ------------------------------------------------------------------------------------------- checks

    def check(self):
        """Reject arguments the controller cannot run with, before anything starts."""
        missing = [f"--{k.replace('_', '-')}" for k in self.REQUIRED if getattr(self, k) is None]
        if missing:
            raise ValueError(f"Missing planner arguments: {missing}")
        if self.backend not in ("sglang", "vllm", "step_events"):
            raise ValueError("--backend must be 'sglang', 'vllm' or 'step_events', "
                             f"got {self.backend!r}")
        if self.prefill_cache_accounting not in ("observed", "fixed"):
            raise ValueError("--prefill-cache-accounting must be 'observed' or 'fixed', "
                             f"got {self.prefill_cache_accounting!r}")
        for name in ("learning_secs", "decision_period_secs", "slice_secs", "switch_standard_errors",
                     "observation_gap_max_secs", "cold_start_max_wait_secs", "router_poll_interval_secs",
                     "restore_scrape_interval_secs", "loads_scrape_interval_secs",
                     "clock_probe_interval_secs"):
            _number(self, name, positive=True)
        for name in ("post_switch_exclusion_secs", "transition_hold_max_secs", "cold_start_stable_change",
                     "clock_tolerance_secs", "step_events_max_missing_fraction",
                     "calibration_settle_secs", "calibration_restore_secs"):
            _number(self, name)
        self.check_calibration_segments()
        if self.step_events_min_slices < 3:
            raise ValueError("--step-events-min-slices must be at least 3")
        if self.step_events_max_missing_fraction < 0 or self.step_events_max_missing_fraction > 1:
            raise ValueError("--step-events-max-missing-fraction must be between 0 and 1")
        if self.backend == "step_events":
            self.step_events_jsonl = self.step_events_jsonl or str(
                Path(self.run_dir) / "step-events.jsonl")
            if self.learning_secs < self.step_events_min_slices * self.slice_secs:
                raise ValueError("Learning must cover --step-events-min-slices complete slices")
        if not self.router_window_path.startswith("/"):
            raise ValueError("--router-window-path must start with /")
        if self.learning_secs < self.decision_period_secs:
            raise ValueError("Learning must cover a full decision interval")
        if self.decision_period_secs - self.post_switch_exclusion_secs < 2 * self.slice_secs:
            raise ValueError("Post-switch exclusion leaves fewer than two slices per decision period")
        script = self.sorted_role_script()
        if script and script[0][0] <= self.learning_secs:
            raise ValueError("Scripted role changes must follow the learning-end fit")
        resolve_prior(self.prefill_shape_prior, self.prefill_shape_prior_sha256)
        return self

    def check_calibration_segments(self):
        if not self.calibration_segments:
            return
        if self.role_script:
            raise ValueError("--calibration-segments and --role-script cannot be combined")
        if self.backend != "vllm":
            raise ValueError("--calibration-segments requires --backend vllm")
        if not isinstance(self.calibration_segments, list) or len(self.calibration_segments) != 2:
            raise ValueError("--calibration-segments needs exactly two node -> role maps")
        nodes = {worker["node"]: worker for worker in self.workers}
        if not nodes:
            raise ValueError("--calibration-segments needs the declared workers")
        initial = {worker["url"]: worker["initial_role"] for worker in self.workers}
        for index, segment in enumerate(self.calibration_segments):
            if not isinstance(segment, dict):
                raise ValueError(f"calibration segment {index} must be a node -> role map")
            if set(segment) != set(nodes):
                raise ValueError(f"calibration segment {index} must assign every worker exactly once")
            unknown = sorted(set(segment.values()) - {"prefill", "decode"})
            if unknown:
                raise ValueError(f"calibration segment {index} has invalid roles {unknown}")
            by_url = {nodes[node]["url"]: role for node, role in segment.items()}
            if index == 0 and by_url != initial:
                raise ValueError("The first calibration segment must equal the declared initial roles")
        first, second = self.calibration_segments
        for node in nodes:
            if {first[node], second[node]} != {"prefill", "decode"}:
                raise ValueError(f"Calibration must measure both roles on {node}")
        segment_secs = self.learning_secs / len(self.calibration_segments)
        if segment_secs - self.calibration_settle_secs < 2 * self.slice_secs:
            raise ValueError("Each calibration segment needs two valid slices after its settle time")
        if self.calibration_restore_secs < self.post_switch_exclusion_secs:
            raise ValueError("--calibration-restore-secs must cover the post-switch exclusion")

    def calibration_plan(self):
        """The two calibration segments as URL -> role maps, in learning order."""
        if not self.calibration_segments:
            return []
        url_of_node = {worker["node"]: worker["url"] for worker in self.workers}
        return [
            dict(name=chr(ord("A") + index),
                 roles={url_of_node[node]: role for node, role in segment.items()})
            for index, segment in enumerate(self.calibration_segments)
        ]

    def sorted_role_script(self):
        return sorted(self.role_script or [], key=lambda x: x[0])

    # ------------------------------------------------------------------------------------------- files

    def to_dict(self) -> dict:
        return {k: getattr(self, k) for k in self.__dataclass_fields__}

    def save(self, path: Path):
        Path(path).write_text(json.dumps(self.to_dict(), indent=1) + "\n")

    @property
    def args_path(self) -> Path:
        """The resolved arguments, written by the controller and read by the fit subprocess."""
        return Path(self.run_dir) / "planner_args.json"

    @property
    def learning_start_path(self) -> Path:
        """The learning start, written by the controller; the fit reads ``start_wall`` from it."""
        return Path(self.run_dir) / "learning-start.json"


# Keys of earlier config files, with what replaced them.
RENAMED = dict(
    learning_s="learning_secs", period_s="decision_period_secs", exclusion_s="post_switch_exclusion_secs",
    slice_s="slice_secs", required_standard_errors="switch_standard_errors", clock_pad_s="clock_tolerance_secs",
    telemetry_period_s="restore_scrape_interval_secs", clock_probe_period_s="clock_probe_interval_secs",
    poll_s="router_poll_interval_secs", token_file="role_control_token_file", scratch="scratch_dir",
    update_onboarding="disable_prefill_observation (inverted)",
)
REMOVED = dict(
    improvement_rule="the decision rule is always the per-slice standard-error rule",
    restore_counter_replicas="the TP size is read from every engine's /server_info",
    mode="there is one mode: learning starts once the cold start is over",
    idle_after_cutoff="there is no cutoff: the controller runs until it is stopped",
    config_path="pass the file with --config",
)


def load_config_file(path) -> dict:
    """A --config JSON object of PlannerArgs field names."""
    given = json.loads(Path(path).read_text())
    if not isinstance(given, dict):
        raise ValueError(f"{path}: expected a JSON object of planner arguments")
    problems = [f"{k} is now {RENAMED[k]}" for k in given if k in RENAMED]
    problems += [f"remove {k} ({REMOVED[k]})" for k in given if k in REMOVED]
    unknown = sorted(set(given) - set(PlannerArgs.__dataclass_fields__) - set(RENAMED) - set(REMOVED))
    if unknown:
        problems.append(f"unknown keys {unknown}")
    if problems:
        raise ValueError(f"{path}: " + "; ".join(problems))
    return given


def _field_specs():
    hints = get_type_hints(PlannerArgs, include_extras=True)
    specs = {}
    for name in PlannerArgs.__dataclass_fields__:
        meta = next(m for m in hints[name].__metadata__ if isinstance(m, Arg))
        specs[name] = (meta.kind, meta.help)
    return specs


def _value_parser(name):
    kind = get_type_hints(PlannerArgs)[name]
    return kind if kind in (int, float, str) else str


def _json_parser(name):
    def parse(text):
        try:
            return json.loads(text)
        except json.JSONDecodeError as error:
            raise argparse.ArgumentTypeError(f"--{name.replace('_', '-')} needs JSON: {error}")
    return parse


def _prior_parser(name):
    return lambda text: json.loads(text) if text.lstrip().startswith("{") else text


_PARSERS = {VALUE: _value_parser, JSON: _json_parser, PRIOR: _prior_parser}


def _number(args, name, positive=False):
    value = getattr(args, name)
    if (isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value)
            or value < 0 or (positive and value == 0)):
        raise ValueError(f"--{name.replace('_', '-')} must be a finite {'positive' if positive else 'nonnegative'} "
                         f"number, got {value!r}")
