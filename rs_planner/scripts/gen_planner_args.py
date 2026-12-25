#!/usr/bin/env python3
"""Generate a planner_args.json from the shipped template and a host/port layout.

The template is the source of every timing and fitting parameter; this script only fills the
deployment-specific fields (worker URLs, hosts, router, token file, run directory). Every key is
checked against ``PlannerArgs`` so a typo fails here instead of at controller startup.
"""
import argparse
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from evo_planner.planner_args import PlannerArgs  # noqa: E402


def ports(text):
    out = []
    for part in text.split(","):
        part = part.strip()
        if not part:
            continue
        if "-" in part:
            first, last = (int(value) for value in part.split("-", 1))
            out.extend(range(first, last + 1))
        else:
            out.append(int(part))
    if not out or len(set(out)) != len(out):
        raise SystemExit(f"bad port list {text!r}: need distinct ports")
    return out


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--template", type=Path, default=ROOT / "config" / "planner_args.template.json")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--p-ports", default="8010-8013", help="prefill engine ports (a-b or comma list)")
    parser.add_argument("--d-ports", default="8020-8023", help="decode engine ports (a-b or comma list)")
    parser.add_argument("--router-url", default="http://127.0.0.1:8004")
    parser.add_argument("--token-file", default="/tmp/evo-planner/role-control.token")
    parser.add_argument("--run-dir", default="/tmp/evo-planner/run")
    parser.add_argument("--out", type=Path, default=None, help="default: <run-dir>/planner_args.json")
    parser.add_argument("--step-events-jsonl", default=None,
                        help="override step_events_jsonl (step-events backend)")
    parser.add_argument("--kv-capacity-tokens", type=int, default=None)
    parser.add_argument("--max-running-requests", type=int, default=None)
    parser.add_argument("--tp-size", type=int, default=None)
    parser.add_argument("--context-limit-tokens", type=int, default=None)
    args = parser.parse_args()

    config = json.loads(args.template.read_text(encoding="utf-8"))
    p_ports, d_ports = ports(args.p_ports), ports(args.d_ports)
    trace_port = int(config.get("trace_port", 9412))
    workers = []
    for idx, port in enumerate(p_ports):
        workers.append(dict(node=f"node{idx}", idx=idx, name=f"prefill-{idx}", host=0, ip=args.host,
                            url=f"http://{args.host}:{port}",
                            trace_url=f"http://{args.host}:{trace_port}", initial_role="prefill"))
    for offset, port in enumerate(d_ports):
        idx = len(p_ports) + offset
        workers.append(dict(node=f"node{idx}", idx=idx, name=f"decode-{offset}", host=0, ip=args.host,
                            url=f"http://{args.host}:{port}",
                            trace_url=f"http://{args.host}:{trace_port}", initial_role="decode"))
    reference = (config.get("workers") or [{}])[0]
    capacity = {key: reference[key] for key in
                ("kv_capacity_tokens", "max_running_requests", "tp_size", "context_limit_tokens",
                 "block_size", "num_gpu_blocks") if key in reference}
    capacity.update({key: value for key, value in (
        ("kv_capacity_tokens", args.kv_capacity_tokens),
        ("max_running_requests", args.max_running_requests),
        ("tp_size", args.tp_size),
        ("context_limit_tokens", args.context_limit_tokens)) if value is not None})
    for worker in workers:
        worker.update(capacity)
    config.update(router_url=args.router_url, role_control_token_file=args.token_file,
                  run_dir=args.run_dir, workers=workers, hosts=[dict(index=0, ip=args.host)])
    if args.step_events_jsonl is not None:
        config["step_events_jsonl"] = args.step_events_jsonl

    unknown = sorted(set(config) - set(PlannerArgs.__dataclass_fields__))
    if unknown:
        raise SystemExit(f"template has unknown planner arguments: {unknown}")
    out = args.out or Path(args.run_dir) / "planner_args.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(config, indent=2) + "\n", encoding="utf-8", newline="")
    print(out)


if __name__ == "__main__":
    main()