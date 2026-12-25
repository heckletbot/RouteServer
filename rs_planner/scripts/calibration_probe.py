#!/usr/bin/env python3
"""Drive the fixed calibration workload against RouteServer.

This is the request generator for the two role-swapped learning segments.  The
planner only observes; it does not send probe requests.  P and D probes run
concurrently: P bursts target the current P workers directly (the engine's
``local_compute`` metric is the capacity source), while D requests go through
RouteServer so the real KV transfer path is exercised.  Every worker therefore
sees both roles after the midpoint CAS swap.

The prompt lengths are approximate because the OpenAI-compatible API accepts
text, not token ids.  The planner's P measurement uses the engine's
``local_compute`` counter, so the recorded ``usage.prompt_tokens`` is the
authority for the actual prefix length.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


def _text(tokens, marker):
    return marker + " " + " ".join(["probe"] * max(1, int(tokens)))


def _post(url, payload, timeout):
    data = json.dumps(payload).encode("utf-8")
    request = urllib.request.Request(url, data=data,
                                     headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return json.loads(response.read().decode("utf-8"))


def _chat(url, model, content, max_tokens, timeout, ignore_eos=True):
    return _post(url, {
        "model": model,
        "messages": [{"role": "user", "content": content}],
        "max_tokens": int(max_tokens),
        "temperature": 0,
        "stream": False,
        "ignore_eos": bool(ignore_eos),
    }, timeout)


def _usage(response):
    usage = response.get("usage") or {}
    return dict(prompt_tokens=usage.get("prompt_tokens"),
                completion_tokens=usage.get("completion_tokens"))


def p_probe(base_url, endpoint, model, prefix_tokens, new_tokens, index, timeout):
    prefix = _text(prefix_tokens, f"prefix{index}:")
    warm = _chat(base_url + endpoint, model, prefix, 1, timeout)
    measured = _chat(base_url + endpoint, model,
                     prefix + " " + _text(new_tokens, f"new{index}:"), 1, timeout)
    return dict(kind="p", prefix_tokens=prefix_tokens, new_tokens=new_tokens,
                warm_usage=_usage(warm), measured_usage=_usage(measured))


def d_probe(base_url, endpoint, model, input_tokens, output_tokens, index, timeout):
    response = _chat(base_url + endpoint, model,
                     _text(input_tokens, f"decode{index}:"), output_tokens, timeout)
    return dict(kind="d", input_tokens=input_tokens, output_tokens=output_tokens,
                usage=_usage(response))


def _prefill_urls(args):
    """Current P worker URLs from the role table, so every P node gets the same burst."""
    if args.role_token_file is None:
        return [args.base_url]
    token = Path(args.role_token_file).read_text(encoding="utf-8").strip()
    request = urllib.request.Request(
        args.base_url + "/symmetric_pd/roles",
        headers={"Authorization": f"Bearer {token}"})
    with urllib.request.urlopen(request, timeout=args.timeout) as response:
        body = json.loads(response.read().decode("utf-8"))
    roles = (body.get("assignment") or {}).get("roles") or {}
    return sorted(url for url, role in roles.items() if role == "prefill")


def _expired(args, started):
    return bool(args.seconds) and time.monotonic() - started >= args.seconds


def _p_loop(args, started, errors):
    """Sustained P bursts on every current P worker, not a phase that starves the other role."""
    records, pass_index = [], 0
    while not _expired(args, started) and (not args.passes or pass_index < args.passes):
        urls = _prefill_urls(args)
        for index, prefix in enumerate(args.p_prefixes):
            if _expired(args, started):
                break

            def burst(url):
                def one(serial):
                    return p_probe(url, args.endpoint, args.model,
                                   prefix, args.p_new_tokens,
                                   f"{pass_index}-{index}-{serial}", args.timeout)

                # The capacity fit only accepts queue-backed windows.  Keep each
                # worker above max_num_seqs so requests actually wait.
                with ThreadPoolExecutor(max_workers=max(1, args.p_concurrency)) as pool:
                    futures = [pool.submit(one, serial) for serial in range(args.p_requests)]
                    for future in futures:
                        try:
                            records.append(future.result())
                        except Exception as error:  # noqa: BLE001 - one failed probe is evidence
                            errors.append(dict(kind="p", prefix_tokens=prefix, worker=url,
                                               error=repr(error)))

            # Both P workers burst on the same prefix concurrently; finishing
            # one worker completely before starting the other leaves the second
            # worker with too few windows near a segment boundary.
            with ThreadPoolExecutor(max_workers=max(1, len(urls))) as pool:
                futures = [pool.submit(burst, url) for url in urls]
                for future in futures:
                    future.result()
            # Direct P traffic must yield: a permanently full P queue would
            # hold every D request in the router's prefill stage.
            time.sleep(args.p_pause)
        pass_index += 1
    return records


def _d_loop(args, started, errors):
    """Sustained D batches through RouteServer, so the real KV path is measured in every segment."""
    records, pass_index = [], 0
    while not _expired(args, started) and (not args.passes or pass_index < args.passes):
        for concurrency in args.d_concurrencies:
            if _expired(args, started):
                break

            def one(index):
                return d_probe(args.base_url, args.endpoint, args.model, args.d_input,
                               args.d_output, f"{pass_index}-{concurrency}-{index}",
                               args.timeout)

            # One sequential request is enough to record batch 1; spending the whole
            # segment there would never reach the higher batches.
            count = 1 if concurrency == 1 else args.d_requests
            with ThreadPoolExecutor(max_workers=max(1, concurrency)) as pool:
                futures = [pool.submit(one, index) for index in range(count)]
                for future in futures:
                    try:
                        records.append(future.result())
                    except Exception as error:  # noqa: BLE001 - one failed request is evidence
                        errors.append(dict(kind="d", concurrency=concurrency, error=repr(error)))
        pass_index += 1
    return records


def run(args):
    started = time.monotonic()
    summary = dict(base_url=args.base_url, endpoint=args.endpoint, model=args.model,
                   seconds=args.seconds, passes=args.passes, p=[], d=[], errors=[])
    plan = dict(p_prefixes=list(args.p_prefixes), p_new_tokens=args.p_new_tokens,
                p_requests=args.p_requests, p_concurrency=args.p_concurrency,
                p_pause=args.p_pause, role_token_file=str(args.role_token_file) if args.role_token_file else None,
                d_concurrencies=list(args.d_concurrencies), d_input=args.d_input,
                d_output=args.d_output, d_requests=args.d_requests)
    if args.dry_run:
        print(json.dumps(dict(dry_run=True, plan=plan), ensure_ascii=False, indent=2))
        return 0

    # P and D run concurrently: a sequential phase leaves one role idle long
    # enough that the observation fit has no closed intervals for it.
    with ThreadPoolExecutor(max_workers=2) as pool:
        p_future = pool.submit(_p_loop, args, started, summary["errors"])
        d_future = pool.submit(_d_loop, args, started, summary["errors"])
        summary["p"] = p_future.result()
        summary["d"] = d_future.result()
    summary.update(elapsed_seconds=time.monotonic() - started,
                   p_requests=len(summary["p"]), d_requests=len(summary["d"]))
    text = json.dumps(summary, ensure_ascii=False, indent=2)
    if args.output:
        Path(args.output).parent.mkdir(parents=True, exist_ok=True)
        Path(args.output).write_text(text + "\n", encoding="utf-8")
    print(text)
    return 0 if not summary["errors"] else 2


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://127.0.0.1:8004")
    parser.add_argument("--endpoint", default="/v1/chat/completions")
    parser.add_argument("--model", default="qwen3-30b-a3b-instruct-2507")
    parser.add_argument("--seconds", type=float, default=900.)
    parser.add_argument("--passes", type=int, default=0,
                        help="0 means repeat until --seconds; a positive value caps passes")
    parser.add_argument("--p-prefixes", type=lambda text: [int(v) for v in text.split(",")
                                                           if v.strip()],
                        default=[0, 8192, 24576, 65536])
    parser.add_argument("--p-new-tokens", type=int, default=4096)
    parser.add_argument("--p-requests", type=int, default=9,
                        help="requests per prefix burst, per current P worker")
    parser.add_argument("--p-concurrency", type=int, default=9)
    parser.add_argument("--p-pause", type=float, default=5.,
                        help="yield seconds between P bursts so D prefill is not starved")
    parser.add_argument("--role-token-file", type=Path)
    parser.add_argument("--d-input", type=int, default=8192)
    parser.add_argument("--d-output", type=int, default=512)
    parser.add_argument("--d-concurrencies", type=lambda text: [int(v) for v in text.split(",")
                                                                 if v.strip()],
                        default=[4, 8, 16])
    parser.add_argument("--d-requests", type=int, default=16)
    parser.add_argument("--timeout", type=float, default=600.)
    parser.add_argument("--output")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    if args.seconds < 0 or args.passes < 0 or args.p_pause < 0:
        parser.error("--seconds, --passes and --p-pause must be nonnegative")
    if (args.d_requests <= 0 or args.p_requests <= 0 or args.p_concurrency <= 0
            or not args.d_concurrencies or not args.p_prefixes):
        parser.error("requests/concurrency must be positive and prefix lists nonempty")
    return run(args)


if __name__ == "__main__":
    raise SystemExit(main())