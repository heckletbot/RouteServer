#!/usr/bin/env python3
"""Preflight the stack the planner needs: Router role API, every engine's /metrics, every trace server.

Exit 0 only when every check passes; each failure names the URL and the expected item, so a
deployment problem is found before `control` writes PLANNER_FAILED.
"""
import json
from pathlib import Path
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from evo_planner import envs  # noqa: E402


def get(url, token=None, timeout=5):
    request = urllib.request.Request(url)
    if token:
        request.add_header('Authorization', f'Bearer {token}')
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return response.read().decode(errors='replace')


def main():
    path = Path(sys.argv[1] if len(sys.argv) > 1 else '/tmp/evo-planner/run/planner_args.json')
    config = json.loads(path.read_text(encoding='utf-8'))
    token = Path(config['role_control_token_file']).read_text().strip()
    failures = []

    def check(label, action):
        try:
            detail = action()
            print(f'ok   {label}: {detail}')
        except Exception as error:  # noqa: BLE001 - a preflight reports every failure
            failures.append(f'{label}: {error!r}')
            print(f'FAIL {label}: {error!r}')

    check('router roles', lambda: get(config['router_url'].rstrip('/') + '/symmetric_pd/roles',
                                      token=token)[:120])
    for worker in config['workers']:
        url = worker['url'].rstrip('/')

        def engine(url=url):
            # SGLang exposes /server_info; vLLM does not, and is checked through /metrics.
            try:
                info = json.loads(get(url + '/server_info'))
                if 'internal_states' in info:
                    return 'server_info'
            except Exception:  # noqa: BLE001 - vLLM is the expected fallback
                pass
            text = get(url + '/metrics')
            missing = [name for name in ('vllm:prompt_tokens_total',
                                          'vllm:generation_tokens_total',
                                          'vllm:request_success_total',
                                          'vllm:num_requests_running',
                                          'vllm:time_to_first_token_seconds_sum')
                       if name not in text]
            if not any(f'{name}_sum' in text for name in
                       ('vllm:inter_token_latency_seconds',
                        'vllm:time_per_output_token_seconds',
                        'vllm:request_time_per_output_token_seconds')):
                missing.append('decode TPOT histogram')
            if envs.EVOLVING_INFRA_PLANNER_VLLM_TP_SIZE is None:
                missing.append('EVOLVING_INFRA_PLANNER_VLLM_TP_SIZE')
            if envs.EVOLVING_INFRA_PLANNER_VLLM_MAX_RUNNING_REQUESTS is None:
                missing.append('EVOLVING_INFRA_PLANNER_VLLM_MAX_RUNNING_REQUESTS')
            if (envs.EVOLVING_INFRA_PLANNER_VLLM_KV_CAPACITY_TOKENS is None
                    and 'vllm:cache_config_info' not in text):
                missing.append('vllm:cache_config_info')
            if missing:
                raise ValueError(f'missing vLLM requirements {missing}')
            return 'metrics present'

        check(f"{worker['node']} engine {url}", engine)
        trace = worker['trace_url'].rstrip('/')
        check(f"{worker['node']} trace {trace}", lambda trace=trace: get(trace + '/time')[:40])
    if failures:
        print('\n'.join(failures), file=sys.stderr)
        return 1
    print('stack ready')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())