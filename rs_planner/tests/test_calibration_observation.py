import json
from pathlib import Path

from evo_planner.perf_model import calibration


class Args:
    def __init__(self, tmp_path):
        self.run_dir = str(tmp_path)
        self.scratch_dir = str(tmp_path / 'scratch')
        self.learning_start_path = tmp_path / 'learning-start.json'
        self.learning_secs = 20.0
        self.slice_secs = 5.0
        self.prefill_shape_prior = 'dsv4-flash-h200-tp4'
        self.prefill_shape_prior_sha256 = None
        self.backend = 'vllm'
        self.workers = [dict(node='node0', url='http://p:8010', initial_role='prefill'),
                        dict(node='node1', url='http://d:8020', initial_role='decode')]
        self.calibration_settle_secs = 0.0

    def calibration_plan(self):
        return [dict(name='A', roles={w['node']: w['initial_role'] for w in self.workers}),
                dict(name='B', roles={w['node']: ('decode' if w['initial_role'] == 'prefill'
                                                   else 'prefill') for w in self.workers})]


def prefill_totals(index):
    return {'vllm:prompt_tokens_total': 1000.0 * (index + 1),
            'vllm:request_success_total': float(index + 1),
            'vllm:time_to_first_token_seconds_sum': 0.5 * (index + 1),
            'vllm:time_to_first_token_seconds_count': float(index + 1)}


def decode_totals(index):
    batch = index + 1
    running_seconds = sum(0.1 + 0.05 * value for value in range(1, batch + 1))
    return {'vllm:generation_tokens_total': 100.0 * (index + 1),
            'vllm:request_success_total': float(index + 1),
            'vllm:inter_token_latency_seconds_sum': running_seconds,
            'vllm:inter_token_latency_seconds_count': float(index + 1),
            'vllm:num_requests_running': float(batch)}


def test_calibrate_uses_explicit_vllm_service_level_observations(monkeypatch, tmp_path):
    args = Args(tmp_path)
    args.learning_start_path.write_text(json.dumps(dict(start_wall=0.0)))
    (tmp_path / 'worker-capacities.json').write_text(json.dumps({
        'node0': dict(kv_capacity_tokens=1000, max_running_requests=8),
        'node1': dict(kv_capacity_tokens=1000, max_running_requests=8)}))
    lines = []
    for index, at in enumerate([0.0, 1.0, 2.0, 3.0]):
        lines.append(dict(at=at, worker='http://p:8010', totals=prefill_totals(index)))
        lines.append(dict(at=at, worker='http://d:8020', totals=decode_totals(index)))
    (tmp_path / 'load-observations.jsonl').write_text(
        ''.join(json.dumps(row) + '\n' for row in lines))

    def no_trace(*args_, **kwargs):
        raise ValueError('no trace streams')

    monkeypatch.setattr(calibration, 'capture_interval', no_trace)
    monkeypatch.setattr(calibration, 'served_experts', lambda urls: (128, 8))
    report = calibration.calibrate(args)

    assert report['source'] == 'observation'
    assert report['source_reason'] == 'backend=vllm'
    assert report['backend'] == 'vllm'
    assert report['clock_audit'] is None
    assert report['experts'] == 128
    assert report['prefill_shape_prior_sha256']
    assert report['workers']['node0']['prefill']['origin'] == 'measured_service_level'
    assert report['workers']['node1']['decode']['origin'] == 'measured_service_level'
    assert (tmp_path / 'calibration' / 'report.json').exists()