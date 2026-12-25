import json
from pathlib import Path

import pytest

from evo_planner.perf_model import observation_fit as fit


def prefill_records(url, ats, first=1000.0, step=1000.0, ttft=0.5):
    records = []
    for index, at in enumerate(ats):
        records.append(dict(at=at, worker=url, node='node0', totals={
            'vllm:prompt_tokens_total': first + step * index,
            'vllm:request_success_total': float(index + 1),
            'vllm:time_to_first_token_seconds_sum': ttft * (index + 1),
            'vllm:time_to_first_token_seconds_count': float(index + 1),
        }))
    return records


def compute_records(url, ats, waiting=4, first=0.0, step=1000.0):
    """Prefill records with the source-labelled compute counter and queue gauge."""
    records = prefill_records(url, ats)
    for index, record in enumerate(records):
        record['totals']['vllm:prompt_tokens_by_source_total.local_compute'] = first + step * index
        record['totals']['vllm:num_requests_waiting'] = waiting
    return records


def decode_records(url, ats, batches, first=100.0, step=100.0):
    records = []
    running_seconds = 0.0
    for index, (at, batch) in enumerate(zip(ats, batches)):
        running_seconds += 0.1 + 0.05 * batch
        records.append(dict(at=at, worker=url, node='node1', totals={
            'vllm:generation_tokens_total': first + step * index,
            'vllm:request_success_total': float(index + 1),
            'vllm:inter_token_latency_seconds_sum': running_seconds,
            'vllm:inter_token_latency_seconds_count': float(index + 1),
            'vllm:num_requests_running': batch,
        }))
    return records


def test_pick_histogram_returns_the_first_candidate_present():
    rows = [dict(totals={'vllm:inter_token_latency_seconds_sum': 1,
                         'vllm:time_per_output_token_seconds_sum': 2})]
    assert fit._pick_histogram(rows, 'vllm:time_per_output_token_seconds_sum',
                               'vllm:inter_token_latency_seconds_sum') == \
        'vllm:time_per_output_token_seconds_sum'
    assert fit._pick_histogram(rows, 'vllm:request_time_per_output_token_seconds_sum',
                               'vllm:inter_token_latency_seconds_sum') == \
        'vllm:inter_token_latency_seconds_sum'
    with pytest.raises(ValueError, match='No service-level histogram'):
        fit._pick_histogram(rows, 'vllm:absent_seconds_sum')


def test_pick_histogram_prefers_a_family_that_actually_advanced():
    rows = [
        dict(at=0.0, totals={'vllm:inter_token_latency_seconds_sum': 0.0,
                             'vllm:inter_token_latency_seconds_count': 0.0,
                             'vllm:request_time_per_output_token_seconds_sum': 0.0,
                             'vllm:request_time_per_output_token_seconds_count': 2.0}),
        dict(at=1.0, totals={'vllm:inter_token_latency_seconds_sum': 0.0,
                             'vllm:inter_token_latency_seconds_count': 0.0,
                             'vllm:request_time_per_output_token_seconds_sum': 0.5,
                             'vllm:request_time_per_output_token_seconds_count': 3.0}),
    ]
    assert fit._pick_histogram(rows, 'vllm:inter_token_latency_seconds_sum',
                               'vllm:request_time_per_output_token_seconds_sum') == \
        'vllm:request_time_per_output_token_seconds_sum'


def test_delta_rows_drops_gaps_resets_zero_counts_and_missing_batch():
    rows = prefill_records('http://engine', [0.0, 1.0, 20.0])
    samples = fit._delta_rows(rows, tokens_key='prompt', tokens_total='vllm:prompt_tokens_total',
                              count_key='vllm:request_success_total',
                              mean_sum='vllm:time_to_first_token_seconds_sum',
                              mean_count='vllm:time_to_first_token_seconds_count')
    assert len(samples) == 1
    assert samples[0]['at'] == 1.0

    reset = prefill_records('http://engine', [0.0, 1.0, 2.0, 3.0])
    reset[-1]['totals']['vllm:prompt_tokens_total'] = 0.0
    samples = fit._delta_rows(reset, tokens_key='prompt', tokens_total='vllm:prompt_tokens_total',
                              count_key='vllm:request_success_total',
                              mean_sum='vllm:time_to_first_token_seconds_sum',
                              mean_count='vllm:time_to_first_token_seconds_count')
    assert len(samples) == 2

    decode = decode_records('http://engine', [0.0, 1.0, 2.0], [1.0, 2.0, 3.0])
    for row in decode:
        row['totals'].pop('vllm:num_requests_running')
    assert fit._delta_rows(decode, tokens_key='generation',
                           tokens_total='vllm:generation_tokens_total',
                           count_key='vllm:request_success_total',
                           mean_sum='vllm:inter_token_latency_seconds_sum',
                           mean_count='vllm:inter_token_latency_seconds_count',
                           batch_key='vllm:num_requests_running') == []


def test_decode_batch_uses_the_larger_endpoint_when_a_request_just_finished():
    records = decode_records('http://engine', [0.0, 1.0], [4.0, 0.0])
    samples = fit._delta_rows(records, tokens_key='generation',
                              tokens_total='vllm:generation_tokens_total',
                              count_key='vllm:request_success_total',
                              mean_sum='vllm:inter_token_latency_seconds_sum',
                              mean_count='vllm:inter_token_latency_seconds_count',
                              batch_key='vllm:num_requests_running')
    assert len(samples) == 1
    assert samples[0]['batch'] == 4.0


def test_fit_prefill_two_terms_reports_unidentified_collinearity():
    rows = prefill_records('http://engine', [0.0, 1.0, 2.0, 3.0])
    model = fit.fit_worker(rows, 'prefill')
    assert model['method'] == 'observed_ttft_two_term_ls'
    assert model['origin'] == 'measured_service_level'
    assert model['coefficients'] == pytest.approx([0.5, 0.0, 0.0, 0.0])
    assert model['tokens_per_step'] == pytest.approx(1000.0)
    assert model['restored_per_cached_token'] == 0.0
    assert model['intervals'] == 3
    assert model['identified'] == dict(step=False, per_new_token=False)
    assert 's/step vs s/new token (constant prompt length)' in model['unidentified_terms']


def test_fit_prefill_measures_local_compute_only_under_queue():
    rows = compute_records('http://engine', list(range(31)), waiting=4)
    model = fit.fit_worker(rows, 'prefill')
    assert model['prefill_compute_valid'] is True
    assert model['prefill_compute_tps'] == pytest.approx(1000.0)
    assert model['prefill_compute_seconds'] == pytest.approx(30.0)
    assert model['prefill_compute_windows'] == 3
    assert model['prefill_compute_reason'] is None


def bucketed_compute_records(url):
    """Eighty seconds of queue-backed compute: 2K prefixes, then 40K prefixes."""
    records, prompt, compute = [], 0.0, 0.0
    for index in range(81):
        prompt += 40000.0 if index >= 50 else 2000.0
        compute += 1000.0
        records.append(dict(at=float(index), worker=url, node='node0', totals={
            'vllm:prompt_tokens_total': prompt,
            'vllm:request_success_total': float(index + 1),
            'vllm:time_to_first_token_seconds_sum': 0.5 * (index + 1),
            'vllm:time_to_first_token_seconds_count': float(index + 1),
            'vllm:prompt_tokens_by_source_total.local_compute': compute,
            'vllm:num_requests_waiting': 4,
        }))
    return records


def test_fit_prefill_compute_rate_reports_prefix_buckets():
    model = fit.fit_worker(bucketed_compute_records('http://engine'), 'prefill')
    assert model['prefill_compute_tps'] == pytest.approx(1000.0)
    buckets = {(b['prefix_lo'], b['prefix_hi']): b for b in model['prefill_compute_buckets']}
    assert buckets[(0, 4096)]['tps'] == pytest.approx(1000.0)
    assert buckets[(16384, 65536)]['tps'] == pytest.approx(1000.0)
    assert buckets[(0, 4096)]['windows'] >= 3 and buckets[(16384, 65536)]['windows'] >= 2


def test_fit_prefill_compute_rate_requires_queue_and_enough_windows():
    no_queue = fit.fit_worker(compute_records('http://engine', list(range(31)), waiting=0), 'prefill')
    assert no_queue['prefill_compute_valid'] is False
    assert no_queue['prefill_compute_tps'] is None
    assert 'queue-backed compute window' in no_queue['prefill_compute_reason']

    short = fit.fit_worker(compute_records('http://engine', list(range(21))), 'prefill')
    assert short['prefill_compute_valid'] is False
    assert short['prefill_compute_windows'] == 2

    missing = fit.fit_worker(prefill_records('http://engine', list(range(31))), 'prefill')
    assert missing['prefill_compute_valid'] is False
    assert 'local_compute counter is absent' in missing['prefill_compute_reason']


def test_fit_decode_two_terms_and_batch_support():
    rows = decode_records('http://engine', [0.0, 1.0, 2.0, 3.0], [1.0, 2.0, 3.0, 4.0])
    model = fit.fit_worker(rows, 'decode')
    assert model['method'] == 'observed_tpot_two_term_ls'
    assert model['coefficients'] == pytest.approx([0.1, 0.05, 0.0])
    assert model['draft_tokens'] == 1
    assert model['batch_support'] == [1, 2, 3, 4]
    assert model['identified'] == dict(step=True, per_batch=True)


def test_node_role_accepts_a_role_string_or_the_worker_dict():
    assert fit._node_role('prefill') == 'prefill'
    assert fit._node_role(dict(initial_role='decode')) == 'decode'
    assert fit._node_role(dict(role='prefill')) == 'prefill'
    assert fit._node_role(dict()) is None


def test_observation_report_fits_each_nodes_measured_role_and_fills_a_model_donor(tmp_path):
    path = tmp_path / 'load-observations.jsonl'
    p_records = prefill_records('http://p:8010', [0.0, 1.0, 2.0, 3.0])
    d_records = decode_records('http://d:8020', [0.0, 1.0, 2.0, 3.0], [1.0, 2.0, 3.0, 4.0])
    path.write_text(''.join(json.dumps(row) + '\n' for row in p_records + d_records))
    roles = {'node0': dict(url='http://p:8010', initial_role='prefill'),
             'node1': dict(url='http://d:8020', initial_role='decode')}
    capacities = {node: dict(kv_capacity_tokens=1000, max_running_requests=8) for node in roles}
    report = fit.observation_report(loads_path=path, capacities=capacities, roles=roles, start=0,
                                    end=3, experts=128, top_k=8,
                                    prior=dict(coefficients=[1.0, 2.0, 0.0, 0.0]),
                                    reason='no scheduler traces')
    assert report['source'] == 'observation'
    assert report['source_reason'] == 'no scheduler traces'
    assert report['fit_failures'] == {}
    assert report['workers']['node0']['prefill']['origin'] == 'measured_service_level'
    measured = report['workers']['node0']['prefill']['models'][0]
    assert measured['prefill_compute_valid'] is False
    assert measured['prefill_compute_tps'] is None
    assert any('Measured prefill compute rate unavailable' in text for text in report['limitations'])
    filled = report['workers']['node1']['prefill']
    assert filled['origin'] == 'same_run_role_prior'
    assert 'coefficients' in filled['models'][0]
    assert 'url' not in filled['models'][0]
    assert any('Only the initial role' in text for text in report['limitations'])


def test_observation_report_fits_both_roles_in_disjoint_swap_segments(tmp_path):
    path = tmp_path / 'load-observations.jsonl'
    rows = (prefill_records('http://n0:8010', [0.0, 1.0, 2.0, 3.0])
            + decode_records('http://n0:8010', [10.0, 11.0, 12.0, 13.0], [1.0, 2.0, 3.0, 4.0])
            + decode_records('http://n1:8020', [0.0, 1.0, 2.0, 3.0], [1.0, 2.0, 3.0, 4.0])
            + prefill_records('http://n1:8020', [10.0, 11.0, 12.0, 13.0]))
    path.write_text(''.join(json.dumps(row) + '\n' for row in rows))
    roles = {'node0': dict(url='http://n0:8010', initial_role='prefill'),
             'node1': dict(url='http://n1:8020', initial_role='decode')}
    capacities = {node: dict(kv_capacity_tokens=1000, max_running_requests=8) for node in roles}
    segments = [
        dict(name='A', start=0.0, end=4.0,
             roles={'node0': 'prefill', 'node1': 'decode'}),
        dict(name='B', start=9.0, end=14.0,
             roles={'node0': 'decode', 'node1': 'prefill'}),
    ]
    report = fit.observation_report(loads_path=path, capacities=capacities, roles=roles, start=0,
                                    end=14, experts=128, top_k=8,
                                    prior=dict(coefficients=[1.0, 2.0, 0.0, 0.0]),
                                    reason='role-swapped calibration', segments=segments)
    assert report['calibration_segments'] == segments
    for node in roles:
        for role in ('prefill', 'decode'):
            entry = report['workers'][node][role]
            assert entry['origin'] == 'measured_service_level'
            assert entry['models'][0]['calibration_segment'] in ('A', 'B')
    assert not any('Only the initial role' in text for text in report['limitations'])
    assert any('Both roles are measured' in text for text in report['limitations'])


def test_observation_report_rejects_a_partial_swap_segment(tmp_path):
    path = tmp_path / 'load-observations.jsonl'
    rows = prefill_records('http://n0:8010', [0.0, 1.0, 2.0, 3.0])
    path.write_text(''.join(json.dumps(row) + '\n' for row in rows))
    roles = {'node0': dict(url='http://n0:8010', initial_role='prefill')}
    capacities = {'node0': dict(kv_capacity_tokens=1000, max_running_requests=8)}
    segments = [dict(name='A', start=0.0, end=4.0, roles={'node0': 'prefill'})]
    with pytest.raises(ValueError, match='Observation fit incomplete'):
        fit.observation_report(loads_path=path, capacities=capacities, roles=roles, start=0,
                               end=4, experts=128, top_k=8,
                               prior=dict(coefficients=[1.0, 2.0, 0.0, 0.0]),
                               reason='partial swap', segments=segments)


def test_observation_report_fails_when_a_role_has_no_measured_donor(tmp_path):
    path = tmp_path / 'load-observations.jsonl'
    rows = prefill_records('http://p:8010', [0.0, 1.0, 2.0, 3.0])
    path.write_text(''.join(json.dumps(row) + '\n' for row in rows))
    roles = {'node0': dict(url='http://p:8010', initial_role='prefill')}
    with pytest.raises(ValueError, match='Observation fit incomplete'):
        fit.observation_report(loads_path=path,
                               capacities={'node0': dict(kv_capacity_tokens=1000,
                                                         max_running_requests=8)},
                               roles=roles, start=0, end=3, experts=128, top_k=8,
                               prior=dict(coefficients=[1.0, 2.0, 0.0, 0.0]), reason='none')