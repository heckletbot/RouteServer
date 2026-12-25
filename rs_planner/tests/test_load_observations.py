import json
from pathlib import Path

import pytest

from evo_planner.observability.load_observations import (KEEP_PREFIXES, LoadObservation,
                                                         filtered_totals, read_records)


class Response:
    def __init__(self, payload):
        self.payload = payload

    def read(self, *args):
        return self.payload

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


def test_filtered_totals_keeps_histogram_sums_and_splits_labels():
    text = '''# HELP ignored
vllm:request_success_total{finished_reason="stop"} 7
vllm:request_success_total{finished_reason="length"} 3
vllm:inter_token_latency_seconds_sum 1.5
vllm:inter_token_latency_seconds_count 2
vllm:inter_token_latency_seconds_bucket{le="1"} 99
vllm:time_to_first_token_seconds_sum 0.5
unrelated:metric_total 42
'''
    totals = filtered_totals(text)
    assert totals['vllm:request_success_total'] == 10.0
    assert totals['vllm:inter_token_latency_seconds_sum'] == 1.5
    assert totals['vllm:inter_token_latency_seconds_count'] == 2.0
    assert 'vllm:inter_token_latency_seconds_bucket' not in totals
    assert 'unrelated:metric_total' not in totals


def test_keep_list_covers_the_delivered_vllm_ascend_metric_names():
    assert 'vllm:inter_token_latency_seconds' in KEEP_PREFIXES
    assert 'vllm:request_time_per_output_token_seconds' in KEEP_PREFIXES
    assert 'vllm:prompt_tokens_by_source' in KEEP_PREFIXES


def test_prompt_tokens_by_source_keeps_each_source_separate():
    text = '''vllm:prompt_tokens_by_source_total{source="local_compute"} 900
vllm:prompt_tokens_by_source_total{source="local_cache_hit"} 400
vllm:prompt_tokens_by_source_total{source="external_kv_transfer"} 20
'''
    totals = filtered_totals(text)
    assert totals['vllm:prompt_tokens_by_source_total'] == 1320.0
    assert totals['vllm:prompt_tokens_by_source_total.local_compute'] == 900.0
    assert totals['vllm:prompt_tokens_by_source_total.local_cache_hit'] == 400.0
    assert totals['vllm:prompt_tokens_by_source_total.external_kv_transfer'] == 20.0
    assert totals['vllm:prompt_tokens_by_source_total.local_compute'] != 1320.0


def test_scrape_records_errors_in_band(monkeypatch):
    observation = LoadObservation([dict(node='node0', url='http://engine')], Path('unused.jsonl'), 1.0)

    def broken(url, timeout):
        raise OSError('connection refused')

    monkeypatch.setattr('evo_planner.observability.load_observations.open_url', broken)
    record = observation.scrape(dict(node='node0', url='http://engine'))
    assert record['totals'] == {}
    assert 'connection refused' in record['errors']['metrics']


def test_read_records_groups_sorts_and_skips_failed_rows(tmp_path, monkeypatch):
    observation = LoadObservation([dict(node='node0', url='http://engine')], Path('unused.jsonl'), 1.0)
    payload = b'vllm:prompt_tokens_total 12\nvllm:generation_tokens_total 3\n'
    monkeypatch.setattr('evo_planner.observability.load_observations.open_url',
                        lambda url, timeout: Response(payload))
    good = observation.scrape(dict(node='node0', url='http://engine'))
    path = tmp_path / 'load-observations.jsonl'
    path.write_text('\n'.join([
        json.dumps(dict(good, at=2.0)),
        'not json',
        json.dumps(dict(good, at=1.0)),
        json.dumps(dict(good, at=3.0, totals={}, errors=dict(metrics='down'))),
        json.dumps(dict(good, at=4.0, totals={'vllm:prompt_tokens_total': 'bad'})),
        '[]',
    ]) + '\n', encoding='utf-8')
    records = read_records(path)
    assert list(records) == ['http://engine']
    assert [row['at'] for row in records['http://engine']] == [1.0, 2.0]


def test_read_records_missing_file_names_the_path(tmp_path):
    with pytest.raises(ValueError, match='Load observations not found'):
        read_records(tmp_path / 'missing.jsonl')