import json
from pathlib import Path

import pytest

from evo_planner import engine_client


class Response:
    def __init__(self, payload):
        self.payload = payload

    def read(self, *args):
        return self.payload

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


def model_dir(tmp_path, experts=128, top_k=8):
    directory = tmp_path / f'model-{experts}'
    directory.mkdir()
    (directory / 'config.json').write_text(json.dumps(dict(n_routed_experts=experts,
                                                           num_experts_per_tok=top_k)))
    return directory


def test_config_capacities_never_contacts_the_engine(monkeypatch):
    monkeypatch.setattr(engine_client, 'http_json', lambda *a, **k: (_ for _ in ()).throw(
        AssertionError('no /server_info')))
    monkeypatch.setattr(engine_client, 'open_url', lambda *a, **k: (_ for _ in ()).throw(
        AssertionError('no /metrics')))
    got = engine_client.config_capacities([
        dict(node='p0', kv_capacity_tokens=1000, max_running_requests=8, tp_size=2,
             context_limit_tokens=32768),
        dict(node='d0', kv_capacity_tokens=2000, max_running_requests=4, tp_size=2,
             context_limit_tokens=256000)])
    assert got == {'p0': dict(kv_capacity_tokens=1000, max_running_requests=8, tp_size=2,
                              context_limit_tokens=32768),
                   'd0': dict(kv_capacity_tokens=2000, max_running_requests=4, tp_size=2,
                              context_limit_tokens=256000)}
    with pytest.raises(ValueError, match='capacity needs'):
        engine_client.config_capacities([dict(node='x')])
    with pytest.raises(ValueError, match='positive'):
        engine_client.config_capacities([
            dict(node='x', kv_capacity_tokens=1, max_running_requests=1, tp_size=1,
                 context_limit_tokens=0)])


def test_sglang_server_info_is_unchanged(monkeypatch):
    info = dict(max_total_num_tokens=1000, max_running_requests=4, tp_size=2)
    monkeypatch.setattr(engine_client, 'http_json', lambda url, timeout=None: info)
    assert engine_client.worker_capacities([dict(node='node0', url='http://engine')]) == {
        'node0': dict(kv_capacity_tokens=1000, max_running_requests=4, tp_size=2)}


def test_vllm_fallback_reads_tp_max_requests_and_cache_config(monkeypatch):
    def no_server(url, timeout=None):
        raise OSError('404')

    text = 'vllm:cache_config_info{num_gpu_blocks="1024",block_size="16"} 1\n'
    monkeypatch.setattr(engine_client, 'http_json', no_server)
    monkeypatch.setattr(engine_client, 'open_url', lambda url, timeout: Response(text.encode()))
    monkeypatch.setenv('EVOLVING_INFRA_PLANNER_VLLM_TP_SIZE', '2')
    monkeypatch.setenv('EVOLVING_INFRA_PLANNER_VLLM_MAX_RUNNING_REQUESTS', '16')
    monkeypatch.delenv('EVOLVING_INFRA_PLANNER_VLLM_KV_CAPACITY_TOKENS', raising=False)
    capacity = engine_client.worker_capacities([dict(node='node0', url='http://engine')])['node0']
    assert capacity == dict(kv_capacity_tokens=1024 * 16, max_running_requests=16, tp_size=2)


def test_vllm_fallback_requires_the_launch_overrides(monkeypatch):
    monkeypatch.setattr(engine_client, 'http_json',
                        lambda url, timeout=None: (_ for _ in ()).throw(OSError('404')))
    for name in ('EVOLVING_INFRA_PLANNER_VLLM_TP_SIZE',
                 'EVOLVING_INFRA_PLANNER_VLLM_MAX_RUNNING_REQUESTS',
                 'EVOLVING_INFRA_PLANNER_VLLM_KV_CAPACITY_TOKENS'):
        monkeypatch.delenv(name, raising=False)
    with pytest.raises(ValueError, match='EVOLVING_INFRA_PLANNER_VLLM_TP_SIZE'):
        engine_client.worker_capacities([dict(node='node0', url='http://engine')])


def test_vllm_fallback_accepts_an_explicit_capacity(monkeypatch):
    monkeypatch.setattr(engine_client, 'http_json', lambda url, timeout=None: (_ for _ in ()).throw(OSError('404')))
    monkeypatch.setattr(engine_client, 'open_url', lambda url, timeout: (_ for _ in ()).throw(AssertionError('no metrics')))
    monkeypatch.setenv('EVOLVING_INFRA_PLANNER_VLLM_TP_SIZE', '4')
    monkeypatch.setenv('EVOLVING_INFRA_PLANNER_VLLM_MAX_RUNNING_REQUESTS', '32')
    monkeypatch.setenv('EVOLVING_INFRA_PLANNER_VLLM_KV_CAPACITY_TOKENS', '200000')
    capacity = engine_client.worker_capacities([dict(node='node0', url='http://engine')])['node0']
    assert capacity == dict(kv_capacity_tokens=200000, max_running_requests=32, tp_size=4)


def test_served_experts_follows_model_info(monkeypatch, tmp_path):
    path = model_dir(tmp_path)
    monkeypatch.setattr(engine_client, 'open_url',
                        lambda url, timeout: Response(json.dumps(dict(model_path=str(path))).encode()))
    assert engine_client.served_experts(['http://a', 'http://b']) == (128, 8)


def test_served_experts_falls_back_to_v1_models(monkeypatch, tmp_path):
    path = model_dir(tmp_path, experts=64, top_k=4)
    monkeypatch.setattr(engine_client, 'open_url',
                        lambda url, timeout: (_ for _ in ()).throw(OSError('404')))
    monkeypatch.setattr(engine_client, 'http_json',
                        lambda url, timeout=None: dict(data=[dict(root=str(path))]))
    assert engine_client.served_experts(['http://a']) == (64, 4)


def test_served_experts_falls_back_to_the_configured_model(monkeypatch, tmp_path):
    path = model_dir(tmp_path)
    monkeypatch.setattr(engine_client, 'open_url',
                        lambda url, timeout: (_ for _ in ()).throw(OSError('404')))
    monkeypatch.setattr(engine_client, 'http_json', lambda url, timeout=None: dict(data=[]))
    monkeypatch.setenv('EVOLVING_INFRA_PLANNER_MODEL_CONFIG', str(path))
    assert engine_client.served_experts(['http://a']) == (128, 8)


def test_served_experts_accepts_num_experts_from_a_vllm_model_config(monkeypatch, tmp_path):
    path = tmp_path / 'qwen'
    path.mkdir()
    (path / 'config.json').write_text(json.dumps(dict(num_experts=128, num_experts_per_tok=8)))
    monkeypatch.setattr(engine_client, 'open_url',
                        lambda url, timeout: Response(json.dumps(dict(model_path=str(path))).encode()))
    assert engine_client.served_experts(['http://a']) == (128, 8)


def test_served_experts_reads_the_text_config_of_a_multimodal_model(monkeypatch, tmp_path):
    path = tmp_path / 'multimodal'
    path.mkdir()
    (path / 'config.json').write_text(json.dumps(dict(text_config=dict(n_routed_experts=32,
                                                                      num_experts_per_tok=2))))
    monkeypatch.setattr(engine_client, 'open_url',
                        lambda url, timeout: Response(json.dumps(dict(model_path=str(path))).encode()))
    assert engine_client.served_experts(['http://a']) == (32, 2)