import json
from pathlib import Path

from evo_planner import envs
from evo_planner.planner_args import PlannerArgs
from evo_planner.observability.load_observations import KEEP_PREFIXES

ROOT = Path(__file__).resolve().parents[1]


def read(name):
    return (ROOT / name).read_text(encoding='utf-8')


def test_configuration_documents_every_planner_field():
    text = read('docs/05-configuration.md')
    missing = [name for name in PlannerArgs.__dataclass_fields__ if f'`{name}`' not in text]
    assert not missing


def test_configuration_documents_every_cli_flag():
    text = read('docs/05-configuration.md')
    missing = [name for name in PlannerArgs.__dataclass_fields__
               if f'--{name.replace("_", "-")}' not in text]
    assert not missing


def test_configuration_documents_every_environment_variable():
    text = read('docs/05-configuration.md')
    missing = [name for name in envs.environment_variables if f'`{name}`' not in text]
    assert not missing


def test_templates_use_only_known_keys():
    fields = set(PlannerArgs.__dataclass_fields__)
    for name in ('config/planner_args.template.json', 'config/planner_args.observation.json',
                 'config/planner_args.step_events.json'):
        config = json.loads(read(name))
        assert set(config) <= fields, (name, sorted(set(config) - fields))
        assert set(PlannerArgs.REQUIRED) <= set(config), (name, 'missing required keys')
        roles = {worker['initial_role'] for worker in config['workers']}
        assert roles == {'prefill', 'decode'}
        assert all(worker['node'] == f"node{worker['idx']}" for worker in config['workers'])
        assert all(worker['host'] in {host['index'] for host in config['hosts']}
                   for worker in config['workers'])


def test_observation_template_disables_prefill_observation():
    config = json.loads(read('config/planner_args.observation.json'))
    assert config['disable_prefill_observation'] is True
    assert config['disable_load_observation'] is False


def test_step_events_template_selects_the_step_events_backend():
    config = json.loads(read('config/planner_args.step_events.json'))
    assert config['backend'] == 'step_events'
    assert config['disable_load_observation'] is True
    assert all(worker['kv_capacity_tokens'] > 0 and worker['max_running_requests'] > 0
               and worker['context_limit_tokens'] > 0 for worker in config['workers'])


def test_interface_document_names_the_router_and_engine_contracts():
    text = read('docs/04-interfaces.md')
    for expected in ('/symmetric_pd/roles', '/symmetric_pd/backend/loads', 'completed_workload',
                     'decode_population', '/server_info', '/metrics', 'cache_config_info',
                     'EVOLVING_INFRA_PLANNER_VLLM_TP_SIZE', 'vllm:inter_token_latency_seconds'):
        assert expected in text, expected


def test_reference_artifacts_are_present():
    diff = ROOT / 'docs' / 'reference' / 'CHANGES-planner.diff'
    assert diff.exists() and 'observation_fit.py' in diff.read_text(encoding='utf-8')


def test_keep_prefixes_are_documented_in_the_interface_doc():
    text = read('docs/04-interfaces.md')
    for prefix in ('vllm:prompt_tokens_total', 'vllm:generation_tokens_total',
                   'vllm:request_success_total', 'vllm:time_to_first_token_seconds',
                   'vllm:inter_token_latency_seconds', 'vllm:num_requests_running',
                   'vllm:cache_config_info'):
        assert prefix in text, prefix
        assert prefix in KEEP_PREFIXES or prefix in ('vllm:cache_config_info',)