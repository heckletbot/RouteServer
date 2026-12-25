# rs_planner 配置

每个 `PlannerArgs` 字段对应一个命令行开关。`--config` 读取 JSON，命令行覆盖文件，文件覆盖默认值。

## 启动参数

- `router_url` / `--router-url`：默认值 `None`
- `role_control_token_file` / `--role-control-token-file`：默认值 `None`
- `run_dir` / `--run-dir`：默认值 `None`
- `scratch_dir` / `--scratch-dir`：默认值 `None`
- `workers` / `--workers`：默认值 `None`
- `hosts` / `--hosts`：默认值 `None`
- `prefill_shape_prior` / `--prefill-shape-prior`：默认值 `None`
- `prefill_shape_prior_sha256` / `--prefill-shape-prior-sha256`：默认值 `None`
- `backend` / `--backend`：默认值 `None`
- `learning_secs` / `--learning-secs`：默认值 `1800.0`
- `calibration_segments` / `--calibration-segments`：默认值 `None`
- `calibration_settle_secs` / `--calibration-settle-secs`：默认值 `120.0`
- `calibration_restore_secs` / `--calibration-restore-secs`：默认值 `120.0`
- `decision_period_secs` / `--decision-period-secs`：默认值 `600.0`
- `slice_secs` / `--slice-secs`：默认值 `60.0`
- `switch_standard_errors` / `--switch-standard-errors`：默认值 `2.0`
- `post_switch_exclusion_secs` / `--post-switch-exclusion-secs`：默认值 `120.0`
- `transition_hold_max_secs` / `--transition-hold-max-secs`：默认值 `5.0`
- `observation_gap_max_secs` / `--observation-gap-max-secs`：默认值 `15.0`
- `disable_prefill_observation` / `--disable-prefill-observation`：默认值 `False`
- `prefill_cache_accounting` / `--prefill-cache-accounting`：默认值 `observed`
- `cold_start_stable_change` / `--cold-start-stable-change`：默认值 `0.003`
- `cold_start_max_wait_secs` / `--cold-start-max-wait-secs`：默认值 `1800.0`
- `router_poll_interval_secs` / `--router-poll-interval-secs`：默认值 `3.0`
- `restore_scrape_interval_secs` / `--restore-scrape-interval-secs`：默认值 `3.0`
- `loads_scrape_interval_secs` / `--loads-scrape-interval-secs`：默认值 `1.0`
- `disable_load_observation` / `--disable-load-observation`：默认值 `False`
- `clock_probe_interval_secs` / `--clock-probe-interval-secs`：默认值 `300.0`
- `clock_tolerance_secs` / `--clock-tolerance-secs`：默认值 `0.5`
- `trace_port` / `--trace-port`：默认值 `18500`
- `role_script` / `--role-script`：默认值 `None`
- `shadow` / `--shadow`：默认值 `False`
- `step_events_summary` / `--step-events-summary`：默认值 `None`
- `step_events_jsonl` / `--step-events-jsonl`：默认值 `None`
- `step_events_min_slices` / `--step-events-min-slices`：默认值 `3`
- `step_events_max_missing_fraction` / `--step-events-max-missing-fraction`：默认值 `0.1`
- `router_window_path` / `--router-window-path`：默认值 `/symmetric_pd/window`

## 环境变量

- `EVOLVING_INFRA_PLANNER_ROLE_API_TIMEOUT_SECS`
- `EVOLVING_INFRA_PLANNER_BACKEND_LOADS_TIMEOUT_SECS`
- `EVOLVING_INFRA_PLANNER_SERVER_INFO_TIMEOUT_SECS`
- `EVOLVING_INFRA_PLANNER_MODEL_INFO_TIMEOUT_SECS`
- `EVOLVING_INFRA_PLANNER_METRICS_TIMEOUT_SECS`
- `EVOLVING_INFRA_PLANNER_TRACE_LIST_TIMEOUT_SECS`
- `EVOLVING_INFRA_PLANNER_TRACE_READ_TIMEOUT_SECS`
- `EVOLVING_INFRA_PLANNER_CLOCK_PROBE_TIMEOUT_SECS`
- `EVOLVING_INFRA_PLANNER_CLOCK_PROBE_EXCHANGES`
- `EVOLVING_INFRA_PLANNER_VLLM_TP_SIZE`
- `EVOLVING_INFRA_PLANNER_VLLM_MAX_RUNNING_REQUESTS`
- `EVOLVING_INFRA_PLANNER_VLLM_KV_CAPACITY_TOKENS`
- `EVOLVING_INFRA_PLANNER_MODEL_CONFIG`
