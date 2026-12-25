# rs_planner 接口

planner 通过 RouteServer 的 planner-adapter 读取角色和负载：

- `GET/PUT /symmetric_pd/roles`
- `GET /symmetric_pd/backend/loads`
- `GET /symmetric_pd/window`

角色快照包含 `completed_workload` 与 `decode_population`。

引擎侧读取：

- `/server_info`
- `/metrics`
- `cache_config_info` / `vllm:cache_config_info`
- `EVOLVING_INFRA_PLANNER_VLLM_TP_SIZE`

观察拟合保留的指标前缀：

- `vllm:time_to_first_token_seconds`
- `vllm:time_per_output_token_seconds`
- `vllm:inter_token_latency_seconds`
- `vllm:request_time_per_output_token_seconds`
- `vllm:e2e_request_latency_seconds`
- `vllm:prompt_tokens_total`
- `vllm:prompt_tokens_by_source`
- `vllm:generation_tokens_total`
- `vllm:request_success_total`
- `vllm:prefix_cache_hits_total`
- `vllm:prefix_cache_queries_total`
- `vllm:num_requests_running`
- `vllm:num_requests_waiting`
- `vllm:kv_cache_usage_perc`
- `vllm:num_requests_running`
- `vllm:cache_config_info`
- `vllm:inter_token_latency_seconds`
