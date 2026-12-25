# Coord 弹性路由

Coord 在 PD 分离的调度流程中增加了一条本地执行路径。常规路径分别为 prefill 和 decode；当一侧至少有一个空闲 worker，另一侧的所有 worker 均处于忙状态，Coord 会检查空闲侧能否独立完成请求。它按各候选 worker 的前缀命中计算实际需要处理的 token 数，从符合该角色长度窗口的候选中选择利用率最低的 worker。取得本地并发名额后，由该 worker 以混部而非 PD 分离形态完成请求；未满足条件时，请求继续走常规 PD 路径。

Coord 由 pipeline 的 CoordRoute 阶段调用，目前仅注册 imbalance 策略，实现在 pkg/route-server/scheduler/coord_disaggregation。它不实现 ScheduleAlgorithm，也不提供 DispatchRequest。本地路由命中后，选中的 worker 无论属于 P 侧还是 D 侧，都由 prefill_execute 发起完整生成，后续 decode_schedule 跳过；走常规 PD 路径时，仍由原有的 prefill 和 decode 调度器分别选择 worker。

字段约束和 pipeline 接线见[配置说明](config-spec.zh-CN.md)中的 coord-routing 一节。

## 1. 原理

在 PD 分离架构中，prefill 和 decode 由各自的 worker 池处理。当一侧仍有空闲 worker、另一侧已全忙时，常规 PD 路径仍需将请求发往繁忙的一侧。imbalance 在这种情况下检查空闲侧的候选 worker：若某个候选的待计算 token 数落在其角色的配置窗口内，可由该 worker 完成 prefill 和 decode。若未形成上述负载失衡，或没有候选满足窗口条件，请求仍走常规 PD 路径。

每次决策基于同一份 worker 快照，只纳入状态为可用的 prefill 和 decode 实例。encode 等其他角色不参与判断。

| 快照字段 | 指标 | 用途 |
|---|---|---|
| `InFlight` | `vllm:num_requests_running` | 判断空闲，并进入利用率 |
| `Pending` | `vllm:num_requests_waiting` | 判断空闲，并进入利用率 |
| `KVCache.UsagePerc` | `vllm:kv_cache_usage_perc` | 判断空闲，并进入利用率 |
| `MaxNumSeqs` | 实例静态信息里的 `max_num_seqs` | 只进入利用率。缺失或小于等于 0 时按 1 算 |
| `UpdatedAt` | 这份快照的更新时间 | 超过 `metrics-stale-seconds` 视为过期 |

仅当下列条件全部满足时，worker 才被判定为空闲。

- 快照未过期。
- 排队数不超过 `idle-max-waiting`。
- 在飞数不超过该角色的上限：prefill 用 `idle-max-running-p`，decode 用 `idle-max-running-d`。
- KV 占用不超过 `idle-max-kv-usage`。
- 该角色窗口打开时，这个 worker 上已经占住的本地名额小于 `*-hybrid-max-inflight`。

默认配置下，空闲就是排队为 0、在飞为 0、KV 占用不超过 0.50，并且本地名额还没用满。

角色的 `*-hybrid-max-input-tokens` 设为 0 时，该角色不接收本地路由请求，但仍参与 P/D 两侧的负载判断。此时，worker 的忙闲状态仍根据快照时效、排队请求数、在飞请求数和 KV 占用率判定，不检查本地并发名额。因此，即使 `*-hybrid-max-inflight` 设为 0，也不会因此将该侧判定为全忙。

只有当一侧至少有一个 worker、所有 worker 的快照均未过期，且没有任何 worker 满足空闲条件时，才将该侧判定为全忙。过期的 worker 不计为空闲；但只要有快照过期，就无法确认该侧全忙。快照中没有任何 worker 的一侧也不判为全忙。

前缀命中仅用于判断候选 worker 的待计算 token 数是否落在角色窗口内，不影响忙闲判定或利用率排序。若 Conductor 的 `/query` 返回该 worker 的命中结果，则从输入 token 数中扣除 Disk 字段给出的总命中数。Disk 已包含更快缓存层的命中，不再逐层相加。若查询未返回结果，或结果中没有该 worker，则按输入 token 总数计算。若请求缺少用于查询的 token ID，则待计算 token 数记为 0。

## 2. 调度逻辑

```mermaid
flowchart TD
    start["请求进入 CoordRoute"] --> gate{"请求已带 kv_transfer_params?"}
    gate -->|是| pdInternal["PD · internal_pd_request"]
    gate -->|否| idle{"恰好一侧有空闲 worker，另一侧全忙?"}
    idle -->|否| pdIdle["PD · no_idle_worker"]
    idle -->|是| window{"该侧空闲 worker 里，有人的计算长度落在窗口内?"}
    window -->|否| pdWindow["PD · outside_role_window"]
    window -->|是| pick["取利用率最低的那个 worker"]
    pick --> slot{"该 worker 还有本地在飞名额?"}
    slot -->|否| pdRace["PD · reservation_race"]
    slot -->|是| local["本地路由：整段发给这个 worker"]
```

1. 排除 PD 内部请求。若请求体已包含 `kv_transfer_params`，则沿用原有 PD 路径，回落原因为 `internal_pd_request`。
2. 判断 P/D 两侧是否失衡。只有一侧至少有一个空闲 worker，且对侧 worker 均忙时，才进入下一步。其他情况沿用 PD 路径，回落原因为 `no_idle_worker`。此步骤仅判断负载状态，不检查 token 长度。
3. 按角色窗口筛选候选。对空闲侧的每个空闲 worker，根据其前缀命中计算待计算 token 数。候选须同时满足三个条件：角色窗口已开启、待计算 token 数大于 `0`，且落在闭区间 `[下限, 上限]` 内。例如，decode 的上下限分别为 `0` 和 `1024` 时，实际接受的范围为 `(0, 1024]`；prefill 的推荐范围为 `[32768, 204800]`，包含两个端点。若无候选满足条件，则沿用 PD 路径，回落原因为 `outside_role_window`。
4. 按利用率选择 worker。在通过窗口筛选的候选中，选择利用率最低且严格小于 `1` 的 worker。利用率取请求负载与 KV 占用率中的较大值：

$$\mathrm{util} = \max\left(\frac{\mathrm{InFlight} + \mathrm{Pending}}{1 + \mathrm{MaxNumSeqs}},\ \mathrm{KVUsage}\right)$$

`MaxNumSeqs` 小于等于 0 时，分母里的它按 1 计算。比较的初始值是 1，只有利用率严格小于 1 的 worker 会被选中。推荐的空闲阈值下，空闲 worker 的利用率低于 1。利用率相同则留下遍历时先遇到的那个，顺序来自当次快照，算法不做随机。两个 worker 都在窗口里时，前缀命中更多的那个不会因此被选中。
5. 预留本地并发名额。多个并发请求可能基于同一份快照选中同一个 worker。因此，选定 worker 后，RouteServer 还需在进程内为该请求预留一个名额。每个 worker 的名额上限由其角色的 `*-hybrid-max-inflight` 决定；若预留失败，请求沿用 PD 路径，回落原因为 `reservation_race`。快照中的 `InFlight` 由引擎上报；本地占槽数由 RouteServer 维护，记录已预留但尚未释放的本地请求。名额在向客户端写回响应时释放；请求结束时，无论成功、失败、取消还是超时，都会再次尝试释放。释放按名额令牌执行，重复释放同一令牌不会影响其他请求。
6. 执行本地生成。预留成功后，将选中的 worker ID 写入请求的 prefill 实例槽位。`prefill_schedule` 直接使用该实例，不再调用 `DispatchRequest`。这里的 prefill 是 pipeline 的槽位名：即使选中的是 decode worker，也写入同一槽位，因为完整生成请求统一由 `prefill_execute` 发出。生成结果通过 pipeline 返回客户端，`decode_schedule` 按 `skip_if_coord_local` 跳过。若请求回落到常规 PD 路径，Coord 不写入实例槽位，`prefill_schedule` 和 `decode_schedule` 仍分别调用各自调度器的 `DispatchRequest`。

| 回落原因 | 含义 |
|---|---|
| `internal_pd_request` | 请求体里已经有 `kv_transfer_params` |
| `no_idle_worker` | 没有形成「恰好一侧空闲、另一侧全忙」。两侧都空闲、两侧都忙、某一侧没有 worker，或某一侧快照过期，都是这个原因 |
| `outside_role_window` | 失衡已经成立，但空闲一侧没有 worker 的计算长度落进该角色窗口 |
| `reservation_race` | 策略选中了 worker，占槽时名额已经被并发请求取走 |

## 3. 配置参数

`coord-routing` 和 pipeline 里的 `CoordRoute` 阶段必须同时存在，只写其中一个时启动失败。没有结构体标签默认值：没写的数字是 0。半填配置、旧键 `local-min-input-tokens`、两侧窗口都关闭，都会在启动期失败。下表的推荐值是建议写法，不是省略后自动填上的默认值。

| 参数 | 说明 | 推荐值 |
|---|---|---|
| strategy | 决策名。已注册的名字目前是 `imbalance` | imbalance |
| metrics-stale-seconds | 超过该秒数的快照不算空闲，必须大于 0 | 3 |
| idle-max-waiting | 空闲 worker 允许的排队请求数，必须大于等于 0 | 0 |
| idle-max-running-p | 空闲 prefill 允许的在飞请求数，必须大于等于 0 | 0 |
| idle-max-running-d | 空闲 decode 允许的在飞请求数，必须大于等于 0 | 0 |
| idle-max-kv-usage | 空闲 worker 允许的 KV 占用，必须在 `[0, 1]`。写成 0 时，只有 KV 占用为 0 才算空闲 | 0.50 |
| p-hybrid-max-inflight | 单个 prefill 上的本地在飞上限。prefill 窗口打开时必须大于等于 1，窗口关闭时允许 0 | 2 |
| d-hybrid-max-inflight | 单个 decode 上的本地在飞上限。decode 窗口打开时必须大于等于 1，窗口关闭时允许 0 | 2 |
| p-local-min-input-tokens | prefill 窗口下限，含本数。必须大于等于 0，且不超过 prefill 上限 | 32768 |
| d-local-min-input-tokens | decode 窗口下限，含本数。必须大于等于 0，且不超过 decode 上限。长度为 0 仍走 PD | 0 |
| p-hybrid-max-input-tokens | prefill 窗口上限，含本数。0 表示 prefill 不参与本地路由，此时下限必须为 0 | 204800 |
| d-hybrid-max-input-tokens | decode 窗口上限，含本数。0 表示 decode 不参与本地路由，此时下限必须为 0。推荐 1024 时实际接受 `(0, 1024]` | 1024 |

## 4. YAML 文件样例

下面两份都是完整文件。服务配置以 `deploy/route-server-template.yaml` 为底，只改了两处：`server.inference-module-type` 改为 `pipeline`，并在 `server` 下写入 `coord-routing`。`coord-routing` 是 `server` 的字段，写在文件顶层不会被读到。pipeline 以 `deploy/pipelines/pd_separate.yaml` 为底，增加 `CoordRoute` 阶段，并让后续阶段顺着 `dependsOn` 到达它。

服务配置：

```yaml
server:
  addr: <ip>
  http-port: <port>
  name: <name>
  infer-mode: PD
  inference-module-type: pipeline
  v1-stream-writing-enabled: true
  client-write-timeout-ms: 0
  max-request-body-size-mb: 0  # Request body size limit in MB; 0 means no limit
  rewrite-request-id: true
  anthropic-error-type-config-file-name: anthropic_error_type_config.yaml
  trace:
    enable-trace-token-log: true
    type:
      - log
    otel-config:
      jaeger-endpoint:
      jaeger-service-name: RouteServer
      span-update-seconds: 5
      trace-sample-rate: 1.0
  response-header-blacklist:
  - header: "Date"
    prefix-matching: false
  - header: "Server"
    prefix-matching: false
  - header: "X-Pad"
    prefix-matching: false
  - header: "X-Accel-"
    prefix-matching: true
  rate-limit:
    max-concurrent-requests: 10000
    non-reference-apis:
      enabled: false  # Enable rate limiting for non-reference APIs (default off: no rate limiting)
      requests-per-minute: 60  # 60 RPM
      exempt-paths:  # Reference APIs exempt from rate limiting
        - "/v1/chat/completions"
        - "/v1/completions"
        - "/v1/metaserver"
      cleanup-interval-minutes: 5  # Cleanup expired entries every 5 minutes
  tls:
    enable-https: false
    cert-file:
    key-file:
    ca-cert-file:
    skip-verify: false
    enable-mtls: true
  ops-tls:
    enable-https: false
    cert-file:
    key-file:
    ca-cert-file:
    skip-verify: false
    enable-mtls: true
  enable-ops-apis-on-service-port: true
  coord-routing:
    strategy: imbalance
    metrics-stale-seconds: 3
    idle-max-waiting: 0
    idle-max-running-p: 0
    idle-max-running-d: 0
    idle-max-kv-usage: 0.50
    p-hybrid-max-inflight: 2
    d-hybrid-max-inflight: 2
    p-local-min-input-tokens: 32768
    d-local-min-input-tokens: 0
    p-hybrid-max-input-tokens: 204800
    d-hybrid-max-input-tokens: 1024
logger:
  enabled: true
  filename: <dir_to_log>/route-server.log
  max-size: 1024
  max-age: 15
  max-backups: 10
  local-time: true
  compress: true
  level: info
  write-format: text
http:
  global-client-en: true
  request-timeout: 54000
  max-conns-per-host: 2048
  max-idle-conns: 40960
  max-idle-conns-per-host: 1800
  idle-conn-timeout: 110
  connection-retry: 3
  dialer-timeout: 600
  dialer-keepalive: 5
  tls:
    enable-https: false
    enable-mtls: true
    cert-file:
    key-file:
    ca-cert-file:
    skip-verify: false
instance-manager:
  required-roles:
    - prefill
    - decode
  instance-client-type: vllm
  health-check-config:
    event-threshold-interval-ms: 1000
    probe-infer-request-timeout-ms: 10000
    rest-health-common-config:
      interval-ms: 10000
      health-check-timeout-ms: 10000
      max-concurrency: 1000
      batch-size: 1
    fallback-health-checker:
      enable: true
      resume-check-interval-ms: 1000
      resume-time-ms: 90000
    available-checkers:
      rest-health:
        enable: true
        fail-on-500-directly: true
        consecutive-time: 3
      request-failures:
        enable: true
        consecutive-failure: false
        time-window-ms: 90000
        max-failures: 3
        failure-conditions:
          request-timeout: true
          status-codes:
            - 500
            - 501
            - 502
            - 503
        fake-request:
          enable: true
          time-interval-ms: 12000
          max-fake-request-time: 5
          failure-threshold: 3
      link-down-failures:
        enable: false
        time-window-ms: 90000
        max-failures: 3
      link-blacklist-config:
        enable: true
        link-block-threshold: 3
        entry-gc-interval-ms: 1000
        link-block-windows-ms: 180000
        link-block-tag-valid-time-ms: 600000
        instance-block-ratio: 70
      hang-checker:
        enable: true
        leader-check-interval-ms: 1000
        worker-hang-tag-valid-time-ms: 10000
        enable-probe-before-hang-check: true
        hang-probe-interval-ms: 60000
        hang-probe-timeout-ms: 10000
        max-consecutive-invalid-probes: 3
        hang-message-keywords:
          - "KV cache load failed"
        hang-thresholds:
          - role: encode
            max-non-active-time-ms: -1
            skip-non-stream: false
          - role: prefill
            max-non-active-time-ms: -1
            skip-non-stream: false
          - role: decode
            max-non-active-time-ms: 60000
            skip-non-stream: true
    unavailable-checkers:
      rest-health:
        enable: true
        consecutive-time: 9
        enable-probe-infer-request: true
  broadcast-request-whitelist:
    - path: "/version"
      methods: ["GET"]
    - path: "/v1/models"
      methods: [ "GET" ]
    - path: "/server_info"
      methods: [ "GET" ]
    - path: "/load"
      methods: [ "GET" ]
    - path: "/ping"
      methods: [ "GET","POST" ]
    - path: "/tokenize"
      methods: [ "POST" ]
    - path: "/detokenize"
      methods: [ "POST" ]
    - path: "/v1/embeddings"
      methods: [ "POST" ]
    - path: "/pooling"
      methods: [ "POST" ]
    - path: "/classify"
      methods: [ "POST" ]
    - path: "/score"
      methods: [ "POST" ]
    - path: "/v1/score"
      methods: [ "POST" ]
    - path: "/v1/audio/transcriptions"
      methods: [ "POST" ]
    - path: "/rerank"
      methods: [ "POST" ]
    - path: "/v1/rerank"
      methods: [ "POST" ]
    - path: "/v2/rerank"
      methods: [ "POST" ]
    - path: "/reset_prefix_cache"
      methods: [ "POST" ]
    - path: "/sleep"
      methods: [ "POST" ]
    - path: "/wake_up"
      methods: [ "POST" ]
    - path: "/is_sleeping"
      methods: [ "GET" ]
    - path: "/invocations"
      methods: [ "POST" ]
    - path: "/v1/load_lora_adapter"
      methods: [ "POST" ]
    - path: "/v1/unload_lora_adapter"
      methods: [ "POST" ]
    - path: "/v1/messages/count_tokens"
      methods: ["POST"]
monitor:
  monitor-client-type: none
metrics:
  enable: true
  duration: 60
  metrics-collector-config-file-name: metrics_config_vllm_0.11.0.yaml
  fine-grained-tpot: false
apc-manager:
  enable: true
  strategies:
    hash:
      block-size-bytes: 8000 # byte size of one hash block
      max-blocks: 32 # maximum number of blocks
      match-threshold: 0.0 # matching ratio threshold, apc scheduling will be performed when greater than this threshold

      # Algorithm common configuration (memory management)
      max-entries: 32768 # maximum number of entries
      max-memory-mb: 512 # maximum memory usage
      cache-ttl-sec: 3600 # timeout duration, unit: seconds
conductor:
  enabled: false # enable Mooncake Conductor prefix-hit queries; RouteServer does not register instances
  base-url: http://127.0.0.1:13333 # absolute http/https URL of the Conductor service
  request-timeout-ms: 1000 # retained; RouteServer does not call /register or /unregister
  query-timeout-ms: 100 # timeout of one /query call, kept short because it is on the request path
  retry-interval-ms: 30000 # retained; RouteServer does not retry registration
  block-size: 128 # must equal the inference engine's actual KV cache block size
  register-roles: prefill # retained; RouteServer does not register instances from this list
  token-source: render # render: POST /v1/chat/completions/render; tokenize: POST /tokenize
scheduler-manager:
  system-prompt-length: 100
  slo-scheduling:
    slo-enable: false
    slo-fallback-enable: true
    slo-group-healthy-threshold: 1
  schedulers:
    - instance-role: encode
      scheduler-name: least-total-load
      params:
        verbose: false
    - instance-role: prefill
      scheduler-name: apc # use APC scheduling
      params:
        default-batch-size: 64 # default batch-size, will be used when prefill instance return invalid batch-size
        prefix-load-base: 1 # additional base load added when predicting with this request, when set to 0, prefix completely matched predictions will have 0 added to p instance
    - instance-role: decode
      scheduler-name: abc6
      params:
        metrics-overdue-interval-ms: 100 # metrics overdue interval, when syncing metrics, metrics older than this time will be discarded
        update-interval-ms: -1 # metrics update interval, needs to be configured after enabling prometheus, default is -1, meaning no metrics update
        needStats: "vllm:num_requests_running,vllm:num_requests_waiting" # metrics type, needs to be configured after enabling prometheus
  remote-schedule:
    enabled: true
    remote-type: endpoint
    remote-endpoint: <remote_endpoint>
    need-content: false
    timeout-ms: 1000
    cleanup-interval-ms: 60000
cluster:
  type: singleton
  verbose: true
  role_candidate: true
  etcd:
    etcd-endpoints:
      - <etcd_endpoint1>
      - <etcd_endpoint2>
      - <etcd_endpoint3>
    dial-timeout-ms: 5000
    retry-time: 10
    retry-interval-sec: 5
    lease-ttl-sec: 3
    lease-refresh-interval-ms: 1000
    auto-sync-interval-sec: 10
    tls:
      enable-https: false
      enable-mtls: true
      cert-file:
      key-file:
      ca-cert-file:
      skip-verify: false
probe:
  readiness:
    prefill: 1
    decode: 1
  circuit-breaker:
    enable: true # whether to enable the circuit breaker function
    failure-rate-threshold: 0.8 # failure rate threshold, circuit breaker will be triggered when failure rate exceeds this value (0.0-1.0)
    min-request-count: 10 # minimum request count, only judge whether to trigger circuit breaker when the number of requests in the circuit breaker window reaches this value
    check-window-sec: 600 # circuit breaker window time, unit: seconds

peer-client:
  http:
    request-timeout: 14400
    max-conns-per-host: 2048
    max-idle-conns: 40960
    max-idle-conns-per-host: 1800
    idle-conn-timeout: 110
    dialer-timeout: 600
    dialer-keepalive: 5
    tls:
      enable-https: false
      enable-mtls: true
      cert-file:
      key-file:
      ca-cert-file:
      skip-verify: false
  send-with-domain: false
  domain: leader_domain
```

pipeline：

```yaml
infer_modes:
  - PD
  - PD-AM
description: pipeline for fully disaggregated prefill\decode mode with coord local routing.
pipeline_cfg:
  api_endpoints:
    - path: "/v1/chat/completions"
      methods: [ "POST" ]
      handler: chat_completions_infer
    - path: "/v1/completions"
      methods: [ "POST" ]
      handler: completions_infer
    - path: "/v1/messages"
      methods: [ "POST" ]
      handler: messages_infer
  phases:
    - name: coord_route
      type: CoordRoute
      span_name: coord_stage
      stage_name: Coord
    - name: prefill_schedule
      type: Schedule
      span_name: prefill_stage
      stage_name: Prefill
      schedule_params:
        instance_type: prefill
        skip_policy: no_skip
        request_load:
          - usage
          - text
          - bytes
      dependsOn:
        - coord_route
    - name: prefill_execute
      type: Execute
      span_name: prefill_stage
      stage_name: Prefill
      execute_params:
        instance_type: prefill
        pre_process_request_funcs:
          - coord_prepare_request
        post_process_funcs:
          - coord_post_response
        post_phase_funcs:
          - coord_post_phase
      dependsOn:
        - prefill_schedule
    - name: decode_schedule
      type: Schedule
      span_name: decode_stage
      stage_name: Decode
      schedule_params:
        instance_type: decode
        skip_policy: skip_if_coord_local
        request_load:
          - usage
          - text
          - bytes
      dependsOn:
        - prefill_execute
    - name: decode_execute
      type: Execute
      span_name: decode_stage
      stage_name: Decode
      execute_params:
        instance_type: decode
        pre_process_request_funcs:
          - decode_prepare_request
        post_process_funcs:
          - decode_post_response
        post_phase_funcs:
          - complete_post_phase
      dependsOn:
        - decode_schedule
  success_phase:
    name: pd_success
    type: default_success
  error_phase:
    name: pd_failure
    type: default_fail
```
