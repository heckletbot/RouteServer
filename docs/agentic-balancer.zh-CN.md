# Agentic Balancer

Agentic Balancer 按会话把多轮 agent 请求尽量送回最近用过的 worker。该角色的 worker 都达到负载阈值时，请求进入队列。注册名是 `agentic-balancer`，实现在 `pkg/route-server/scheduler/agentic_balancer`。它实现 `ScheduleAlgorithm`，由该角色调度阶段的 `DispatchRequest` 选人。默认角色是 prefill；把 `target-role` 写成 `decode` 时，同一套逻辑改去选 decode worker。

每次决策只看目标角色里当前可用的 worker。分数由负载和会话亲和度组成：负载越低分越高；该会话最近用过的 worker 得到亲和加分，加分随这份剩余容量变小，也随会话离开推理后的时间衰减。利用率达到 `overload-util` 的 worker 留在候选外。一个都不低于阈值时，请求进入优先级队列，等控制器在有容量时交出。队列里已经有人时，新请求进入同一条队列，等轮到自己再打分。

调度器自己声明要采集的指标：`vllm:num_requests_running`、`vllm:num_requests_waiting`、`vllm:kv_cache_usage_perc`，以及实例静态信息里的 `max_num_seqs`。`vllm:kv_cache_usage_perc` 需要 vLLM 不低于 0.11。指标缺失时，该 worker 的 KV 占用按 0 计算。

同一进程、同一角色只配置一个 agentic-balancer。worker 表、会话表和本地在飞表是进程内的一份全局状态，由第一个完成初始化的实例创建。每个调度器实例有自己的队列。同一角色再挂一个实例时，两份队列各自放行，不能互相避让。

参数写在 `scheduler-manager.schedulers[].params`。没写的键使用下表里的默认值。

## 1. 原理

### 利用率

worker 的利用率取请求压力和 KV 占用的较大值：

$$\mathrm{util} = \max\left(\frac{\mathrm{reserved} + \mathrm{Pending}}{1 + \mathrm{MaxNumSeqs}},\ \mathrm{KVUsage}\right)$$

| 量 | 来源 | 用途 |
|---|---|---|
| `reserved` | RouteServer 为该 worker 记下的本地在飞数 | 进入利用率。选中请求时加 1，后续请求事件里减 1 |
| `Pending` | `vllm:num_requests_waiting` | 进入利用率 |
| `KVUsage` | `vllm:kv_cache_usage_perc` | 进入利用率。缺失时按 0 |
| `MaxNumSeqs` | 实例静态信息里的 `max_num_seqs` | 只进入分母。缺失或小于等于 0 时按 1 |
| `InFlight` | `vllm:num_requests_running` | 采集后写在负载查询的描述里。利用率使用上面的 `reserved` |

本地在飞数在 `selectWorker` 提交时写入。`RequestNew` 只把选中的 worker 记进会话历史，不释放这笔计数。除此以外的请求事件会释放计数；释放后控制器被唤醒，队列可以继续交出请求。这笔计数覆盖从选中到下一次请求事件的窗口。生成还在继续时计数已经释放，之后的利用率改看引擎上报的排队数和 KV 占用。

利用率严格小于 `overload-util` 的 worker 才参与打分。等于阈值的 worker 不参与。

### 会话与亲和度

会话标识在请求进入调度之前解析。多个来源给出的 `session_id` 必须相同，冲突则请求在解析阶段失败。来源按下面的顺序收集：

| 顺序 | 来源 | 说明 |
|---|---|---|
| 1 | `X-Dynamo-Session-ID` | 父会话取 `X-Dynamo-Parent-Session-ID` |
| 2 | `thread-id` | Codex。父会话取 `X-Codex-Parent-Thread-ID` |
| 3 | `X-Claude-Code-Agent-ID`，否则 `X-Claude-Code-Session-ID` | 有 Agent-ID 时，Session-ID 只作为父会话；父会话优先取 `X-Claude-Code-Parent-Agent-ID` |
| 4 | `X-OpenCode-Session-ID` | 父会话取 `X-OpenCode-Parent-Session-ID` |
| 5 | `X-Correlation-ID` | 仅当服务配置 `enable-correlation-id-as-session-id` 为 true |
| 6 | 请求体 `session_id` | 父会话取请求体 `parent_session_id` |

标识最长 256 字节，不能含控制字符。`parent_session_id` 会解析并保存在请求上，打分和排队都不用它。没有 `session_id` 时亲和度为 0，请求仍按负载打分。

请求体里的 `priority` 是排队优先级，越大越优先；缺省、负数或超出 int32 时按 0。`output_length` 是预测输出长度，只参与排队权重；缺省时用 `max_tokens`，两者都没有或非法时按 0，排队公式里再按 1 做分母。

会话有两段相位。新建会话处于 Acting，此时还没有 Acting 起点，亲和衰减系数为 1。一次分发真正开始选 worker 时，若会话处于 Acting，就切到 Reasoning，Acting 起点保持不变。请求离开本地在飞表时，若会话处于 Reasoning，就切回 Acting，并把起点设为当前时间。衰减从最近一次切回 Acting 起算：

$$\mathrm{decay} = 2^{-\mathrm{elapsed}/H}$$

`H` 是 `affinity-half-life`。起点为空、半衰期小于等于 0，或经历时间小于等于 0 时，衰减系数为 1。排队中的请求还没开始这次分发，不会改相位，也不会把会话标成在飞。

worker 历史在 `RequestNew` 和 Prefill 成功时更新：目标 worker 移到最前，去掉重复项，长度不超过 `max-worker-history`。下标 0 是最近一次。本次打分用的是决策之前已经写下的历史。最近绑定的 worker 已经不在表里时，控制器清掉该会话的整段历史。

亲和度只看历史位置和衰减。不在历史里为 0：

$$\mathrm{aff} = 0.5^{\mathrm{idx}} \times \mathrm{decay}$$

### 分数

对每个通过阈值的 worker：

$$\mathrm{score} = -\mathrm{util} + \lambda \cdot \mathrm{aff} \cdot \max\left(0,\ 1 - \frac{\mathrm{util}}{U}\right)$$

`λ` 是 `affinity-weight`，`U` 是 `overload-util`。负载项始终拉低分数。亲和项只计算该 worker 还剩下的容量比例，利用率越靠近 `U`，亲和加分越小。`λ` 写成 0 时分数等于负的利用率，负载最低的 worker 胜出。

取得最高分的 worker。分数差在 `1e-9` 以内视为相同，在这些 worker 里均匀随机选一个。

## 2. 调度逻辑

```mermaid
flowchart TD
    start["DispatchRequest"] --> empty{"目标角色有可用 worker?"}
    empty -->|否| fail["返回错误，回退 round-robin"]
    empty -->|是| queued{"队列里已有请求?"}
    queued -->|是| push["按优先级入队"]
    queued -->|否| admit{"有 worker 的利用率低于阈值?"}
    admit -->|是| pick["打分，占本地在飞，直接返回该 worker"]
    admit -->|否| push
    push --> full{"队列已满?"}
    full -->|是| room["尝试先交出一条排队请求再入队"]
    room -->|仍满| failFull["返回队列已满，回退 round-robin"]
    room -->|已入队| wait["等待交出"]
    full -->|否| wait
    wait --> handed["返回选中的 worker"]
    wait --> cancel["客户端取消：不回退"]
    wait --> timeout["超过 dispatch-timeout：不回退"]
```

1. 取目标角色的可用 worker，去掉黑名单中的实例。一个可用 worker 都没有时返回错误。这是普通错误，调度管理器改走该角色的 round-robin。
2. 队列里已经有请求时，新请求进入队列。阈值以下的空位留给已在排队的请求。
3. 队列为空时当场打分。有 worker 低于 `overload-util` 就占一个本地在飞名额并返回它的 ID。全部不低于阈值时，同一次加锁里转入队列。
4. 入队时若已达到 `max-queue-size`，先尝试按队列顺序交出一条已在排队的请求，腾出一个位置后再放入新请求。交出失败则新请求被拒绝，返回队列已满，随后回退 round-robin。已经在队列里的请求保留。
5. 入队的请求等待控制器或下一次腾位把它交出。等待期间客户端取消，返回取消错误。超过 `dispatch-timeout`，返回超时错误。调度器关闭时返回强制取消。这三类错误不回退到 round-robin，避免已经放弃的请求被再派一次。超时正好和交出撞在一起、且客户端还没取消时，采用已经选好的 worker。
6. 控制器在入队、集群状态更新、释放本地在飞，以及影响容量的配置变更时被唤醒，另外每 1 秒做一次定时检查。每一轮按队列顺序尝试，直到交出一条，或每条都试过一次。容量不够的条目放回队列，等待时间继续累计。真正的分发失败才重置等待时间。一轮只交出一条；定时检查会连续做多轮，直到队列空或这一轮交不出人为止。控制器的选主回调目前固定为真，本进程的调度器在运行就会排空自己的队列。

队列顺序用有效权重，权重大的先交出。权重相同则先入队的在前：

$$\mathrm{weight} = \frac{\mathrm{priority} + \eta \times \mathrm{waitSeconds}}{\max(\mathrm{outputLen},\ 1)}$$

`η` 是 `aging-rate`。`η` 为 0 时不做等待提权。输出越长，同样优先级下排名越靠后。黑名单在交出时再滤一次。若这条请求的黑名单盖住了当前全部候选，它被放回队列，等待时间不重置，直到超时或出现可用 worker。

定时检查还做三件事，间隔 1 秒、指标静默阈值 10 秒，这两个时间不是配置项：

- 删除超过 `session-ttl` 没有再被触达的会话，并清掉这些会话的本地在飞记录。
- 把超过 10 秒没有成功拉取到指标的可用 worker 标为不可用。这里的时间是 RouteServer 上次成功请求该 worker `/metrics` 的本地时间，不是引擎自己打在指标上的时间。实例是否可用仍主要由实例管理器的集群更新决定。
- 最近绑定的 worker 已经不在表里时，清掉该会话的 worker 历史。

## 3. 配置参数

下表是省略该键时的代码默认值。写了非法值时初始化失败，进程退出；运行中的配置更新会被拒绝，已经生效的参数保持不变。`affinity-weight` 和 `aging-rate` 允许写成 0。`overload-util` 必须在 `(0, 1]`。`update-interval-ms` 允许负数，负数表示不做周期刷新；实例管理器在各调度器给出的正间隔里取最小的那个。

| 参数 | 说明 | 默认值 |
|---|---|---|
| target-role | 参与打分的 worker 角色 | prefill |
| affinity-weight | 公式里的 λ。0 表示只比利用率 | 0.5 |
| overload-util | 公式里的 U，也是单 worker 的准入阈值 | 0.90 |
| affinity-half-life | 亲和半衰期 H，Go duration | 30s |
| max-queue-size | 队列准入上限。缩容后已在队列里的请求保留，只拒绝新请求 | 1000 |
| aging-rate | 公式里的 η，单位是优先级每秒。0 表示不提权 | 10/60 |
| dispatch-timeout | 入队后的最长等待，Go duration | 30s |
| max-worker-history | 每个会话保留的 worker 历史长度 | 4 |
| session-ttl | 会话上次被触达后的保留时间，Go duration | 30m |
| update-interval-ms | 向实例管理器要求的指标刷新间隔 | 1000 |

服务配置 `server.enable-correlation-id-as-session-id` 默认 false。打开后，`X-Correlation-ID` 才作为 `session_id` 的一个来源。

`session-ttl` 在第一个实例初始化全局状态时生效。状态已经存在后，再次初始化不会按另一个实例的值重建；运行中修改这个键，走配置更新。

旧键仍能读，启动时迁移并打警告。新键和旧键同时写时，新键生效。只写了一半，或旧键的值无法迁移，初始化失败。

| 旧键 | 迁移结果 |
|---|---|
| `beta-load` 与 `gamma-affinity` | `affinity-weight = gamma / beta`。beta 为 0 且没有显式 `affinity-weight` 时初始化失败 |
| `aging-factor` 与 `aging-ttl` | `aging-rate = factor / ttl` 的秒数 |
| `affinity-decay-mid-point` | 对齐到 `affinity-half-life`。只保留衰减到 50% 的时间点 |
| `affinity-decay-k` | 没有对应项，忽略 |
| `load-score-threshold`、`decay-strength`、`min-decay-factor`、`cleanup-interval` | 没有对应项，忽略。清理节奏由控制器的 1 秒周期负责 |

## 4. YAML 文件样例

下面是一份完整的服务配置，以 `deploy/route-server-template.yaml` 为底，改了两处：`server` 下写上 `enable-correlation-id-as-session-id`，并把 prefill 的 `scheduler-name` 换成 `agentic-balancer`，带上当前这组参数。encode 仍是 least-total-load，decode 仍是 abc6。这个调度器挂在已有的角色调度阶段上，pipeline 文件不用改。

```yaml
server:
  addr: <ip>
  http-port: <port>
  name: <name>
  infer-mode: PD
  inference-module-type: v0
  v1-stream-writing-enabled: true
  client-write-timeout-ms: 0
  max-request-body-size-mb: 0  # Request body size limit in MB; 0 means no limit
  rewrite-request-id: true
  anthropic-error-type-config-file-name: anthropic_error_type_config.yaml
  enable-correlation-id-as-session-id: false # X-Correlation-ID is a session_id source only when true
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
      scheduler-name: agentic-balancer
      params:
        target-role: prefill
        affinity-weight: 0.5 # λ; 0 scores by utilization only
        overload-util: 0.90 # U; workers at or above this stay out of scoring
        affinity-half-life: 30s
        max-queue-size: 1000
        aging-rate: 0.16666666666666666 # code default is 10/60 priority per second; 0 disables aging
        dispatch-timeout: 30s
        max-worker-history: 4
        session-ttl: 30m
        update-interval-ms: 1000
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
