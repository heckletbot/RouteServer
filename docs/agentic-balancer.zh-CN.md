# Agentic Balancer

Agentic Balancer 面向多轮 Agent 请求，在负载允许的情况下，优先将同一会话的后续请求发给近期处理过该会话的 worker。调度器注册名为 agentic-balancer，实现在 pkg/route-server/scheduler/agentic_balancer。它实现 ScheduleAlgorithm 接口，目标角色的调度阶段通过 DispatchRequest 选择 worker。默认调度 prefill worker；将 target-role 设为 decode 后，同一套策略用于 decode 侧。

每次调度只考虑目标角色中当前可用、且利用率低于 overload-util 的 worker。评分综合考虑当前负载和会话亲和度：负载越低，基础分越高；近期处理过该会话的 worker 可获得额外加分。worker 的剩余容量越少，或距该会话上次推理结束的时间越长，亲和加分就越小。没有利用率低于阈值的 worker 时，请求进入优先级队列，等待有容量时由控制器放行。目标角色下没有可用 worker 时，返回普通调度错误，由调度管理器回退到 round-robin。队列非空时，新请求也先入队，轮到该请求时再为它选择 worker。

调度器声明需要采集三项运行指标：vllm:num_requests_running、vllm:num_requests_waiting 和 vllm:kv_cache_usage_perc，并读取实例静态配置中的 max_num_seqs。其中，vllm:kv_cache_usage_perc 要求 vLLM 0.11 或更高版本；若某个 worker 缺少该指标，其 KV 缓存占用率按 0 计算。

同一进程内，每个角色只应配置一个 Agentic Balancer。worker 状态、会话历史和在途请求记录由首个完成初始化的实例创建，并在进程内共享；优先级队列则由各调度器实例独立维护。如果同一角色配置多个实例，它们会各自放行队列中的请求，彼此不会协调。

## 1. 原理

### 利用率

worker 的利用率取请求压力和 KV 占用的较大值：

$$\mathrm{util} = \max\left(\frac{\mathrm{reserved} + \mathrm{Pending}}{1 + \mathrm{MaxNumSeqs}},\ \mathrm{KVUsage}\right)$$

| 变量 | 来源 | 在调度中的用途 |
|---|---|---|
| `reserved` | RouteServer 为每个 worker 维护的调度预留数 | 参与利用率计算。请求分配给该 worker 时加 1，释放预留时减 1。 |
| `Pending` | `vllm:num_requests_waiting` | 参与利用率计算，反映引擎侧的排队请求数。 |
| `KVUsage` | `vllm:kv_cache_usage_perc` | 参与利用率计算，反映 KV 缓存占用率。指标缺失时按 0 处理。 |
| `MaxNumSeqs` | 实例静态信息中的 `max_num_seqs` | 用于请求负载项的分母。缺失或小于等于 0 时按 1 处理。 |
| `InFlight` | `vllm:num_requests_running` | 仅用于负载查询结果的展示。利用率计算使用 `reserved`，不使用 `InFlight`。 |

`selectWorker` 确认分配时，为选中的 worker 增加一笔调度预留。`RequestNew` 只更新会话历史，不释放预留；收到其他请求事件时，调度器释放该预留，并唤醒队列控制器，重新检查是否可以放行请求。

`reserved` 只记录从确认分配到释放预留这段时间内的请求。预留释放时，请求可能仍在生成，但此后不再计入 `reserved`。调度器继续根据引擎上报的排队请求数和 KV 缓存占用率评估负载。

只有利用率严格低于 `overload-util` 的 worker 才参与打分。

### 会话与亲和度

调度前先解析会话标识。调度器按下表顺序收集各来源提供的 `session_id`。如果多个来源同时提供了会话标识，其值必须一致；否则请求在解析阶段失败。

| 顺序 | 来源 | 说明 |
|---|---|---|
| 1 | `X-Dynamo-Session-ID` | 父会话取 `X-Dynamo-Parent-Session-ID` |
| 2 | `thread-id` | Codex。父会话取 `X-Codex-Parent-Thread-ID` |
| 3 | `X-Claude-Code-Agent-ID`，否则 `X-Claude-Code-Session-ID` | 有 Agent-ID 时，Session-ID 只作为父会话；父会话优先取 `X-Claude-Code-Parent-Agent-ID` |
| 4 | `X-OpenCode-Session-ID` | 父会话取 `X-OpenCode-Parent-Session-ID` |
| 5 | `X-Correlation-ID` | 仅当服务配置 `enable-correlation-id-as-session-id` 为 true |
| 6 | 请求体 `session_id` | 父会话取请求体 `parent_session_id` |

会话标识最多为 256 字节，不得包含控制字符。解析出的 `parent_session_id` 随请求保存，不参与打分或排队。未提供 `session_id` 时，会话亲和度为 0，调度器仍按负载为候选 worker 打分。

请求体中的 `priority` 决定排队优先级，数值越大，优先级越高。未提供、为负数或超出 `int32` 范围时，按 0 处理。`output_length` 表示预计输出长度，仅用于计算排队权重；未提供时取 `max_tokens`。两者均未提供或取到的值非法时，预计输出长度记为 0；用作排队公式的分母时按 1 计算。

会话有 `Acting` 和 `Reasoning` 两个阶段。新会话处于 `Acting`，尚未记录起始时间，衰减系数为 1。请求开始选择 worker 时，如果会话仍处于 `Acting`，就切换到 `Reasoning`，保留原有的 `Acting` 起始时间。请求从 RouteServer 的本地预留记录中移除时，如果会话处于 `Reasoning`，就切回 `Acting`，并将当前时间记为新的起点。请求在队列中等待时，不改变会话阶段，也不登记调度预留。亲和度从最近一次切回 `Acting` 的时刻开始衰减：

$$\mathrm{decay} = 2^{-\mathrm{elapsed}/H}$$

其中，$\mathrm{elapsed}$ 是距该时刻的时间，$H$ 是 `affinity-half-life`。未记录起点、$H \le 0$ 或 $\mathrm{elapsed} \le 0$ 时，衰减系数取 1。

收到 `RequestNew` 事件或 Prefill 成功时，调度器将目标 worker 移到会话历史的首位，移除重复项，并保留至多 `max-worker-history` 条记录。下标从 0 开始，0 对应最近一次使用的 worker。本次打分使用决策前已有的历史。如果最近绑定的 worker 已不在 worker 表中，控制器会清空该会话的 worker 历史。

worker 在会话历史中的位置越靠前，亲和度越高，不在会话历史中的 worker，亲和度为 0。设其历史下标为 $\mathrm{idx}$，则亲和度为：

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

1. **筛选可用实例。** 获取目标角色下可用的 worker，并排除黑名单中的实例。筛选后没有可用实例时，返回普通调度错误，由调度管理器回退到该角色的 `round-robin`。

2. **检查队列。** 队列非空时，新请求直接入队，已有排队请求优先使用利用率低于阈值的 worker。

3. **尝试直接分发。** 队列为空时，对利用率低于 `overload-util` 的 worker 打分。选中实例后，为该请求登记一笔调度预留，并返回 worker ID。若所有实例的利用率均达到或超过阈值，则在同一临界区内将请求转入队列。

4. **处理队列已满。** 队列达到 `max-queue-size` 时，先按队列顺序尝试分发一条已排队的请求，腾出位置后再接纳新请求。若未能腾出位置，调度器返回队列已满错误，由调度管理器将新请求回退到 `round-robin`。已有排队请求保留在队列中。

5. **等待分发。** 入队后，请求由控制器分发，也可能在后续请求触发队列腾位时被分发。等待期间，客户端取消、超过 `dispatch-timeout` 或调度器关闭时，分别返回取消、超时或强制取消错误。这三类错误均不触发 `round-robin` 回退。如果等待超时与分发成功同时发生，且客户端尚未取消，则使用已选中的 worker。

6. **推进队列。** 请求入队、集群状态更新、调度预留释放或影响容量的配置变更，都会唤醒控制器；此外，控制器每隔 1 秒检查一次队列。每轮按队列顺序尝试，各请求至多检查一次，成功分发一条即结束本轮。因容量不足未能分发的请求放回队列，等待时间继续累计；只有实际分发失败才重置等待时间。定时检查可连续执行多轮，直到队列为空，或某一轮未能分发任何请求。当前选主回调固定返回 `true`，各进程中的控制器独立处理各自的队列。

队列按有效权重从高到低排列；权重相同时，先入队的请求优先分发。

$$
\mathrm{weight} =
\frac{\mathrm{priority} + \eta \times \mathrm{waitSeconds}}
     {\max(\mathrm{outputLen}, 1)}
$$

其中，$\eta$ 对应 `aging-rate`，控制请求权重随等待时间增长的速度。设为 0 时，等待时间不影响权重。优先级和等待时间相同时，预计输出越长，权重通常越低。分发时，调度器重新按该请求的黑名单筛选候选 worker。如果所有候选都被排除，请求放回队列，已累计的等待时间不清零。请求继续等待，直到出现符合条件的 worker 或等待超时。控制器每隔 1 秒执行一次定时检查，除推进队列外，还会：

- 删除超过 `session-ttl` 未被访问的会话，并清除这些会话对应的调度预留记录。
- 将超过 60 秒没有成功拉取到指标的可用 worker 标记为不可用。这里的时间是 RouteServer 上次成功请求该 worker `/metrics` 的本地时间，不是引擎打在指标上的时间。worker 是否可用仍主要由实例管理器根据集群状态更新。
- 如果会话最近绑定的 worker 已不在 worker 表中，清空该会话的 worker 历史。

检查间隔和指标静默阈值均为固定值，不可配置。

## 3. 配置参数

下表列出未配置时使用的默认值。写了非法值时初始化失败，进程退出；运行中的配置更新会被拒绝，已经生效的参数保持不变。配置里如果还写着已删除的旧键，初始化同样失败。

| 参数 | 说明 | 默认值 |
|---|---|---|
| `target-role` | 调度目标角色，可选 `prefill` 或 `decode`。 | `prefill` |
| `affinity-weight` | 会话亲和度权重，对应评分公式中的 $\lambda$。设为 `0` 时，仅按利用率打分。 | `0.5` |
| `overload-util` | 单个 worker 的利用率阈值，对应公式中的 $U$。取值范围为 `(0, 1]`，只有利用率严格低于该值的 worker 才参与打分。 | `0.90` |
| `affinity-half-life` | 会话亲和度的半衰期，对应公式中的 $H$，使用 Go duration 格式。 | `30s` |
| `max-queue-size` | 允许入队的请求数量上限。调低上限不会移除已排队的请求；队列达到上限时，新请求需等队列腾出位置后才能入队。 | `1000` |
| `aging-rate` | 等待提权速率，对应排队公式中的 $\eta$，表示每等待一秒增加的优先级分值。设为 `0` 时，等待时间不增加优先级。 | `10/60` |
| `dispatch-timeout` | 请求入队后的最长等待时间，使用 Go duration 格式。 | `30s` |
| `max-worker-history` | 每个会话最多保留的历史 worker 数。 | `4` |
| `session-ttl` | 会话自最近一次被访问起的保留时间，使用 Go duration 格式。 | `30m` |
| `update-interval-ms` | 调度器向实例管理器请求的指标刷新间隔，单位为毫秒。负数表示该调度器不要求周期刷新。实例管理器取各调度器上报的最小正间隔。 | `1000` |

`server.enable-correlation-id-as-session-id` 默认为 `false`。启用后，`X-Correlation-ID` 才会参与 `session_id` 解析。

进程内共享状态首次创建时，使用负责初始化的实例所配置的 `session-ttl`。后续实例初始化时复用该状态，不会覆盖这个值。运行期间修改 `session-ttl`，通过配置更新流程生效。

## 4. YAML 文件样例

下面是一份完整的服务配置，以 `deploy/route-server-template.yaml` 为底，改了三处：`server` 下写上 `enable-correlation-id-as-session-id`，把 prefill 的 `scheduler-name` 换成 `agentic-balancer` 并带上当前这组参数，再把 `monitor-client-type` 改成 `prometheus`。模板里的 `none` 不会向 worker 拉取 `/metrics`，`Pending` 和 KV 占用会一直是 0。白名单用 `deploy/prometheus-template.yaml`，里面已经列了上面三项 vLLM 指标。`prometheus-config-path` 按进程工作目录打开，不会自动拼到配置文件所在目录，路径里也不能带 `..`。`metrics-collector-config-file-name` 是 RouteServer 自己导出指标用的另一份文件，字段不一样，不能拿来当这个白名单。encode 仍是 least-total-load，decode 仍是 abc6。这个调度器挂在已有的角色调度阶段上，pipeline 文件不用改。样例里的时长和数字都能被解析成字符串参数：`30s`、`30m` 保持原样，`overload-util: 0.90` 读成 `0.9`。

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
  monitor-client-type: prometheus
  prometheus:
    prometheus-config-path: <path_to>/prometheus-template.yaml # opened from the process working directory; must not contain ..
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
