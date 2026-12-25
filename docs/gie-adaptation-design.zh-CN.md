# RouteServer 作为 GIE Endpoint Picker 的适配设计

评审基线为 2026-12-02。建议先交付单 Pool 的 Hybrid-EPP，再交付 PD-EPP。当前分支已经把调度从 HTTP 转发中拆出来，也接上了实例发现和响应观测。混部上线前的主要缺口是协议错误码、发现一致性和失败归因。PD 上线还需要验证 sidecar 到引擎的真实请求路径，以及 P、D 和 KV 链路的独立故障信号。

## 基线与交付边界

已 fetch 官方 RouteServer 的 `origin/dev`，提交为 `d7187f3`。当前 `feat/gie_dev` 为 `8d74dd5`，共同祖先为 `9fc14f7`。dev 独有 8 个提交，功能分支独有 10 个提交。以下“已实现”指当前分支中能追到的调用路径；真实网关和引擎的验收另列。

| 依赖 | 本次查询到的最新正式版 | 查询到的 main 快照 | 用途 |
|---|---|---|---|
| [llm-d](https://github.com/llm-d/llm-d/releases/tag/v1.0.0) | v1.0.0 | b64ac76 | 部署组合与 PD 拓扑 |
| [llm-d-router](https://github.com/llm-d/llm-d-router/releases/tag/v1.0.0) | v1.0.0 | d5e1bfc | routing sidecar、内部路由头、connector 实现 |
| [GIE](https://github.com/kubernetes-sigs/gateway-api-inference-extension/releases/tag/v1.6.2) | v1.6.2 | f627468 | InferencePool v1 和 EPP 协议 |
| [Envoy](https://github.com/envoyproxy/envoy/releases/tag/v1.40.2) | v1.40.2 | f32cad5 | ext_proc v3 流与数据面配置 |

版本及 main 提交通过 GitHub API 刷新。GitHub Git 传输超时，本地 GIE 和 Router 源码按上述正式版 tag 核对。矩阵是此次设计的输入；网关控制器实际内置的 Envoy 版本和生成的 filter 配置要随部署记录。RS 当前 Go binding 为 `go-control-plane/envoy v1.37.0`，`client-go v0.36.4`。Go 模块版本与网关二进制各自锁定。

从 dev 出发，保留 HTTP 推理入口、按角色选实例的 Scheduler、InstanceManager、集群状态分发和 leader 健康判定。增加一个 gRPC EPP 入口和一个 Kubernetes 实例来源。HTTPRoute 以 InferencePool 为后端，Pool 的 `endpointPickerRef` 指向 RS Service；网关调用 RS 选址后，混部时直接转发给引擎，PD 时转发给选定 D Pod 的 sidecar。RS 的 EPP pipeline 只做调度、回写和观测，业务请求只执行一次。虽然 v1 允许省略 picker 引用，本设计部署时需要设置该引用。[InferencePool 定义](https://github.com/kubernetes-sigs/gateway-api-inference-extension/blob/v1.6.2/api/v1/inferencepool_types.go)

## 1. ext-proc 协议适配

**目标契约。** 每个请求对应一条 `ExternalProcessor.Process` 双向流。候选来自本次调用的 Pool。网关若提供 `envoy.lb.subset_hint/x-gateway-destination-endpoint-subset`，最终目的端必须在子集中。子集为空、交集为空或无就绪实例时返回 HTTP 503 ImmediateResponse，主动卸载返回 429。成功时将同一非空 `ip:port` 同时写入请求头和 `envoy.lb` dynamic metadata 的 `x-gateway-destination-endpoint`。首版只返回一个端点。跨 Pool 重试应重新调用对应 EPP。响应侧从 `envoy.lb/x-gateway-destination-endpoint-served` 取实际端点。[GIE EPP 协议](https://github.com/kubernetes-sigs/gateway-api-inference-extension/blob/v1.6.2/docs/proposals/004-endpoint-picker-protocol/README.md)

**已实现。** `server.grpc-server` 启动独立 gRPC 监听。RequestHeaders 处理路径和限流，headers EOS 可直接调度；有 body 时累积至 EOS 或 trailers，再进入共用 pipeline。Hybrid 选 D，PD 先 P 后 D；EPPReport 写 header 和 metadata，并可按配置分片回送请求体。StreamLoop 持有请求槽，接收响应头、body、trailers，回送响应字节并采集状态。对应入口见 [Process](../cmd/route_server/server/grpc_server.go)、[EPPReport](../pkg/route-server/handler/pipeline/epp_report_phase.go)、[StreamLoop](../pkg/route-server/handler/pipeline/stream_loop_phase.go)。

**需修订的协议细节。**

- GIE v1.6.2 要求 EPP 支持推理请求和响应的流式处理，协议正文未指定 Envoy 的 body mode 枚举。llm-d-router v1.0.0 明确仅支持请求和响应两个方向使用 `FULL_DUPLEX_STREAMED`。RS 对齐该实现时，两向 body mode 均为部署必需项。[llm-d-router 支持范围](https://github.com/llm-d/llm-d-router/blob/v1.0.0/README.md#L52-L55)
- Envoy 在该模式下要求对应方向的 trailer mode 为 `SEND`，并用 `StreamedBodyResponse` 回送 body。RS 两向 header mode 也配置为 `SEND`，以写入调度结果和读取响应状态。RS 可以等完整请求做负载估算，成功回写顺序为 headers、body、可选 trailers，EOS 仅结束一次。当前 request trailers 分支先 ACK trailers 再调用调度，需调整顺序。有些网关模式会等待 header ACK 才发送 body，在这些模式下现有实现可能互等；部署时核对实际生效的 xDS，不能仅凭 gRPC 建连判断兼容。[Envoy processing mode](https://github.com/envoyproxy/envoy/blob/v1.40.2/api/envoy/extensions/filters/http/ext_proc/v3/processing_mode.proto)
- 候选为空时 `SchedulePhase` 可能把调度失败包装成 InternalErr；选中实例在回写前被删除时 EPPReport 当前会跳过映射并继续。应在写成功头前验证必选角色、地址及 Pool 归属，映射为 503。超大请求目前返回 gRPC ResourceExhausted；建议显式返回 HTTP 413，并配齐单条 gRPC 消息与累计请求上限。[调度入口](../pkg/route-server/handler/pipeline/schedule_phases.go)
- 首版参考清单应包含 HTTPRoute、Pool、EPP Service、gRPC probes 和网关策略，明确端口、明文或 TLS 终止位置、metadata 双向传递及失败策略。现有 `grpc.NewServer()` 使用明文；部署要求 TLS 时需配置终止或补服务端凭证。PD 建议配置 FailClose，避免 EPP 不可用时绕过 P/D 配对。
- 验收用真实 Envoy 比对引擎收到的路由头和 body 字节，覆盖空 body、分片、大包、trailers、SSE、并发取消、无候选、限流、网关切换实际目的端。检查响应无重复或丢块，每个请求槽只释放一次。

## 2. Kubernetes 原生实例发现

**目标契约。** 首版每个 EPP 配置一个 namespace 和一个 Pool。对 Pool 和同 namespace Pod 做 list/watch，两个缓存同步后计算期望集合。Pod 必须匹配 selector、Running、Ready、具有地址且未终止。按 Pool 端口与 Pod 生效端口取交集，一组 PodIP 和端口对应一个可寻址端点，再映射为 RS 角色。Pool 删除或 selector 缩小时撤销该来源拥有的路由。一个 Pool 的选择不能混入静态或其他来源的无关实例。[GIE v1 API](https://github.com/kubernetes-sigs/gateway-api-inference-extension/blob/v1.6.2/api/v1/inferencepool_types.go) · [GIE 参考发现实现](https://github.com/kubernetes-sigs/gateway-api-inference-extension/blob/v1.6.2/pkg/lwepp/datastore/datastore.go)

**已实现。** 集群状态恢复后启动 informer，优先检测 GA GVR，并探测旧组 v1alpha2。根据标签、就绪状态和端口生成 `role_IP_port`，通过 `ApplyInstanceChanges` 向集群服务提交增删；成功后才推进本地快照。角色标签默认 `routeserver.io/role`，可配置 key、映射和缺省角色；PD 建议显式映射 P/D，设置 `role-default: "-"` 跳过未知角色。已有 namespace 级 get/list/watch RBAC。singleton 实现本地更新；etcd 走 join/leave；ConfigMap 实现拒绝非空增量。[发现循环](../pkg/route-server/discovery/discovery.go) · [端点转换](../pkg/route-server/discovery/convert.go) · [RBAC](../deploy/gie/rbac.yaml)

| 差异 | 影响与修订 |
|---|---|
| GA 使用 Pool 级 `spec.appProtocol`，h2c 值为 `kubernetes.io/h2c`；当前从每个 targetPort 读 `appProtocol`，识别短值 h2c | GA 的 h2c 会被当作默认 HTTP；按 v1 schema 解析并验证探针传输方式 |
| GIE 参考实现识别 `inference.networking.k8s.io/active-ports`；当前识别 llm-d.ai 和旧 x-k8s.io 两个键 | 多端口 Pod 可能注册尚未服务的端口；优先 GA 键并约定旧键兼容顺序，覆盖缺失、空值及非法值 |
| Pod 更新过滤只比较角色标签等少数字段；初始同步和 sink 失败也依赖后续唤醒 | 普通 selector 标签变化可能留下旧成员；监听相关标签，缓存同步后主动全量 reconcile，失败后限速重试 |
| 发现快照在进程内，恢复的集群状态可含旧地址 | 加入来源标识，接管时与实际已发布集合重新对账；验证 leader 切换、重启期间删除 Pod、etcd 部分成功重试。首版建议使用独占来源的 singleton；ConfigMap 组合启动时应显式报错 |
| 当前跳过 IPv6；识别旧 GVR 后仍使用统一字段解析 | 首版明确 IPv4 范围；声明旧 CRD 兼容前以真实对象验证。多 Pool 扩展需携带 Pool 身份贯穿候选与回写 |

验收从空 Pool 启动，逐步修改 selector、角色、active-ports、readiness，滚动替换 Pod 并删除 Pool。每次同时核对 API 对象、RS 实例集合和网关可达端点；重启和主从切换后重复断言。

## 3. 混部健康检查对接

**目标设计。** 三类判定分别有明确消费者。Kubelet 通过 Pod readiness 决定发现成员；Gateway 通过 gRPC `liveness`、`readiness`、`envoy.service.ext_proc.v3.ExternalProcessor` 选择 RS 副本；RS 的 HealthyChecker、FailureChecker、HangChecker 和本地 fallback 决定成员是否还能调度。EPP 活性仅反映进程可应答。readiness 和 ExternalProcessor 应结合 datastore 首次同步、已应用快照和 leader 状态。建议将“当前无健康引擎”作为可返回 503 的业务状态，独立于 EPP 自身 readiness；如保留 RS 的角色数量门槛，应记录空池时 Service 无可用 EPP 的外部表现。[GIE 健康契约](https://github.com/kubernetes-sigs/gateway-api-inference-extension/blob/v1.6.2/docs/proposals/004-endpoint-picker-protocol/README.md) · [RS 健康模块](infer-instance-health.zh-CN.md)

**已实现。** gRPC Check 已提供上述三个服务名；当前 readiness 共用 `ProbeHandler.Ready()`，检查 leader 和角色实例数量，尚未显式接入发现首次发布状态。混部响应以 Decode 为服务角色，StreamLoop 记录首块与后续进展、usage、失败事件并接入 WorkerEventCollector。对于 5xx，served 可解析且命中实例时按实际服务实例归因。[ProbeHandler](../cmd/route_server/server/probe.go) · [响应归因](../pkg/route-server/handler/pipeline/stream_loop_phase.go)

| 观测 | 下一阶段行为与验收 |
|---|---|
| 引擎返回 5xx，实际端点与所选不同 | 仅向实际服务实例累计一次；阈值、主动复核、隔离及恢复沿用 dev 健康链，验证后续请求避开故障实例 |
| 网关本地 503、无 served、served 无法解析、客户端取消或流提前断开 | 当前 5xx 可能退回所选实例，部分 EOF/取消路径还可能按成功结算。应记录网关或未知结果并结束占用；只有可归因的引擎错误进入实例失败计数 |
| SSE 已发 HTTP 200，随后 body 内出现错误 | 当前先按状态码小于 500 上报成功，越过错误体解析。应在成功结算前检查终止帧；区分正常结束、业务 4xx 和推理故障 |
| 引擎挂起或长流 | 用数据进展驱动 hang checker，usage 用于真实 token 计数。现实现每五个 chunk 报一次进展，chunk 大小由网关决定；长流应限制错误解析缓冲，当前 raw 追加整个响应 |

混部交付要求通过“Pod 仍 Ready、引擎推理失败、RS 隔离、探针推理成功、重新入选”的完整过程，同时证明网关本地错误不会摘除健康实例。

## 4. PD sidecar 设计与 PD 健康检查

**请求路径。** 复用 llm-d-router 正式版的 routing sidecar，与 D 引擎部署在同一 Pod。D 的对外业务端口指向 sidecar；D 引擎保留独立本地端口。P 的调度地址必须到达所选 connector 要求的 prefill 服务。若共用一个 Pool 过滤 P/D，用一致的对外端口或 active-ports 限定各 Pod 实际入口。RS 先为请求选 P、再选兼容的 D，排除不可用实例及被隔离的 P–D 对；向 Gateway 返回 D 地址，将 P 地址写入内部头。网关将原请求发给 D sidecar；sidecar 按 connector 协议编排 P 请求、KV 交接和本地 D 请求，把最终响应流交还网关。每个请求的超时和取消沿这条链路传播。[llm-d 架构](https://github.com/llm-d/llm-d/blob/main/docs/architecture/disaggregation/pd-disaggregation.md) · [Router sidecar 源码](https://github.com/llm-d/llm-d-router/tree/v1.0.0/pkg/sidecar/proxy)

**RS Sidecar 执行路径（已实现）。** PD-EPP 回写 D sidecar 的网关目的端和选中的 P 地址。D Pod 内运行 RS 的 `PD-Sidecar` pipeline。它读取 P 地址并在可用 Prefill 实例中做精确匹配，随后调用 P、提取 `kv_transfer_params`、调用同 Pod 的 Decode 引擎并返回响应。Prefill 缺少 KV 参数时终止请求。默认 P 头为 `x-prefiller-host-port`，可用 `server.sidecar.prefill-header` 改名，EPP 的 Prefill `header_mappings` 需配置同名。GIE 的 D 目的端仍使用 `x-gateway-destination-endpoint`。Sidecar 的 `server.sidecar.decode-header` 配置要清理的内部头，真正的 D 引擎地址由 `server.sidecar.decode-endpoint` 固定在本机 IPv4 回环地址。两种内部头在调用引擎前移除。[PD-EPP 配置](../deploy/pipelines/gie/pd_epp.yaml) · [PD-Sidecar 配置](../deploy/pipelines/gie/pd_sidecar.yaml)

Sidecar 使用 `server.infer-mode: PD-Sidecar` 和 `server.inference-module-type: pipeline`。将 Sidecar 的 HTTP 监听端口设为网关转发到 D Pod 的端口。实例表中注册与 `server.sidecar.decode-endpoint` 一致的 Decode 地址（默认 `127.0.0.1:8000`），并注册允许调用的 Prefill 地址。可以先用 singleton 和静态路由联调，Sidecar 监听端口应与本地 Decode 引擎端口分开。 部署脚本使用 `--infer-mode PD-Sidecar`，静态 Prefill 由 `PREFILL_SERVERS` 提供。可通过 `--sidecar-decode-endpoint` 覆盖模板中的本地 Decode 地址。省略 `DECODE_SERVERS` 时，配置生成器按该地址自动注册本地 Decode 实例。部署时由可信网关清理客户端传入的内部路由头，并填入本次 EPP 的选择。

Sidecar 会在响应头尚未发送时用 `x-rs-failed-stage` 标记错误阶段，可通过 `server.sidecar.failure-stage-header` 修改头名。阶段取值为 `Prepare`、`Prefill` 或 `Decode`。使用本地 HTTP 测试引擎已验证普通响应、SSE 转发、KV 参数传递和缺失、路由头改名及未注册 P 的拒绝。EPP 对阶段头的消费、已开始 SSE 后的故障事件以及真实引擎 connector 联调仍在待办中。

**需要新增的健康接口。** sidecar v1.0.0 的 `GET /health` 直接返回 200。应分别配置 sidecar 进程探针、P/D 引擎探针和低频 P→D 合成推理。D Pod readiness 至少要同时覆盖 sidecar 和本地引擎。实例记录需区分业务入口与引擎探针地址，避免 RS 主动检测一直打到 sidecar 的固定 200。合成探针验证真实 KV handoff、首个输出与请求结束，并用指定 P/D 复验隔离链路。[sidecar HTTP 路由](https://github.com/llm-d/llm-d-router/blob/v1.0.0/pkg/sidecar/proxy/proxy.go)

| 可定位的故障 | 信号产生处 | RS 处理 |
|---|---|---|
| P 执行失败 | sidecar 发 P 请求得到的状态、实际 P 地址、阶段 | 映射 prefill 实例，送 FailureChecker；复核 P 并按阈值隔离 |
| D 执行失败或挂起 | sidecar 调用本地 D 的状态、首块和后续进展 | 映射 decode 实例，送 FailureChecker 或 HangChecker |
| KV 传输失败 | connector 可确认的 transfer 错误、实际 P/D 地址对 | 写入该对的链路黑名单，调度绕开并安排配对复验；全实例隔离需独立证据。dev 的 LinkdownChecker 可按前序实例累计升级，接入前核对策略 |
| sidecar、网关、取消或无法定位 | 端点就绪、连接结果、取消来源 | 更新相应组件状态或未知计数。单个下游 5xx 不能直接认定 P、D 或链路故障 |

建议新增**阶段结果事件**作为 RS 与 sidecar 的集成契约。最小字段为 request ID、attempt、阶段、实际 P/D、结果、原因及时间；普通失败和首包后流内失败均可用独立事件通道传送，避免依赖已送出的 HTTP 头。接收端验证来源，按请求、attempt、阶段去重，并与 StreamLoop 终态合并；迟到事件只补归因。此接口属于拟实施扩展。首版先固定一种引擎与 KV connector、跑通合成探针并核对 connector 的错误语义，再确定是用现有 telemetry 适配还是给 sidecar 增加事件出口。当前分支只有最终响应与 Decode 优先归因，缺少上述分阶段联调证据。[现有链路判定](../pkg/common/health/linkdown_checker.go)

## 下一阶段工作与验收顺序

| 优先级 | 可独立交付的工作 | 完成条件 |
|---|---|---|
| P0 基线 | 将 dev 独有的上游状态码透传、Anthropic 响应解析和指标更新合入集成分支；修复 request 单测的旧签名 | HTTP 与 EPP 两条路径复跑，原有响应状态、Messages 和指标用例通过 |
| P0 混部数据面 | 固定网关版本和清单；补 trailers 顺序、503/429/413 映射、必选端点校验、空子集与空 body 的协议用例 | 单 Pool、真实 Gateway → RS → 引擎跑通；比对字节、最终目的端、失败码和槽位释放 |
| P0 发现与混部健康 | 对齐 v1 字段与注解；完成首次同步、恢复对账、故障归因和引擎恢复测试 | 扩缩容、标签变化、空池、5xx、200 内错误、网关本地响应、取消均能观察到预期状态转换 |
| P1 PD 联调 | 锁定引擎、connector 和 sidecar 版本；落地 P/D 部署、业务/探针端口、subset 作用域、阶段事件 | 注入 P 错误、D 错误、仅单对 KV 失败和 sidecar 重启；验证隔离粒度、备用配对、恢复和 SSE 取消 |
| P2 集群与容量 | etcd leader 切换、滚动升级时头兼容、并发长流、双栈及其他 connector 按部署范围开展 | 记录收敛时间、切换期间错误、内存峰值及请求槽归零；明确每个受测组合 |

**本次验证结果。** 对当前 HEAD 运行 `go test ./pkg/route-server/discovery ./pkg/route-server/handler/... ./cmd/route_server/server ./pkg/route-server/scheduler ./pkg/common/utils`。8 个包中 7 个通过，包括 discovery、handler、infer、pipeline、server、scheduler 和 utils。`handler/request` 在编译测试时失败，`request_test.go:520` 仍用一个参数调用现需两个参数的 `NewBasicRequestImplForPipeline`。本轮完成源码审查和上述包级验证，真实 Kubernetes/Gateway、引擎及 KV 传输的验收列入 P0/P1。
