# Coord 弹性路由

coord 用在 PD 分离上。一侧 worker 全空闲、另一侧全忙时，请求仍会被拆成 prefill 和 decode 两跳。coord 在进入各角色调度之前做一次判断：恰好一侧空闲，且计算长度落在该角色窗口内时，由那个空闲 worker 整段服务。其余情况保持原来的 PD 路径。

它不实现 `ScheduleAlgorithm`，也没有 `DispatchRequest`。回落 PD 之后，仍由 pipeline 里原来的 prefill、decode 调度器各自选人。当前只注册了一种策略，名字是 `imbalance`。实现在 `pkg/route-server/scheduler/coord_disaggregation`，入口是 pipeline 的 `CoordRoute` 阶段。

字段约束和 pipeline 接线见 [配置说明](config-spec.zh-CN.md) 的 `coord-routing`。

## 1. 原理

PD 分离把每条请求拆成两跳。空闲的那一侧本来可以独立做完整段生成，却仍然只做自己的半段。`imbalance` 只处理这种失衡：一侧有空闲 worker，另一侧全忙。两侧都空闲、两侧都忙，或者空闲一侧的长度对不上窗口，请求继续走 PD。

一次决策读一份 worker 快照，只用状态为可用、角色是 prefill 或 decode 的实例。encode 等其他角色不参与。

| 快照字段 | 指标 | 用途 |
|---|---|---|
| `InFlight` | `vllm:num_requests_running` | 判断空闲，并进入利用率 |
| `Pending` | `vllm:num_requests_waiting` | 判断空闲，并进入利用率 |
| `KVCache.UsagePerc` | `vllm:kv_cache_usage_perc` | 判断空闲，并进入利用率 |
| `MaxNumSeqs` | 实例静态信息里的 `max_num_seqs` | 只进入利用率。缺失或小于等于 0 时按 1 算 |
| `UpdatedAt` | 这份快照的更新时间 | 超过 `metrics-stale-seconds` 视为过期 |

一个 worker 同时满足下面几条才算空闲。比较都是「大于阈值才算忙」，等于阈值仍然算空闲。

- 快照未过期。
- 排队数不超过 `idle-max-waiting`。
- 在飞数不超过该角色的上限：prefill 用 `idle-max-running-p`，decode 用 `idle-max-running-d`。
- KV 占用不超过 `idle-max-kv-usage`。
- 该角色窗口打开时，这个 worker 上已经占住的本地名额小于 `*-hybrid-max-inflight`。

推荐配置下，空闲就是排队为 0、在飞为 0、KV 占用不超过 0.50，并且本地名额还没用满。

窗口关掉的角色（`*-hybrid-max-input-tokens` 为 0）不看本地名额，只按排队、在飞和 KV 区分忙闲。它的 `*-hybrid-max-inflight` 配成 0 也不会把这一侧算成全忙。关掉的角色仍参加失衡判断，只是自己接不到本地请求。

一侧要算作全忙，必须同时满足：这一侧至少有一个 worker，没有过期快照，并且其中没有空闲 worker。过期的 worker 不算空闲，它所在的那一侧变成未知，不能被当成全忙。某一侧在快照里没有 worker，同样不算全忙。

前缀命中只改变每个 worker 拿去对窗口的计算长度。它不参与空闲判断，也不参与利用率比较。Conductor `/query` 成功时，计算长度是 token 数减去该 worker 的总前缀命中。总命中是 Disk，已经包含更快的层，各层不相加。某个 worker 不在命中表里，或者根本没有 query 结果，就按整段 token 数算。请求没有这组 token id 时，长度按 0。

## 2. 调度逻辑

`Router.Route` 的顺序是固定的。前一步给不出本地路由，就返回 PD，并记下原因。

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

1. 请求体里已经有 `kv_transfer_params` 时，这是 PD 链路内部的一跳，直接走 PD，原因是 `internal_pd_request`。
2. 按上一节把 prefill、decode 分成空闲和忙。只有两种情况继续：prefill 有空闲 worker 且 decode 全忙，或者 decode 有空闲 worker 且 prefill 全忙。其余情况走 PD，原因是 `no_idle_worker`。这一步还不看 token 长度。
3. 空闲一侧的每个候选用自己的计算长度对窗口。窗口接受这条长度，需要该角色上限大于 0、长度大于 0，并且长度落在闭区间 `[下限, 上限]`。因此 decode 下限配 0、上限配 1024 时，实际接受的是 `(0, 1024]`。prefill 的推荐区间是 `[32768, 204800]`，两端都包含。没有人落进窗口时走 PD，原因是 `outside_role_window`。
4. 落在窗口里的 worker 按利用率取最小的一个。利用率是队列负载和 KV 占用的较大值：

$$\mathrm{util} = \max\left(\frac{\mathrm{InFlight} + \mathrm{Pending}}{1 + \mathrm{MaxNumSeqs}},\ \mathrm{KVUsage}\right)$$

`MaxNumSeqs` 小于等于 0 时，分母里的它按 1 计算。比较的初始值是 1，只有利用率严格小于 1 的 worker 会被选中。推荐的空闲阈值下，空闲 worker 的利用率低于 1。利用率相同则留下遍历时先遇到的那个，顺序来自当次快照，算法不做随机。两个 worker 都在窗口里时，前缀命中更多的那个不会因此被选中。
5. 同一次快照会让随后到达的请求都看中同一个空闲 worker。选出 worker 之后，还要在进程内的占槽表上取一个名额，上限是该角色的 `*-hybrid-max-inflight`。名额不够就走 PD，原因是 `reservation_race`。快照里的在飞数是引擎上报的，占槽数是 RouteServer 已经发出、尚未释放的本地请求。名额在响应写回客户端时释放；请求成功、失败、取消或超时结束时会再释放一次。释放按名额令牌删除，重复释放不会把别的请求的名额放掉。
6. 占到名额后，worker id 写入本次请求的 prefill 槽位。后面的 `prefill_schedule` 读到槽位里已经有实例，就直接用它，不再调用调度器的 `DispatchRequest`。这里的 prefill 是 pipeline 的槽位名：选中的 worker 即使角色是 decode，也写在这个槽位里，因为整段请求从 `prefill_execute` 发出。请求体按完整生成来准备，这个 worker 把 token 直接返回给客户端。`decode_schedule` 看到本地路由后跳过。回落 PD 时不写实例槽位，`prefill_schedule` 和 `decode_schedule` 照常进入各自调度器的 `DispatchRequest`。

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

## 4. YAML 文件例子

```yaml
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
```

pipeline 里要有 `CoordRoute` 阶段。`prefill_schedule`、`prefill_execute`、`decode_schedule`、`decode_execute` 都要能顺着 `dependsOn` 到达它。`prefill_execute` 使用 `coord_prepare_request`、`coord_post_response`、`coord_post_phase`。`decode_schedule` 的 `skip_policy` 是 `skip_if_coord_local`。少任何一处，启动失败。完整接线见 [配置说明](config-spec.zh-CN.md)。
