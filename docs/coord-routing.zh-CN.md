# Coord 弹性路由

配置字段、启动校验和 pipeline 接线见 [配置说明](config-spec.zh-CN.md) 的 `coord-routing`。本文只讲算法：一次请求怎样被判成整段本地服务，或者继续走原来的 prefill 到 decode。

实现在 `pkg/route-server/scheduler/coord_disaggregation`。入口是 pipeline 的 `CoordRoute` 阶段，它调用 `Router.Route`。当前只注册了一种策略，名字是 `imbalance`。

coord 不实现 `ScheduleAlgorithm`，也没有 `DispatchRequest`。回落到 PD 之后，仍由 pipeline 里原来的 prefill、decode 调度器各自选人。

## 它解决的问题

PD 分离把每条请求拆成 prefill 和 decode 两跳。一侧的 worker 全空闲、另一侧全忙时，空闲的那一侧仍然只做自己的半段，请求还是要过两跳。

`imbalance` 只在这种失衡出现时，把请求整段交给空闲一侧里的一个 worker。两侧都空闲、两侧都忙、或者空闲一侧的长度对不上窗口，请求保持原来的 PD 路径。

## 一次决策的顺序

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

| 回落原因 | 含义 |
| --- | --- |
| `internal_pd_request` | 请求体里已经有 `kv_transfer_params`。这是 PD 链路内部的一跳，不再做本地路由 |
| `no_idle_worker` | 没有形成「恰好一侧空闲、另一侧全忙」。两侧都空闲、两侧都忙、某一侧没有 worker、或某一侧快照过期，都是这个原因 |
| `outside_role_window` | 失衡已经成立，但空闲一侧没有 worker 的计算长度落进该角色窗口 |
| `reservation_race` | 策略选中了 worker，占槽时名额已经被并发请求取走 |

## 快照里用哪些数

每次决策读一份 worker 快照。快照来自实例管理器里状态为可用的实例，角色不是 prefill 或 decode 的 worker 不参与判断。

| 快照字段 | 指标 | 在算法里的用途 |
| --- | --- | --- |
| `InFlight` | `vllm:num_requests_running` | 判断空闲，并进入利用率 |
| `Pending` | `vllm:num_requests_waiting` | 判断空闲，并进入利用率 |
| `KVCache.UsagePerc` | `vllm:kv_cache_usage_perc` | 判断空闲，并进入利用率 |
| `MaxNumSeqs` | 实例静态信息里的 `max_num_seqs` | 只进入利用率。缺失或小于等于 0 时按 1 算 |
| `UpdatedAt` | 这份快照的更新时间 | 超过 `metrics-stale-seconds` 视为过期 |

过期的 worker 不算空闲。它所在的那一侧同时被标成未知：未知的一侧不能被当成全忙，所以另一侧即使有空闲 worker，也不会走出本地路由。某一侧在快照里根本没有 worker，同样不算全忙。

## 怎样算空闲，怎样算全忙

一个 worker 要同时满足下面几条才算空闲：

- 快照未过期。
- 排队数不超过 `idle-max-waiting`。
- 在飞数不超过该角色的上限：prefill 用 `idle-max-running-p`，decode 用 `idle-max-running-d`。
- KV 占用不超过 `idle-max-kv-usage`。
- 该角色的窗口是打开的，并且这个 worker 上已经占住的本地名额小于 `*-hybrid-max-inflight`。

推荐配置下，空闲就是排队为 0、在飞为 0、KV 占用不超过 0.50，并且本地名额还没用满。比较都是「大于阈值才算忙」，所以等于阈值仍然算空闲。

窗口关掉的角色（`*-hybrid-max-input-tokens` 为 0）不看本地名额。它的 worker 只按排队、在飞和 KV 区分忙闲。该角色的 `*-hybrid-max-inflight` 配成 0 也不会把这一侧算成全忙。关掉的角色仍然参加失衡判断，只是它自己接不到本地请求。

一侧要算作全忙，必须同时满足：

- 这一侧至少有一个 worker。
- 这一侧没有过期快照。
- 其中没有一个空闲 worker。

## 失衡之后才看窗口

只有下面两种情况会继续看窗口：

- prefill 至少有一个空闲 worker，并且 decode 全忙。候选是这些空闲的 prefill。
- decode 至少有一个空闲 worker，并且 prefill 全忙。候选是这些空闲的 decode。

其余情况直接走 PD，原因是 `no_idle_worker`。这里还不会去看 token 长度。

每个候选用自己的计算长度对窗口。`Accepts` 要求同时满足：

- 该角色上限大于 0。上限为 0 表示这个角色不接本地路由。
- 计算长度大于 0。长度为 0 的请求留在 PD。
- 计算长度落在闭区间 `[下限, 上限]`。

因此 decode 下限配 0、上限配 1024 时，实际接受的是 `(0, 1024]`。prefill 的推荐区间是 `[32768, 204800]`，两端都包含。

计算长度有两种来源：

- Conductor `/query` 成功时，每个 worker 用自己的未命中 token：token 数减去该 worker 的总前缀命中。总命中是 Disk，已经包含 device、CPU 这些更快的层，各层不相加。某个 worker 不在命中表里，就按整段 token 数算。
- 没有 query 结果时，所有 worker 都用整段 token 数。请求没有这组 token id 时，长度按 0。

前缀命中只改变「这个 worker 拿去对窗口的长度」。它不参与空闲判断，也不参与下面的利用率比较。两个空闲 worker 都落在窗口里时，命中更多的那个不会因此被选中。

候选里没有人落进窗口，回落原因是 `outside_role_window`。只要有一个人落进去，就进入选人。

## 窗口内选利用率最低的 worker

落在窗口里的 worker 按利用率取最小的一个。利用率是队列负载和 KV 占用的较大值：

$$
\mathrm{util} = \max\left(\frac{\mathrm{InFlight} + \mathrm{Pending}}{1 + \mathrm{MaxNumSeqs}},\ \mathrm{KVUsage}\right)
$$

`MaxNumSeqs` 小于等于 0 时，分母里的它按 1 计算。比较用的初始值是 1，只有利用率严格小于 1 的 worker 会被选中。推荐的空闲阈值下，空闲 worker 的利用率低于 1。若把空闲阈值放宽到某个空闲 worker 的利用率已经不小于 1，这个 worker 会通过忙闲判断，但在这一步被丢掉；如果窗口里因此一个人都不剩，请求走 PD，原因是 `no_idle_worker`。

利用率相同则留下遍历时先遇到的那个。顺序来自当次快照，算法不做随机。

## 占槽

同一次快照会让随后到达的请求都看中同一个空闲 worker。策略选出 worker 之后，还要在进程内的占槽表上取一个名额，上限是该角色的 `*-hybrid-max-inflight`。名额不够就走 PD，原因是 `reservation_race`。

空闲判断和占槽用的是同一个上限，所以「看起来还能接」和「真正占到名额」用的是同一条线。快照里的在飞数是引擎上报的，占槽数是 RouteServer 已经发出、尚未释放的本地请求。两者一起把短时间内的连续请求拦住。

名额在响应写回客户端时释放。请求无论成功、失败、取消还是超时，结束时都会再释放一次。释放按名额令牌删除，重复释放不会把别的请求的名额放掉。

## 本地路由之后请求怎么发出去

选中并占到名额后，结果是 `local`，并带上 worker id 和它的角色。`CoordRoute` 把这个 id 写进本次请求的 prefill 槽位。后面的 `prefill_schedule` 读到槽位里已经有实例，就直接用它，不再调用调度器的 `DispatchRequest`。

这里的 prefill 是 pipeline 的槽位名。选中的 worker 即使角色是 decode，也写在这个槽位里，因为整段请求从 `prefill_execute` 发出。请求体按完整生成来准备，这个 worker 把 token 直接返回给客户端。`decode_schedule` 看到本地路由后跳过，不会再选第二个 worker。

回落 PD 时不写实例槽位。`prefill_schedule` 和 `decode_schedule` 照常进入各自调度器的 `DispatchRequest`。
