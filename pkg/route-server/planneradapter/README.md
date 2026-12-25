# planneradapter

RouteServer 面向外部 P/D planner 的适配层。`rs_planner` 通过这些接口读负载、改角色，RouteServer 自己不做 split 决策。

## HTTP 接口

默认路径如下，可在 `planner-adapter` 配置段改写：

| 方法 | 路径 | 作用 |
|---|---|---|
| `GET` | `/symmetric_pd/roles` | 返回当前角色表、epoch、revision |
| `PUT` | `/symmetric_pd/roles` | 按 epoch/revision 做 compare-and-set 改角色 |
| `GET` | `/symmetric_pd/backend/loads` | 返回各 worker 的负载与计数器 |
| `GET` | `/symmetric_pd/window` | 返回 planner 一次决策所需的聚合窗口 |

`GET/PUT /symmetric_pd/roles` 和 `GET /symmetric_pd/window` 需要 `Authorization: Bearer <token>`。token 来自 `planner-adapter.role-control-token-file`。

## 配置

```yaml
planner-adapter:
  enable: true
  apply-role-changes: true
  role-control-token-file: /path/to/role.token
  window-path: /symmetric_pd/window
  window-retention-secs: 3600
  window-sample-secs: 1
```

省略 `enable` 时适配层默认开启。关闭时设 `enable: false`。`apply-role-changes: false` 时接口只读，PUT 会被拒绝。

角色切换要求引擎以可切换角色的方式运行，例如 `kv_both`。Mooncake PD 路径使用 pipeline hook `vllm_mooncake_prefill_prepare_request` 与 `vllm_mooncake_decode_prepare_request`，并从 route table 的 `static-infos` 读取 `bootstrap_port` 与 `engine_id`。

## 代码位置

- 适配层：`pkg/route-server/planneradapter/`
- 实例角色切换：`pkg/route-server/instances/planneradapter.go`
- Python planner：`rs_planner/`
