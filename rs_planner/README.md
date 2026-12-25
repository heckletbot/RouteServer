# rs_planner

`rs_planner` 是放在 RouteServer 仓库里的在线 P/D 角色规划器。它由 evo planner 修改而来，作为独立 Python 进程运行，通过 RouteServer 的 `planner-adapter` HTTP 接口读取负载并提交角色切换。

RouteServer 负责转发、健康检查和角色表；本目录只包含 planner 本身。

## 目录

```text
rs_planner/
├── evo_planner/     Python 包，命令入口 python -m evo_planner
├── tests/           planner 单测
├── scripts/         生成配置、校准和启动脚本
├── config/          planner_args 模板
├── docs/reference/  相对上游 evo planner 的改动记录
├── pyproject.toml
└── LICENSE          MIT
```

## 依赖

- Python 3.11+
- numpy、scipy
- 已启用 `planner-adapter` 的 RouteServer
- 引擎侧提供 `/metrics`，角色切换场景下引擎需支持运行时改角色

## 安装与测试

```bash
cd rs_planner
python -m pip install -e ".[test]"
python -m pytest tests -q
```

交付快照里没有 `scripts/pd_acceptance.py` 与 `scripts/pd_acceptance_arm.py`，对应验收测试未放入本目录。配置和接口说明在 `docs/05-configuration.md` 与 `docs/04-interfaces.md`。

## 启动

先准备 `planner_args.json` 和与 RouteServer 相同的 role token，再执行：

```bash
python -m evo_planner control --config /path/to/planner_args.json
```

`router_url` 指向 RouteServer 服务端口。RouteServer 侧至少需要：

```yaml
planner-adapter:
  enable: true
  apply-role-changes: true
  role-control-token-file: /path/to/role.token
```

默认契约路径是 `/symmetric_pd/roles`、`/symmetric_pd/backend/loads`、`/symmetric_pd/window`。

## 和 RouteServer 的分工

| 组件 | 职责 |
|---|---|
| RouteServer `planneradapter` | 暴露角色表、负载和决策窗口，执行角色切换 |
| `rs_planner` | 观察负载、拟合性能模型、决定何时切换 P/D 角色 |
