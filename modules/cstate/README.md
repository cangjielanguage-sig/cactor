# cactor_xstate

> **状态：实验性，已冻结（D2 / G1-9）。** 本模块保留发布以兼容既有引用，但**不再演进而待移除**：
> 与 `@StateMachine` 宏（编译期检查、与 Actor/Behaviors 直接组合）能力重叠。
> **新代码请使用 `@StateMachine`**；本模块按 E51 在 12 个月后（约 2027-11）移除。
>
> **不提供分布式能力**：`enterprise/distributed` 与 `enterprise/event_sourcing` 的本地内存实现
> 已在 G1-9 删除（它们从未接入真实集群传输/持久化）。真实的分布式状态请用
> `cactor_cluster.membership.Cluster` + `cactor_cluster.ddata.Replicator`，持久化用
> `cactor_persistence.EventSourcedActor` + `EventStore`。
> `features/` 与 `enterprise/` 下的占位空实现同批删除；仅保留 core/lang 的可用部分与
> features 的 hierarchical/parallel 两个实现。
> 占位词不计入 `quality_metrics.py` 的总目标（`--allow-placeholders xstate`）。

状态机。XState 风格的状态机：core/lang 两层（features 保留 hierarchical/parallel），用于显式建模状态转移。

## 安装

在 `cjpm.toml` 中声明中心仓依赖：

```toml
[dependencies]
cactor_xstate = "1.3.0"
```

## 包

| 包 | 内容 |
| --- | --- |
| `cactor_xstate.core` | 状态机定义、转换引擎、Actor 适配、工厂 |
| `cactor_xstate.lang` | `@StateMachine` 风格的 DSL 描述工具（模块冻结，新代码直接用 `@StateMachine`） |
| `cactor_xstate.features.hierarchical` | 分层状态机 |
| `cactor_xstate.features.parallel` | 并行状态机 |

`features` / `enterprise` 下的占位实现与未接入真实集群的分布式同步已删除（G1-9）。

模块根包 `cactor_xstate` 提供对外门面。

## 构建与测试

```bash
# 在 CActor workspace 根目录
cjpm build -m modules/xstate
cjpm test -m modules/xstate
```

## 文档

- 仓库：<https://gitcode.com/Cangjie-SIG/cactor>
- 入门：<https://gitcode.com/Cangjie-SIG/cactor/blob/main/docs/zh/getting-started.md>
- API 参考：<https://gitcode.com/Cangjie-SIG/cactor/blob/main/docs/zh/api-reference.md>

## License

MIT
