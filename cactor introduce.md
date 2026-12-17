# CActor 项目介绍

> 面向并发应用与 AI Agent 的仓颉（Cangjie）Actor 运行时  
> 版本：1.3.0 开发版 · 仓颉 SDK 1.2.0 · MIT 许可证

## 一、项目简介

CActor 是仓颉的 **Actor 运行时**和并发、分布式原语库：每个 Actor 持有私有状态，外部只能向邮箱投消息，一次处理一条；失败交给监督树决定重启、恢复、停止或上报；`ActorRef` 让本地与远程共用 `tell / ask / watch`，实现位置透明。

**边界**：CActor 负责“状态如何安全推进、提交与恢复”，不负责模型调用、提示词、工具定义、记忆或 Agent 业务编排——这些由上层应用实现。

**承载的四类问题**

| 问题 | CActor 答案 | 机制 |
| --- | --- | --- |
| 状态 | 私有上下文 | 状态只属于一个 Actor；类型化 Actor 返回新行为保存状态 |
| 并发 | 串行邮箱 + 调度器 | 一次一条、内部无需加锁；固定线程池并发推进大量 Actor |
| 失败 | 监督树 + 持久化 | Restart / Resume / Stop / Escalate；持久化层负责恢复 |
| 位置 | 位置透明 | 本地与远程统一引用；集群、单例、分片、发布订阅、CRDT 按需引入 |

**设计原则**：类型化优先（`enum` 协议 + `match` 穷尽检查 + `TypedActorRef<T>`）；状态即行为（返回下一个 `TypedBehavior`）；失败显式（监督、退避、DeathWatch、死信可观测）；位置透明；可测试（`ManualTime` 虚拟时钟）；边界明确，不隐藏取舍。

**适用**：有状态会话、业务实体、协作 Agent、任务队列、实时流、从单进程扩展到多节点。  
**谨慎**：硬实时或确定性延迟敏感、主力是 CPU 密集计算、希望框架替应用做完所有业务决策的场景。

**项目一览**

| 项 | 内容 |
| --- | --- |
| 模块 | 21 个 workspace 模块（19 个库模块，另含 tests / examples） |
| 示例 | 140+ 个示例目录（约 136 个可执行示例） |
| 测试 | 最近完整门禁 1472/1472 通过，宏负例 23/23，API 快照 19 模块一致 |
| 工具链 | 仓颉 SDK 1.2.0，支持 Linux / macOS 的 x86_64 / Arm64；TLS 依赖 stdx |
| 设计参考 | Akka Typed、Apache Pekko、Orleans、Proto.Actor |

## 二、核心编程模型

### 1. 类型化 Actor（推荐）

协议是 `enum`，行为是函数，状态用返回值保存：

```cangjie
package counter_demo

import cactor.api.CActorSystemFactory
import cactor_core.dsl.*
import cactor_core.typed.*

enum CounterCmd {
    | Increment
    | GetCount(TypedActorRef<Int64>)
}

func counter(count: Int64): TypedBehavior<CounterCmd> {
    TypedBehaviors.receive<CounterCmd>({ _, message =>
        match (message) {
            case CounterCmd.Increment => counter(count + 1)
            case CounterCmd.GetCount(replyTo) =>
                replyTo.tell(count)
                TypedBehaviors.same<CounterCmd>()
        }
    })
}

main() {
    let system = CActorSystemFactory.create("demo")
    try {
        let ref = system.typedActorOf<CounterCmd>(counter(0), "counter")
        ref << CounterCmd.Increment << CounterCmd.Increment
        let count = TypedAsk.ask<CounterCmd, Int64>(ref,
            { replyTo => CounterCmd.GetCount(replyTo) }, 3.seconds).get(3.seconds)
        println(count) // 2
    } finally {
        system.terminate()
    }
}
```

要点：`TypedBehaviors` 提供 `setup / same / receive / withTimers / withStash / intercept / supervise / stopped`；Actor 外 ask 用 `TypedAsk.ask`，Actor 内用 `ctx.ask` 或 `pipeToSelf`；监督支持 `restart / resume / stop`、`.withLimit(n, within)` 与指数退避。

### 2. 经典 Actor

继承 `Actor`，实现 `receive(message, context): MessageResult`，返回 `Handled / Unhandled / Stop / Restart / Escalate`。支持 `become`、定时器、Stash、接收超时、PoisonPill / Kill、按路径查找、死信订阅与完整监督树；生命周期语义与 Akka 对齐。

### 3. DSL 与宏

| 形态 | 适用 | 编译期检查 |
| --- | --- | --- |
| `@actor[cases = [...]]`（推荐） | 协议稳定的 Actor | 漏处理 / 重复处理器 / 协议漂移 |
| `Behaviors.receive<T>` lambda | 状态多、动态换行为 | 枚举 `match` 穷尽性 |
| 手写 `receive` 经典风格 | 兜底 / 动态协议 | — |

`@Message` 生成 `messageType()`、编解码器与注册；`@StateMachine` 生成状态机骨架；`@Protocol` 生成协议清单、`CAPP` 线格式与 `SchemaDiff` 兼容判定。另有 `100.millis` 时间字面量、`<<` 发送、`source |> via(flow) |> to(sink) |> run(system)` 管道写法。

### 4. 失败与生命周期

监督指令 `Resume / Restart / Stop / Escalate`，退避共用 `BackoffPolicy`；`watch / watchWith / Terminated` 保证 `Terminated` 先于其后消息到达；`CoordinatedShutdown` 按 Akka 阶段推进并带超时；未处理消息进死信；有界邮箱支持 `DropNew / Fail / Block(timeout)`。

## 三、模块架构

21 个模块依赖单向无环，`tools/check_module_deps.py` 在 CI 拦截反向依赖；stdx 仅允许远程层及以上导入。

```text
foundation → core → runtime → cactor(门面)
                    → patterns
                    → remote → cluster
                    → persistence
                    → streams / cstate / platform / testkit
agent / adapters / tasks / ops / overlay / bootstrap → tests / examples
macros 为独立宏模块
```

| 模块 | 职责 |
| --- | --- |
| foundation | 队列、配置、日志、监控、序列化、网络抽象、DI、断路器、直方图 |
| macros | `@actor`、`@Message`、`@StateMachine`、`@Protocol` |
| core | Actor、ActorRef、消息、监督、类型化行为、DSL、协议与 CAPP 编解码 |
| runtime | Cell、双缓冲邮箱、调度器、guardian、registry、生命周期、预算 |
| patterns | Ask、路由、背压、可靠投递模式、SpawnProtocol |
| cactor | 门面 API 与管理 HTTP（健康、指标、管理路由） |
| testkit | TestProbe、BehaviorTestKit、ActorTestKit、ManualTime、ProcessBarrier、故障注入 |
| streams | Reactive Streams、Source/Flow/Sink、融合岛与 async 边界、取消与流内监督 |
| remote | TCP、握手与能力协商、可靠通道、远程 ask/watch、隔离、TLS/mTLS、证书轮换 |
| overlay | DHT、有限邻居、NAT、打洞、中继、兴趣网、建链状态机（自研协议） |
| persistence | 日志 v2、快照、事件溯源、持久状态、查询/投影、CommitStore、Reminders |
| cluster | 成员、Phi、SBR、Singleton、分片、Grains、PubSub、CRDT、再平衡、StreamRefs、所有权、迁移、发现、分区、联邦 |
| platform | 会话寻址与睡眠、受监督执行、持久流、Edge、MCP、Scoped 授权、Party/Matchmaker/KV |
| agent | Run 事件归约、预算账本、审批/补偿、ToolPort、RunStore、RunRecoverer、RunEngine |
| adapters | ModelPort、MCP client、A2A 薄映射、租户流隔离 |
| tasks | TaskSpec/处理器注册表、资源池、本地执行器、ArtifactStore |
| ops | 指标、脱敏 trace、健康、伸缩策略与校准、发布清单 |
| bootstrap | 严格配置、provider 装配与校验、managed/mesh/federated 拓扑 |
| cstate | 实验状态机（已冻结，新代码用 `@StateMachine`） |
| tests / examples | 单元集成测试、教程与端到端示例 |

## 四、核心功能

### 本地运行时

每个 Actor 一个稳态零分配的双缓冲数组邮箱（unbounded/bounded/priority），控制消息走独立队列；亲和调度 + 侵入式就绪队列 + runNext + 空闲线程捐赠；参数可由 `CACTOR_DISPATCHER_THREADS`、`CACTOR_DISPATCHER_SPIN_US` 调整；另有阻塞调度器与饥饿检测。

### 协议与 Schema

`ProtocolManifest` 使用显式稳定编号与 16 种字段类型，`CAPP` 为确定性线格式并严格解码；`ProtocolCodecRegistry` 管理编解码器，`SchemaDiff` 判定兼容、破坏与编号复用。协议层暂未接入远程协商，枚举字段名固定为 `field1..N`。

### 远程与可靠交付

TCP 远程层按目标地址建出站关联，写线程合并写、批量解析，发送入有界队列不阻塞，控制消息走优先通道；普通 `tell` 至多一次。`tellReliable` 提供序号、累计确认、重发与接收端去重，支持未确认上限与放弃期限；远程 ask / watch 走可靠通道；隔离机制按对端身份与预算管理旧实例。安全侧支持可选 HMAC 握手、`RemoteTls` TLS 1.3 双向认证与证书轮换，另有自研 `mux-stream` 多路流、TCP 回退与路径 MTU 探测。

### 持久化与事务原语

日志 v2 带序号 / CRC32 / tags、`append(expectedSeq)` 单写者校验与 fsync 组提交，残缺尾部截断、中间损坏拒绝；`EventSourcedBehavior` / `DurableStateBehavior` 支持 Effect 链、自动暂存、RetentionCriteria 与 EventAdapter。`CommitStore` 以 `expectedRevision` CAS、`operationId` / `inboxKey` 幂等、outbox 同事务、`committedHistory` 重放与 fencing 拒绝旧代写入；配合查询、投影、Reminders 与存储插件接口。文件存储默认用跨进程文件锁保护，多进程共享由条件写或单写者约束。

### 集群与分布式

gossip 成员协议 + Phi 故障检测 + SBR `KeepMajority`；Cluster Singleton、`ClusterSharding`（两阶段许可移交、钝化、按负载再平衡）、`Grains`、Receptionist、分布式发布订阅、`StreamRefs`。CRDT Replicator 支持多数派一致性、delta 传播与两阶段 pruning；所有权目录提供 Memory/File/TCP/多数派与独立 `DirectoryService`，fencing 保证失多数旧代提交为零。此外有数据迁移清单、服务发现、分区副本集与增量修复、联邦目录与受限委托网关。

### 流处理

按 Reactive Streams 语义重写：`Source / Flow / Sink` 惰性蓝图，`run(system)` 物化；融合岛内单 Actor 执行，async 边界按批请求；支持 `GraphDSL` 扇出配对、背压与取消传播、`StreamRefs` 跨节点信用流及与 Reactive Streams 互转。

### Agent 平台原语（platform）

只做接入与承载，不做 Agent 语义：`SessionRegistry` 按 sessionId 分片寻址；`SleepableActor` 空闲写状态并停止、唤醒恢复不丢乱序；`SupervisedCall` 把工具调用放进受监督 Actor 并支持超时取消；`DurableStream` 游标/长轮询/fork/TTL；`EdgeRouter` 支持 SSE/WebSocket 断线续传；`McpServer` 提供工具协议；`ScopedTokenCodec` 按 actor 路径授权；另有 Party、Matchmaker、共享 KV 与限流配额。

### 可恢复执行（agent）

`cactor_agent` 面向任意带副作用的运行：`RunEvent` 为唯一日志，`RunReducer` 为纯状态机；`CostAccount` 不可变预算账本；审批绑定主体/参数摘要/策略版本/有效期；补偿单列事件与独立幂等键；`ToolPort` 提供 submit/query 契约，`RunRecoverer` 只读对账；`RunStore` 基于 CommitStore 同临界区提交事件与 outbox；`RunEngine` 先提交后派发，同一 commandId 幂等，未知结果不自动重发。

### 适配器、任务与制品

`adapters` 提供 ModelPort 异步契约、MCP client（授权与错误分类）、A2A 薄映射与租户流隔离。`tasks` 提供版本化 TaskSpec、资源池原子预留、本地执行器幂等与抢占、`ObjectRef` / `ArtifactStore`（摘要、范围拉取、pin、配额、过期）。

### 运营与装配

`ops` 提供有界基数指标、脱敏 trace 采样、健康与证书到期、`ScalingController` 预热排空、`Autoscaler` 与 p99 噪声带校准、发布清单核对。`bootstrap` 严格解析配置并校验 provider，内置 managed/mesh/federated 三种拓扑。`overlay` 提供 DHT、邻居、NAT、中继、兴趣网与建链状态机，自研协议不与 libp2p 互通。

### 测试与可观测性

`TestProbe`、`BehaviorTestKit`、`ActorTestKit(ManualTime())`、`ManualTime`、`LoggingTestKit`、`ProcessBarrier` 与 `BlackholeTransport` 支撑确定性测试与故障注入；日志支持结构化字段与 MDC，Prometheus 指标含每 Actor 计数与直方图，管理 HTTP 提供健康、指标与集群路由。

## 五、项目亮点

1. **仓颉原生表达**：枚举即协议、`match` 穷尽检查、返回新行为保存状态，宏把大量错误前移到编译期。
2. **Akka 对齐语义**：监督、重启钩子、DeathWatch、协调关闭与死信逐条对照，并有语义测试与对照文档。
3. **位置透明**：本地与远程共用引用，业务协议不因部署形态改写。
4. **可验证的交付语义**：可靠通道去重重发、processed 确认、幂等收件箱、CAS + fencing + outbox 同事务。
5. **可恢复执行为一等公民**：唯一事件日志 + 纯归约 + 预算/审批/补偿/对账，崩溃重放不重复不可逆动作。
6. **Agent 边界清晰**：平台提供会话、睡醒、受监督执行、持久流、Edge、MCP 与授权；不内置模型 SDK/提示词/记忆。
7. **去时序依赖的测试**：虚拟时钟驱动真实运行时，`awaitCondition`/TestProbe 替代固定 sleep。
8. **基准可审计**：同环境交替对照、噪声带判定与时钟分辨率自报（仓颉 `MonoTime` 在 macOS 为 1µs 粒度），不把噪声当结论。
9. **诚实的规模门槛**：证据校验器拒绝缩小规模、合成数据、重复身份与容器冒充；未达标如实标 NOT VERIFIED。
10. **工程治理**：模块单向无环、API 快照、示例治理、多进程集群/mTLS/故障脚本，门禁 1472/1472 通过。

## 六、性能与基准

历史报告（2026-10-28，Xeon 8582C 32 核、cjc 1.2.0、`-O2`、8 线程、Akka 2.6.21）：单 Actor 5.6–7.2 M/s（Akka 2.7–3.4）、扇出 2.5–4.5 M/s（Akka 9.1–11.9）、ping-pong P50 1.9–2.2µs（Akka 3.0µs）、Ask P50 5–6µs（Akka 8.7µs）、远程回环 146–194 k/s（Akka 135–308k）。数字只代表当时实现与环境，后续邮箱/调度/远程已修改，不作当前承诺；引用需注明提交、硬件、编译参数、线程数与范围。

调优要点：应用工程必须自行配置 `compile-option = "-O2"`（默认 `-O0`，远程吞吐差 3.6 倍）；工作线程不是越多越好；`CACTOR_DISPATCHER_SPIN_US` 用于以 CPU 换尾延迟；耗时 I/O 放入独立 Actor 或阻塞调度器，Actor 外再 `.get(...)`。

## 七、快速开始

```bash
git clone https://gitcode.com/Cangjie-SIG/cactor.git
cd cactor
source tools/env.sh
cjpm build
./target/release/bin/cactor_examples.best01_hello_typed
```

应用依赖：

```toml
[dependencies]
cactor = { path = "/path/to/cactor/modules/cactor" }
cactor_core = { path = "/path/to/cactor/modules/core" }
```

依赖 `cactor_remote`（含间接）需设置 `CANGJIE_STDX_PATH`。演示与测试：

```bash
./target/release/bin/cactor_examples.agent_orchestration_demo
bash tools/cluster_demo.sh --tls     # 三进程 mTLS 分片演示
cjpm test && tools/ci.sh            # 测试与完整门禁
bash tools/ci.sh --bench            # 空闲机器跑基准
```

## 八、典型场景

有状态会话用 Actor 隔离状态，分片按业务 ID 寻址，`streams` 提供背压流；业务实体用类型化持久化恢复，事务提交配合租约与 fencing；协作 Agent 用串行邮箱保证“一次一个决策”，工具调用交给受监督 Actor 或 `SupervisedCall`，长步骤由 `cactor_agent` 记录事件、预算与幂等副作用，对外用 `McpServer` 暴露工具、用 `DurableStream` / `Edge` 流式输出与续传。

代表示例：`ex01_agent_runtime`、`agent_orchestration_demo`、`best09_cluster_sharding`、`ex09_grains_cart`、`ex12_streams_sse`、`ex37_projection`、`ex64_mcp_lou`。

## 九、运行语义与当前边界

- **并发与失败**：Actor 串行执行，阻塞调用占工作线程；ask 超时或取消只结束等待，已发请求仍可能处理；内存状态恢复由业务或持久化负责。
- **投递**：`tell` 至多一次；`tellReliable` 保证可约束的重发与去重，重启后可能重达，业务副作用需稳定 ID 幂等。
- **安全**：HMAC 与 mTLS 需显式启用；MCP 内置鉴权与限额，嵌入式 `handle` 由宿主鉴权。
- **集群**：SBR 默认 `KeepMajority`；ddata `WriteMajority` 按本地视图判定，副本集层自行判定 quorum；联邦目录/网关为自研文本协议、不含共识。
- **传输**：`mux-stream` 与 `overlay` 均为自研协议，无跨实现互操作。
- **Agent**：不含 LLM/提示词/工具定义/记忆；`cactor_agent` 只做单机可恢复执行，不提供多 Run 跨资源 ACID。
- **规模**：S1–S5 中 S3 72 小时多区部署、真实自动伸缩后端与 S4/S5 大规模容量证据尚未完成，W17–W19 不计分。
- **版本**：1.3.0 开发版，1.x 入口只增不删，淘汰先标 `@Deprecated`；`cstate` 已冻结；stdx 仅远程层及以上可用。

## 十、项目进度与文档

近期 W01–W16、W20 已验收（17/20 = 85%）：覆盖 bootstrap、幂等收件箱、所有权与 fencing、迁移、发现、多路传输、overlay、分区副本集、联邦、`@Protocol`/CAPP、`cactor_agent`、`cactor_adapters`、`cactor_tasks`、`cactor_ops` 与发布验收。剩余为依赖真实多区环境的 S3/S4/S5 规模验证。

| 需求 | 文档 |
| --- | --- |
| 入门 | [README](README.md) · [入门指南](docs/zh/getting-started.md) · [快速开始](docs/zh/QUICK_START.md) |
| 开发 | [API 参考](docs/zh/api-reference.md) · [DSL](docs/dsl.md) · [最佳实践](docs/zh/BEST_PRACTICES.md) |
| 架构 | [架构设计](docs/zh/architecture.md) · [包结构](docs/zh/package-structure.md) · [Actor 语义](docs/zh/akka-semantics.md) |
| 运维与接入 | [部署](docs/zh/DEPLOYMENT.md) · [安全](docs/zh/SECURITY.md) · [监控](docs/zh/MONITORING.md) · [Agent 接入](docs/agent-integration.md) |
| 性能与进度 | [性能指南](docs/zh/performance.md) · [CHANGELOG](CHANGELOG.md) · [ROADMAP](ROADMAP.md) |

CActor 采用 MIT 许可证，欢迎 Issue 与 PR；提交前请运行 `tools/ci.sh`，公共 API 变动同步更新文档、API 快照与 `CHANGELOG.md`。
