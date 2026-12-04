<div align="center">

<img src="assets/logo.svg" alt="CActor 标志" width="120" />

# CActor

**面向并发应用和 AI Agent 的仓颉 Actor 运行时**

用类型化消息驱动独立状态，用监督树管理失败，按需接入持久化、背压流和多节点集群。

[![仓颉 SDK 1.2.0](https://img.shields.io/badge/Cangjie-1.2.0-blue)](https://cangjie-lang.cn/)
[![开发版本 1.3.0](https://img.shields.io/badge/version-1.3.0-orange)](CHANGELOG.md)
[![MIT 许可证](https://img.shields.io/badge/license-MIT-green)](LICENSE)

[快速开始](#快速开始) · [组件选型](#如何选择组件) · [运行语义](#运行语义与部署边界) · [示例](#示例程序) · [文档](#文档) · [English](README_EN.md)

</div>

CActor 适合用来实现有状态会话、协作 Agent、任务队列和实时流处理。一个 Actor 可以持有一段会话或一个业务实体的状态，邮箱让它逐条处理消息，调度器让多个 Actor 并行推进。Agent 应用可以用这些原语管理会话、工具调用和恢复流程，模型调用与业务编排由应用实现。详见 [Agent 接入指南](docs/agent-integration.md)。

当前源码版本为 **1.3.0**，公开 API 仍在演进。从 `CActorSystemFactory` 和类型化 API 开始，已有项目可查阅 [1.3.0 迁移指南](docs/MIGRATION.md) 和 [更新日志](CHANGELOG.md)。

## 快速开始

安装仓颉 SDK 1.2.0（`cjc`、`cjpm`）和适配目标平台的 stdx 静态库。仓库内示例会解析 Lou Git 依赖。`tools/env.sh` 会尝试定位 SDK 和 stdx，也支持使用预先设置的 `CANGJIE_HOME` 与 `CANGJIE_STDX_PATH`。环境脚本识别 Linux 和 macOS 的 x86_64 / Arm64 目标。

```bash
git clone https://gitcode.com/Cangjie-SIG/cactor.git
cd cactor
source tools/env.sh
cjpm build
./target/release/bin/cactor_examples.best01_hello_typed
```

看到 `求和结果：42` 和 `best01：通过` 即完成了类型化消息发送、回复与结果断言。可直接查看[示例源码](modules/examples/src/best01_hello_typed/main.cj)。

### 在项目中使用

在应用目录运行 `cjpm init --name counter_demo --type=executable` 创建示例工程。将下列依赖填入 `cjpm.toml` 的 `[dependencies]`，并将 `/path/to/cactor` 换成源码检出的绝对路径。

```toml
[dependencies]
cactor = { path = "/path/to/cactor/modules/cactor" }
cactor_core = { path = "/path/to/cactor/modules/core" }
```

也可以从[仓颉中心仓](https://pkg.cangjie-lang.cn)安装，将两个路径依赖换成中心仓已提供的相同版本。仓库的[发布脚本](tools/publish.sh)覆盖 12 个库模块。`cactor_platform` 随源码 workspace 提供。依赖 `cactor_remote` 的应用（包括经由 `cactor_patterns` 或 `cactor_cluster` 间接依赖）需要把 `CANGJIE_STDX_PATH` 指向对应平台的 `static/stdx` 目录。

### 第一个类型化 Actor

将下列代码放在应用的 `src/main.cj`，执行 `cjpm run`。`CounterCmd` 定义消息协议，`Increment` 返回持有新计数的行为，`GetCount` 通过类型化回复地址返回结果。示例在 Actor 外等待回复，再关闭系统。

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
        ref.tell(CounterCmd.Increment)
        ref.tell(CounterCmd.Increment)
        let count = TypedAsk.ask<CounterCmd, Int64>(ref, { replyTo => CounterCmd.GetCount(replyTo) }, 3.seconds)
            .get(3.seconds)
        println(count) // 2
    } finally {
        system.terminate()
    }
}
```

## 功能概览

| 场景 | 入口 | 能力 |
| --- | --- | --- |
| 本地并发与容错 | `cactor`、`cactor_core.typed`、`cactor_runtime` | 类型化和经典 Actor、子 Actor、生命周期监视、监督与退避重启、定时器、Stash、有界邮箱 |
| 通用模式与 DSL | `cactor_patterns`、`cactor_macros`、`cactor_core.dsl` | 路由、至少一次投递模式、`@actor`、`@Message`、`@StateMachine`、时间字面量和 `<<` |
| 远程与集群 | `cactor_remote`、`cactor_cluster` | TCP、远程 ask / watch、可靠通道、gossip、脑裂处理、单例、分片、Grains、分布式发布订阅和 CRDT Replicator |
| 持久化 | `cactor_persistence` | 文件事件日志和快照、事件溯源、持久状态、查询与投影、存储插件接口 |
| 流处理 | `cactor_streams`、`cactor_cluster.streamref` | `Source` / `Flow` / `Sink`、背压、扇出与配对、跨节点 `StreamRefs` |
| Agent 平台原语 | `cactor_platform` | 会话寻址与休眠、受监督调用、持久流、Edge、MCP 工具入口与鉴权 |
| 测试与观测 | `cactor_testkit`、`cactor_foundation`、集群与运行时指标 | `BehaviorTestKit`、`TestProbe`、`ManualTime`、结构化日志、Prometheus 文本和追踪上下文 |

`cactor_xstate` 是已冻结的实验模块。新状态机可使用 [`@StateMachine`](docs/dsl.md) 或类型化行为。

## 如何选择组件

| 应用需求 | 从哪里开始 | 需要决定什么 |
| --- | --- | --- |
| 在一个进程内管理会话或实体 | `TypedBehaviors.setup`、`ctx.actorOf`、`Receptionist` | 用什么业务 ID 寻址，Actor 停止后调用方如何处理 |
| 重启后恢复最新状态或回放历史 | `DurableStateBehavior`、`EventSourcedBehavior`、`ReadJournal` | 保存完整状态或事件，哪些副作用可以按业务 ID 重试 |
| 多节点按 ID 寻址 | `ClusterSharding`、`Grains`、`ClusterSingleton` | 实体何时钝化、状态存在哪里、分区后如何移交 |
| 把模型输出流式交给客户端 | `Source` / `Flow` / `Sink`、`StreamRefs` | 慢消费者如何施加背压，客户端断开时如何取消上游 |
| 为现有 Agent 宿主提供会话与工具接入 | `SessionRegistry`、`SupervisedCall`、`DurableStreamRegistry` | 会话路由、执行超时、取消和断线续读分别由谁负责 |

## 运行语义与部署边界

- **并发与失败。** 每个 Actor 串行执行消息处理。共享调度器中的阻塞调用会占用工作线程。在 Actor 内用 `ctx.ask` 或 `pipeToSelf` 接收异步结果，`.get(...)` 放在 Actor 外。ask 超时或取消结束等待，已发出的请求仍可能被处理。内存状态的恢复由业务行为或持久化层负责。详见 [Actor 语义](docs/zh/akka-semantics.md)。
- **投递与恢复。** 普通 `tell` 按至多一次投递。远程 `tellReliable` 对进入通道的消息提供序号、确认、重发和接收端去重，受未确认容量和放弃期限约束。接收端重启后，未确认消息可能再次到达，业务副作用需要以稳定 ID 实现幂等。文件存储的跨进程用法和恢复条件以各存储实现为准。详见 [远程实现](modules/remote/src/remoting.cj) 和 [部署指南](docs/zh/DEPLOYMENT.md)。
- **集群与传输。** 1.3.0 默认采用 `KeepMajority`，在可达性视图稳定 7 秒后做脑裂决策。HMAC 握手与 TLS 1.3 双向认证均需显式启用。平台内置 MCP HTTP 入口提供鉴权、请求体上限和可选限流，嵌入式 `handle` 由宿主负责鉴权。详见 [安全指南](docs/zh/SECURITY.md) 和 [生产加固计划](docs/plan/20261130.md)。

- **共享存储。** `FileDurableStateStore` 默认用跨进程文件锁保护修订号检查与状态替换。`DurableStreamRegistry` 的写入互斥覆盖同一注册表，多注册表或多进程共享存储时由存储提供条件写，或由应用保证单写者。详见 [文件持久状态实现](modules/persistence/src/durable_state.cj)和[持久流实现](modules/platform/src/durable/durable_stream.cj)。

## 架构设计

应用通过门面创建 Actor 系统，消息进入运行时邮箱，由调度器执行接收行为。类型化协议和行为定义在 `core`，应用可以单独测试这些行为。

```text
CActorSystemFactory → typedActorOf → TypedActorRef
                                          │ tell / ask
                                          ▼
                               Mailbox → Dispatcher → Behavior
```

15 个 workspace 模块按职责分层。`foundation` 提供队列、配置、日志和序列化等基础设施，`core` 定义 Actor 和消息抽象，`runtime` 实现邮箱、调度器和生命周期，`cactor` 提供应用入口。其上可组合 `patterns`、`streams`、`remote`、`persistence`、`cluster`、`platform` 和 `xstate`。`macros` 和 `testkit` 分别支持 DSL 与测试，`examples` 和 `tests` 验证这些能力。完整依赖以 [workspace 清单](cjpm.toml) 和 [分层检查](tools/check_module_deps.py) 为准。

### 与成熟项目的设计对应

| 参考 | 对应的 CActor 用法 |
| --- | --- |
| Akka Typed | `TypedBehaviors`、类型化 ask、监督、监视和可控时钟测试。[Akka](https://github.com/akka/akka) · [语义对照](docs/zh/akka-semantics.md) |
| Apache Pekko | 运行时、持久化和流处理分模块组合，按应用需要引入。[Apache Pekko](https://github.com/apache/pekko) · [架构](docs/zh/architecture.md) |
| Microsoft Orleans | 按业务 ID 调用 `Grains`，使用按需激活、空闲停用和存储钩子。[Orleans](https://learn.microsoft.com/en-us/dotnet/orleans/overview) · [Grain 状态恢复](modules/examples/src/ex39_grain_storage/main.cj) |
| Proto.Actor | 通过路由、远程引用和虚拟 Actor 组织跨节点应用。[Proto.Actor for Go](https://github.com/asynkron/protoactor-go) · [场景对照](docs/plan/20261117-porting-akka-protoactor.md) |

表格用于定位相近的编程模型。迁移时需按 CActor 的 API、线协议和部署语义实现。性能数字见仓库的可复现记录。

## 示例程序

构建后，在仓库根目录运行 `./target/release/bin/cactor_examples.<示例名>`。完整列表、构建情况和 CI 覆盖见[示例索引](modules/examples/src/README.md)。

| 想验证的能力 | 可运行示例 |
| --- | --- |
| 会话串行、工具并发、取消和崩溃恢复 | [ex01_agent_runtime](modules/examples/src/ex01_agent_runtime/main.cj) |
| 多 Agent 重试、持久化和流式进度 | [agent_orchestration_demo](modules/examples/src/agent_orchestration_demo/main.cj) |
| 集群成员与分片寻址 | [best09_cluster_sharding](modules/examples/src/best09_cluster_sharding/main.cj) |
| 虚拟 Actor 的激活、钝化和恢复 | [ex09_grains_cart](modules/examples/src/ex09_grains_cart/main.cj) |
| 有界队列背压和 SSE | [ex12_streams_sse](modules/examples/src/ex12_streams_sse/main.cj) |
| 持久化投影与断点恢复 | [ex37_projection](modules/examples/src/ex37_projection/main.cj) |
| 在 Lou 中挂载 MCP 工具服务 | [ex64_mcp_lou](modules/examples/src/ex64_mcp_lou/main.cj) |

### 从单进程跑到多节点

完成快速开始的构建后，在仓库根目录执行以下命令。Agent 示例使用本地服务，集群脚本在本机启动三个独立进程，使用仓库自带的测试证书和回环端口 `25530`–`25532`。

```bash
source tools/env.sh
./target/release/bin/cactor_examples.agent_orchestration_demo
bash tools/cluster_demo.sh --tls
```

第一条示例验证会话磁盘恢复、重试、取消和流式进度。三进程演示验证 mTLS、分片收发与成员离开。需要使用其他连续端口时，设置 `CLUSTER_DEMO_PORT` 指定起始端口。进一步的故障场景见[宕机接管脚本](tools/cluster_crash_demo.sh)与[链路故障脚本](tools/cluster_chaos.sh)。

## 测试与基准

```bash
source tools/env.sh
cjpm test
bash tools/ci.sh
```

仓库门禁包含 workspace 构建、模块依赖与 API 快照检查、测试、示例自检，以及多进程集群、mTLS、宕机和分区恢复验证。[1.3.0 加固计划的 v4 记录](docs/plan/20261130.md)记载了一次完整门禁运行，测试 **1169/1169** 通过。

在空闲机器上用 `bash tools/ci.sh --bench` 运行基准。引用结果时注明提交、硬件、编译选项、线程数与测量范围。早期与 Akka 的数字是特定环境下的历史测量。见 [性能指南](docs/zh/performance.md) 和 [历史测量](docs/plan/20261028-performance.md)。

## 文档

| 需求 | 文档 |
| --- | --- |
| 从 Actor 入门到编写业务行为 | [入门指南](docs/zh/getting-started.md) · [API 参考](docs/zh/api-reference.md) · [DSL](docs/dsl.md) |
| 扩展到集群或接入现有 Agent | [架构](docs/zh/architecture.md) · [部署](docs/zh/DEPLOYMENT.md) · [Agent 接入](docs/agent-integration.md) |
| 升级、贡献与发布 | [迁移指南](docs/MIGRATION.md) · [贡献指南](CONTRIBUTING.md) · [发布指南](docs/RELEASE.md) |
| 跟踪进度 | [更新日志](CHANGELOG.md) · [路线图](ROADMAP.md) · [中文文档索引](docs/zh/README.md) |

欢迎通过 Issue 反馈问题，或提交 Pull Request 改进代码、示例和文档。提交前运行仓库门禁，公开 API 变动同步更新文档和更新日志。项目采用 [MIT 许可证](LICENSE)。
