# CActor 应用方向与落地计划（2026-12-07）

> **本文回答一个问题**：CActor 这套运行时，最适合拿去做什么？给出 20 个按「价值 × 就绪度」排序的应用方向，以及从样板到生产的分阶段落地计划。
>
> **口径**：本文只做「应用选型与落地路径」，不重复能力计分。能力对标看 `20261117.md`，生产就绪看 `20261130.md`，Akka/protoactor 示例移植看 `20261117-porting-akka-protoactor.md`。文中所有模块、类型、示例均可在仓库中定位；标注「示例」的均为 `modules/examples/src/` 下可由门禁跑通的可执行程序。
>
> **标注**：**A** = 单机已有可运行示例、能力收敛，可直接做样板；**B** = 机制齐全但需 3 节点参考部署与故障演练，建议灰度；**C** = 依赖明确缺口或远期模块，只做预研。

---

## 0. 结论摘要

**一句话定位**：CActor 不是「仓颉版 Akka 的全量复刻」，而是**以类型化 Actor 为内核、以平台原语（会话 / 睡醒 / 受监督执行 / Edge / MCP）为差异化的并发与分布式运行时**。最该打的不是通用微服务，而是**有状态、长会话、会失败、要恢复、要流式回传**的应用。

**五个旗舰方向**（建议集中资源先做透）：

1. **AI Agent 会话运行时**——会话寻址、睡醒、受监督工具调用、可续读事件流，是 CActor 相对通用 Actor 框架最独特的组合。
2. **LLM 推理网关与 MCP 工具网关**——配额、熔断、路由、鉴权、MCP server，天然是「消息编排」而非「CPU 计算」。
3. **实时协作 / 聊天 / 房间后端**——chat + party + matchmaker + Edge 已成型，适合游戏、社群、协作工具。
4. **事件驱动 + CQRS / 事件溯源服务**——事件骨干、持久化投影、持久订阅、提醒，构成完整的写模型到读模型链路。
5. **边缘接入与多租户 SaaS 后端**——无状态 Edge + 集群会话 + Scoped Token + 限流，解决「连接在边缘、状态在集群、租户要隔离」。

**节奏**：以版本为节拍，分四段——**样板（1.3.x）→ 单机生产化（1.4）→ 集群灰度（1.5–1.6）→ 平台化（2.0+）**。同一方向在不同阶段只承诺对应成熟度，不做跨阶段承诺。

---

## 1. 方法论：向 Akka 学什么，不学什么

### 1.1 Akka 的应用版图（四代演进）

| 代际 | Akka 的主战场 | 核心抽象 | 对 CActor 的启示 |
|---|---|---|---|
| 第一代：并发库 | 替代共享内存 + 锁的并发编程 | Actor、Mailbox、Supervision | 这套已是 CActor 内核，且类型化优先做得更彻底 |
| 第二代：Reactive 微服务 | 服务边界、异步、背压 | Actor + Streams + HTTP | CActor 不做 HTTP，交给 Lou；只保留「消息是边界」的纪律 |
| 第三代：分布式平台 | 集群、分片、单例、CQRS/ES、IoT、Edge | Cluster Sharding、Persistence、Projection、DData | CActor 逐项对标，差异在「平台原语更贴 Agent」 |
| 第四代：Agentic AI | Agent 编排、工具调用、长会话、流式输出 | 会话 + 工具 + 记忆 + 网关 | **这是 CActor 最大的机会窗口**：`cactor_platform` 正是为这一代准备的原语层 |

结论：CActor 的能力骨架对标前三代已基本齐全；**做应用时应把叙事重心放在第四代**，前三代作为可靠底座。

### 1.2 值得复用的八条 Akka 经验

1. **消息即边界**：跨 Actor 只传不可变消息，不共享可变状态。CActor 用 `enum` 协议 + `match` 穷尽检查，把 Akka 的 `case class` 纪律升级为编译期检查。
2. **失败是一等公民**：监督策略、退避、DeathWatch、死信必须显式。CActor 默认策略与 Akka 一致（启动失败 / Kill / DeathPact 停止，其余异常重启）。
3. **位置透明**：本地与远程共用 `tell` / `ask` / `watch`。CActor 的 `TypedActorRef` 在本地与远程保持同一调用面。
4. **按 ID 寻址实体**：分片让「同一 ID 落在同一实体」。这是电商、IoT、账户、会话类应用的通用骨架。
5. **持久化只解决状态，不解决业务幂等**：事件溯源配稳定 ID + 去重，副作用放落盘之后。CActor 的 `EventSourcedBehavior` + `thenRun` 同此语义。
6. **背压是一等契约**：慢消费者必须能把压力传回上游，而不是无限缓冲。CActor 的 `Source/Flow/Sink` 与 `StreamRefs` 都按需求驱动。
7. **可观测性内置**：指标、追踪、管理端点不是附加项。CActor 有 `MetricsExporter`、trace 上下文传播、`attachClusterRoutes`。
8. **测试用虚拟时钟与探针**：时序断言不靠 sleep。CActor 的 `BehaviorTestKit` / `TestProbe` / `ManualTime` 是这一纪律的直接体现。

### 1.3 不应照搬的部分

- **不做 HTTP 服务端**：Akka HTTP 是独立栈。CActor 明确交给 Lou（`ex06`/`ex07` 示范组合方式），自身只做消息语义。
- **不做全量 GraphDSL**：CActor 只覆盖常用 junction（broadcast / partitionBy / balance / zip），不为「图 DSL 完整性」买单。
- **不做 Akka 线协议兼容**：`ROADMAP.md` §10 已明确不做。应用迁移是「语义迁移」，不是二进制兼容。
- **不做多语言绑定 / K8s Operator / 可视化控制台**：这些是平台工程，不是运行时职责。
- **不在 1.x 承诺强 SLA**：公开 API 仍在演进，2.0 才冻结。应用落地应按「受控生产 / 灰度」表述。

### 1.4 CActor 的差异化机会

| 维度 | Akka / Pekko | CActor | 应用含义 |
|---|---|---|---|
| 语言与生态 | Scala / Java / .NET | 仓颉 | 面向仓颉 / 鸿蒙生态的后端与端侧服务，无同类成熟 Actor 运行时竞争 |
| 许可 | Akka 已转 BSL，社区用 Pekko（Apache 2.0） | MIT | 对许可敏感的商业项目可直接采用 |
| Agent 原语 | 需自行拼装或依赖商业平台 | `cactor_platform` 内置会话 / 睡醒 / 受监督执行 / Edge / MCP | Agent 宿主只需接一层，不必自建会话与恢复 |
| 类型化 | Akka Typed | 类型化优先，`enum` + 穷尽检查 | 协议漏处理在编译期暴露 |
| 依赖 | JVM 生态庞大 | foundation 零外部依赖，stdx 只在上层 | 可裁剪、可控攻击面、易嵌入 |

### 1.5 Akka 官方用例 → CActor 20 方向交叉表

Akka 官方与 Lightbend 长期宣传的用例，几乎都能在 CActor 找到落点；差别不在「能不能」，而在**优先级与就绪度**。

| Akka 典型用例 | 对应方向 | 适配度 | 关键差异 / 落地提示 |
|---|---|---|---|
| 服务后端 / 微服务 | 3、4、16 | 高 | CActor 不做 HTTP，用 Lou 承载；Actor 只做业务边界 |
| 流式数据管道 / ETL | 10、14 | 高 | 线性算子 + 常用 junction 足够；完整图 DSL 明确不做 |
| 事务处理 / 订单 | 8、12、20 | 高 | 跨实体用 Saga；核心账务用事件溯源 + fencing |
| IoT / 设备管理 | 7、15 | 高 | 按 deviceId 分片；离线缓冲用 DData + DurableStream |
| 边缘计算 | 15、7 | 高 | Edge 无状态、会话在集群；共享流存储是前提 |
| 实时分析 / 指标 | 19、14 | 中高 | 指标一次渲染；复杂聚合下沉到外部分析系统 |
| 游戏 / 房间 / 匹配 | 5、6 | 高 | matchmaker + party 已覆盖；低延迟需实测 |
| 电商 / 零售 | 8、16 | 高 | 租户前缀 + 分片；幂等键必须由业务定义 |
| 金融 / 交易 / 风控 | 9、3 | 中高 | 核心账务事件溯源；DData 只做最终一致辅助 |
| 电信 / 网络管理 | 7、17、19 | 中 | 单例调度 + 设备实体；规模需压测 |
| CQRS / 事件溯源 | 10、11、12 | 高 | Projection 已内建；偏移存储必须共享 |
| 工作流 / 长事务 | 12、20 | 高 | 步骤状态持久化；补偿是业务职责 |
| 分布式任务 | 13、17 | 中高 | Worker 端幂等；外部进程用 ClusterClient |
| 聊天 / 协作 | 2、5 | 高 | chat + party + Edge 续传 |
| Agentic AI | 1、2、3、4 | 最高 | CActor 的差异化主战场；四方向共用 `platform` 原语 |

**读法**：适配度「高 + 就绪 A」的方向（1–6、20）是阶段 0 的主攻；适配度「中高/中」的方向（7–19）价值不低，但需要先完成集群生产化，属于阶段 2 的灰度对象。

---

## 2. CActor 能力盘点（应用视角）

### 2.1 原语矩阵

| 应用需要的原语 | CActor 入口 | 关键实现 | 代表示例 | 就绪度 |
|---|---|---|---|---|
| 类型化 Actor、行为、Stash、定时器 | `cactor_core.typed` | `modules/core/src/typed/` | `best01`–`best04` | A |
| 监督、退避、熔断协作 | `TypedBehaviors.supervise`、`BackoffPolicy`、`BasicCircuitBreaker` | `core/supervision/`、`foundation/circuit_breaker/` | `ex14` | A |
| 本地路由、ask、背压引用 | `cactor_patterns` | `patterns/routing/`、`patterns/ask/` | `best02`、`best06`、`ex11` | A |
| 事件溯源、持久状态、快照、日志 | `cactor_persistence` | `event_sourced_actor.cj`、`durable_state.cj`、`journal_v2.cj` | `best07`、`ex05`、`ex16` | A |
| 投影 / 读模型 | `Projection` | `persistence/projection.cj` | `ex37`、`ex44`、`ex13` | A |
| 持久提醒 / 定时 | `reminders`、grain reminder | `persistence/reminders/` | `ex47`、`durable_reminder_demo` | A |
| 流处理、背压、图 junction | `cactor_streams` | `streams/engine.cj`、`graph.cj` | `ex12`、`ex59`、`ex60`、`ex61` | A（线性 + 常用 junction） |
| 远程 tell/ask/watch、可靠投递、TLS | `cactor_remote` | `remoting.cj`、`remote_tls.cj` | `best08`、`ex03`、`ex17`、`ex57` | B |
| 集群成员、SBR、单例、分片、Grains | `cactor_cluster` | `membership/` | `best09`、`ex02`、`ex08`、`ex09`、`ex23` | B |
| 分布式发布订阅 / 持久订阅 | `DistributedPubSub`、`DurableTopic` | `membership/pubsub.cj`、`persistence/durable_topic.cj` | `ex07`、`ex18`、`ex51`、`ex41` | B |
| CRDT / 分布式 KV | `Replicator`、`DDataKvStore` | `cluster/ddata/`、`platform/kv/` | `ex04`、`ex30`、`ex66` | B |
| 跨节点流 / StreamRefs | `StreamRefs` | `cluster/streamref/` | `ex27` | B |
| 会话寻址 | `SessionRegistry` | `platform/session/session_registry.cj` | `ex01`、`ex67` | A（单机）/ B（集群） |
| 会话睡 / 醒 | `SleepRegistry`、`ClusterSleepRegistry` | `platform/lifecycle/` | `ex67` | A（单机）/ B（集群） |
| 受监督工具 / 阻塞调用 | `SupervisedCall`、`IsolationLevel` | `platform/exec/supervised_call.cj` | `ex01`、`ex43` | A |
| 可续读事件流 | `DurableStream` | `platform/durable/durable_stream.cj` | `ex01`、`ex64` | A（单机）/ B（集群） |
| Edge 接入（SSE/WS、续传、授权） | `EdgeRouter` | `platform/edge/` | `ex45`、`ex65` | A（单机）/ B（集群） |
| MCP 工具服务 | `McpServer`、`McpToolProvider` | `platform/mcp/` | `ex64` | A |
| 多方会话 / 匹配 | `PartyHost`、`Matchmaker` | `platform/party/`、`platform/matchmaker/` | `ex68`、`chat_room` | A |
| 聊天 / 线程 / 已读 | `cactor_platform.chat` | `platform/chat/chat.cj` | `chat_room` | A |
| 限流 / 配额 | `RateLimiter` | `platform/limit/rate_limiter.cj` | `ex43` | A |
| 指标 / 追踪 / 告警 / 管理端点 | `MetricsExporter`、`Tracer`、`AlertManager`、`ManagementServer` | `foundation/monitoring/`、`cluster/monitoring/`、`cluster/ops/` | `ex32`、`ex33`、`ex35`、`ex48`、`ex50` | A（本地）/ B（集群） |
| 测试 | `BehaviorTestKit`、`TestProbe`、`ManualTime` | `modules/testkit/` | `test_framework_demo` | A |

### 2.2 就绪度分级的使用规则

- **A 级**：可做「参考实现 + 样板应用 + 教程」，对外表述为「受控生产可用」。默认单机或单写者存储。
- **B 级**：可做「灰度试点」，但必须配 SBR、明确失败语义、3 节点参考部署与故障演练，且不做公网直连。
- **C 级**：只做预研与设计文档，不承诺交付时间。

### 2.3 明确边界（写进应用选型）

- **不做**：硬实时 / 确定性延迟、以 CPU 密集计算为主、无状态纯 CRUD、要求 Akka 线协议兼容、多语言互操作。
- **需网关保护**：`cactor_platform` 的 MCP / Edge 对公网暴露时，必须启用 `AuthGate` + `RateLimiter`，并置于网关之后（`20261130.md` 结论）。
- **共享存储前提**：会话睡醒、DurableStream、持久分片状态跨节点时，要求存储对节点可见（共享文件系统或数据库实现），且遵守单写者或条件写约束。

### 2.4 应用选型决策树

按顺序回答，遇到「是」就按对应分支收敛，不必看完：

1. **主负载是 CPU 密集计算？** 是 → CActor 只做编排，计算下沉到专用线程池或外部服务。
2. **核心是「有状态实体 / 长会话」？** 否 → 纯 CRUD 用普通 HTTP 服务，不必引入 Actor。
3. **需要跨重启恢复状态？** 是 → 事件溯源（可审计、可回放）或持久状态（只保最新值）。
4. **需要多节点按业务 ID 寻址？** 是 → 分片 / Grains，按 B 级灰度，先 3 节点验证。
5. **需要流式输出、慢消费者背压？** 是 → `streams` + Edge / StreamRefs。
6. **需要对公网暴露入口？** 是 → `AuthGate` + `RateLimiter` + 网关，三者缺一不可。
7. **需要让外部 Agent 调用工具？** 是 → MCP server。
8. **需要跨实体强一致事务？** 是 → 用外部数据库，CActor 负责编排与补偿，不承担事务协议。

**需求 → 起步方向快速映射**：

| 需求 | 起步方向 | 需求 | 起步方向 |
|---|---|---|---|
| 单机 Agent 会话 | 1 | 长流程 / 审批 | 12、20 |
| 模型 / 工具网关 | 3、4 | 任务分发 | 13 |
| 实时房间 / 聊天 | 5、6 | 流式 API | 14、15 |
| 订单 / 库存 / 账户 | 8、9、20 | 多租户 | 16 |
| 事件到读模型 | 10、11 | 定时 / 单例 | 17 |
| 设备 / 数字孪生 | 7、15 | 共享配置 | 18 |
| 运维可观测 | 19 | — | — |

---

## 3. 20 个最佳应用方向

### 3.1 总览与评分矩阵

评分口径：**价值** = 业务收益；**就绪** = 当前可用程度（A=5 / B=3 / C=1）；**契合** = 与 CActor 原语的贴合度。推荐阶段对应 §4。

| # | 应用方向 | 主要模块 | 参考示例 | 价值 | 就绪 | 契合 | 阶段 |
|---|---|---|---|---|---|---|---|
| 1 | AI Agent 会话运行时 | platform.session / lifecycle / exec / durable | `ex01`、`ex42`、`agent_orchestration_demo` | 5 | 5 | 5 | 0 |
| 2 | 多 Agent 协作与编排 | platform.party / matchmaker / cluster | `ex42`、`ex68`、`ex25` | 5 | 4 | 5 | 0 |
| 3 | LLM 推理网关 / 模型路由 | platform.limit / exec、patterns、cluster.router | `ex43`、`ex31` | 5 | 4 | 5 | 0 |
| 4 | MCP 工具服务与 Agent 网关 | platform.mcp / auth / limit | `ex64`、`ex65` | 5 | 5 | 5 | 0 |
| 5 | 实时聊天 / 协作房间 | platform.chat / party / edge | `chat_room`、`ex07`、`ex25` | 4 | 5 | 5 | 0 |
| 6 | 在线游戏房间与匹配 | platform.matchmaker / party、cluster.sharding | `ex68`、`ex22`、`ex10` | 4 | 4 | 5 | 0 |
| 7 | IoT 设备管理与数字孪生 | cluster.sharding / singleton、persistence.reminders | `ex52`、`ex45`、`ex47` | 4 | 3 | 5 | 1 |
| 8 | 电商购物车 / 订单 / 库存 | cluster.grains / sharding、persistence | `ex09`、`ex02`、`ex10`、`ex40` | 5 | 3 | 5 | 1 |
| 9 | 金融账户与事件溯源 | persistence、cluster.sharding、fencing | `best07`、`ex24`、`ex40` | 4 | 3 | 4 | 1 |
| 10 | 事件骨干与持久发布订阅 | persistence.durable_topic、cluster.pubsub | `ex03`、`ex18`、`ex51`、`ex41` | 5 | 3 | 5 | 1 |
| 11 | CQRS / 读模型投影服务 | persistence.projection / query | `ex37`、`ex44`、`ex13` | 4 | 4 | 5 | 1 |
| 12 | 持久化工作流 / Saga | persistence、reminders、platform.durable | `ex05`、`ex42`、`ex47` | 5 | 4 | 5 | 1 |
| 13 | 分布式任务队列 / Worker 池 | patterns.routing、cluster.client、pubsub | `ex15`、`ex53`、`ex36` | 4 | 3 | 5 | 1 |
| 14 | 实时流处理与流式 API | streams、streamrefs、cluster | `ex12`、`ex46`、`ex59`–`ex61`、`ex27` | 4 | 4 | 5 | 1 |
| 15 | 边缘接入与断线续传 | platform.edge / durable / auth | `ex45`、`ex65`、`ex67` | 5 | 4 | 5 | 1 |
| 16 | 多租户 SaaS 隔离与配额 | platform.kv / auth / limit、cluster | `ex02`、`ex65`、`ex66` | 4 | 3 | 5 | 1 |
| 17 | 分布式定时任务 / 单例调度 | cluster.singleton、persistence.reminders | `ex08`、`ex20`、`ex47` | 3 | 3 | 5 | 1 |
| 18 | 共享配置 / 缓存 / 配额中心 | cluster.ddata、platform.kv | `ex04`、`ex30`、`ex66` | 3 | 3 | 4 | 1 |
| 19 | 运维可观测性后台 | foundation.monitoring、cluster.ops | `ex32`、`ex33`、`ex35`、`ex48`、`ex50` | 3 | 4 | 4 | 1 |
| 20 | 状态机驱动的审批 / 工单 / 规则引擎 | core.typed、persistence、platform | `best04`、`ex10`、`ex05` | 4 | 5 | 5 | 0 |

> 说明：就绪度按「该方向最核心那条链」判定，不取单项最高分。方向 7–19 多为 B 级，是因为其价值依赖集群语义，而非模块缺失。

### 3.2 P0 旗舰方向（现在就做样板）

#### 1. AI Agent 会话运行时

- **场景**：一个用户 / 一个任务 = 一个长期会话 Actor；会话内串行处理消息，工具调用并发执行、失败可重试、超时可取消；输出经事件流式回传，断线可续读。
- **为什么适合**：这是 CActor 原语组合最完整的方向——`SessionRegistry` 按 id 寻址、`SleepRegistry` 空闲睡醒、`SupervisedCall` 受监督工具执行、`DurableStream` 可续读输出。四件事在别的 Actor 框架里需要自己拼。
- **模块与示例**：`platform/session`、`platform/lifecycle`、`platform/exec`、`platform/durable`；`ex01_agent_runtime`、`agent_orchestration_demo`、`ex42_agent_swarm`；接入指南见 `docs/agent-integration.md`。
- **MVP**：单机会话 + 工具重试 + SSE 流式输出 + 崩溃后从磁盘恢复；对应 `ex01` 的验收口径（全量 token、取消无残留、工具失败不污染、重启恢复）。
- **验收**：同一会话消息不乱序；工具失败按策略重试且副作用幂等；进程重启后会话状态与输出游标可恢复；取消后无后台残留。
- **风险**：会话跨节点迁移依赖共享 `DurableStateStore`；睡醒模式不支持跨节点 `ask`（见 `SessionRegistry` 注释），需要回复时改用带 sender 路径。

#### 2. 多 Agent 协作与编排

- **场景**：多个 Agent / 角色在同一任务上协作：成员表、广播、角色分工、审批点、匹配对手或伙伴；有人离线时任务可继续。
- **为什么适合**：`PartyHost` 维护成员与主持者顺延，`Matchmaker` 按属性配对，`DistributedPubSub` 跨节点扇出，`EventSourcedBehavior` 记录协作步骤。所有成员关系都建立在 DeathWatch 之上，不需要额外心跳协议。
- **模块与示例**：`platform/party`、`platform/matchmaker`、`cluster/pubsub`；`ex42_agent_swarm`、`ex68_matchmaker`、`ex25_broadcast_hub`、`ex07_cluster_pubsub_chat`。
- **MVP**：单机多角色编排 + 审批点持久化 + 崩溃续跑；进阶到 3 节点广播与主持者接管。
- **验收**：成员离开后主持者顺延且不丢消息；审批点崩溃后从断点续跑；同一任务不重复执行副作用。
- **风险**：广播是至多一次，关键指令需落日志或走持久订阅（`ex51`）。

#### 3. LLM 推理网关 / 模型路由

- **场景**：统一入口承接推理请求：按租户 / 模型路由、配额限流、下游故障熔断、失败转移、计费幂等、流式回传。
- **为什么适合**：网关的本质是「消息编排 + 失败处理」，不是重计算。`ClusterRouter` 选目标，`RateLimiter` 做配额，`BasicCircuitBreaker` + `restartWithBackoff` 做故障隔离，`SupervisedCall` 隔离阻塞的模型调用。
- **模块与示例**：`platform/limit`、`platform/exec`、`patterns/routing`、`cluster/routing`、`foundation/circuit_breaker`；`ex43_inference_gateway`、`ex14_circuit_breaker`、`ex31_cluster_router`。
- **MVP**：单机网关 + 429 配额 + 熔断 + 计费去重；再扩到多节点按负载路由。
- **验收**：超额返回 429 且带 `Retry-After`；下游连续失败后熔断打开、半开恢复；同一请求不重复计费；流式输出有界背压。
- **风险**：模型调用是阻塞 IO，必须用 `ThreadPerTask` 隔离或放到专用调度器，不能占满亲和池。

#### 4. MCP 工具服务与 Agent 网关

- **场景**：把 Actor、实体、流包装成 MCP 工具，供外部 Agent 客户端调用；需要鉴权、限流、请求体上限与明确的错误分类。
- **为什么适合**：`McpServer` 已完成 `initialize` / `tools/list` / `tools/call` 协议与错误分层（业务失败 vs 协议错误），鉴权复用 `ScopedTokenCodec`，限流复用 `RateLimiter`。这是 CActor 唯一「开箱即用」的对外协议入口。
- **模块与示例**：`platform/mcp`、`platform/auth`、`platform/limit`；`ex64_mcp_lou`、`ex65_auth_gateway`。
- **MVP**：单机 MCP server 挂 3–5 个工具 + 令牌鉴权 + 限流；对公网时置于网关之后。
- **验收**：未知工具 / 坏参数 / 超时 / 业务失败返回正确的 JSON-RPC 码；无令牌 401、越权 403；超限 429。
- **风险**：工具 schema 与实现由使用方提供，CActor 不生成；公网部署不得绕过鉴权与限流。

#### 5. 实时聊天 / 协作房间

- **场景**：直聊 / 群聊 / 房间、历史分页、长轮询或 SSE 推送、输入中、已读回执、成员加入离开。
- **为什么适合**：`cactor_platform.chat` 已实现线程、历史游标、长轮询、输入中 / 已读；`PartyHost` 管成员；`EdgeRouter` 负责连接与续传；历史复用 `DurableStream`，不另造日志。
- **模块与示例**：`platform/chat`、`platform/party`、`platform/edge`、`cluster/pubsub`；`chat_room`、`ex07_cluster_pubsub_chat`、`ex25_broadcast_hub`。
- **MVP**：单机聊天 + 历史分页 + 长轮询；进阶多节点房间广播与断线续读。
- **验收**：消息按 offset 单调、不重复；非成员读写被拒；断线重连从 `lastAck + 1` 续传；输入中 / 已读 TTL 生效。
- **风险**：输入中 / 已读是进程内易失状态，重启归零；在线扇出是至多一次，关键消息要落历史流。

#### 6. 在线游戏房间与匹配

- **场景**：玩家匹配（mode + 属性 + rank 区间）、房间成员管理、回合制状态机、聊天、断线重连。
- **为什么适合**：`Matchmaker` 的匹配语义与 TTL 正好覆盖对局撮合；`PartyHost` 覆盖房间；类型化行为 + `withTimers` 覆盖回合与超时；`ClusterSharding` / `Grains` 让每个房间 / 玩家实体唯一。
- **模块与示例**：`platform/matchmaker`、`platform/party`、`cluster/grains`、`core.typed`；`ex68_matchmaker`、`ex22_grains_async`、`ex10_fsm_order`。
- **MVP**：单机匹配 + 房间 + 回合状态机 + 超时；进阶到分片房间与跨节点匹配。
- **验收**：同一票不重复匹配；房间内消息有序；超时按状态机迁移；玩家掉线后房间状态可恢复（依赖持久化策略）。
- **风险**：低延迟对局要求高时，要评估调度器与网络路径；跨节点匹配需要共享等待池或集中匹配服务。

#### 20. 状态机驱动的审批 / 工单 / 规则引擎

- **场景**：订单、审批、工单、设备状态等有明确状态与合法迁移的业务；非法迁移必须被拒绝，超时要自动推进。
- **为什么适合**：类型化「状态即行为」天然表达 FSM，`match` 穷尽检查防止漏状态；持久化 + 提醒让状态跨重启存活、超时自动触发；`@StateMachine` 可生成转换骨架。
- **模块与示例**：`core/typed`、`persistence`、`persistence/reminders`；`best04_state_machine`、`ex10_fsm_order`、`ex05_durable_workflow`。
- **MVP**：单机状态机 + 合法 / 非法迁移断言 + 超时提醒 + 重启恢复。
- **验收**：非法迁移被拒且状态不变；每个状态超时行为可测；重启后状态与待触发提醒一致。
- **风险**：复杂规则不要硬塞进单个 Actor，按业务聚合拆分为多个状态机实体。

### 3.3 P1 规模化方向（先 3 节点参考部署，再灰度）

#### 7. IoT 设备管理与数字孪生

- **场景**：组 → 设备层级、设备注册去重、组内聚合、离线缓冲、能力 / 影子状态同步、定时采集。
- **为什么适合**：`ClusterSharding` 按 deviceId 定位实体，`ClusterSingleton` 管组级聚合，`reminders` 做周期采集，`DData` 同步影子与能力，`Edge` 处理设备长连接。
- **模块与示例**：`cluster/sharding`、`cluster/singleton`、`cluster/ddata`、`persistence/reminders`、`platform/edge`；`ex52_iot_devices`、`ex45_edge_twin`、`ex47_grain_reminder`。
- **MVP**：3 节点设备分片 + 重复注册拒绝 + 组内聚合 + 离线后 LWW 墓碑不复活。
- **验收**：设备在节点间唯一；重复注册被拒；组离线后聚合仍可收敛；定时采集只触发一次。
- **风险**：设备规模大时关注分片数与再平衡成本；边缘断连要配合 DurableStream 做缓冲。

#### 8. 电商购物车 / 订单 / 库存

- **场景**：购物车按用户 ID 唯一、库存不为负、下单幂等、支付超时取消、订单状态机、热点 SKU 不饿死。
- **为什么适合**：`Grains` / `ClusterSharding` 保证同一实体串行；`EventSourcedBehavior` 记录订单事件；`DurableStateStore` 去重表实现幂等；`fencing` 防止旧持有者写入。
- **模块与示例**：`cluster/grains`、`cluster/sharding`、`persistence`、`persistence/fencing`；`ex09_grains_cart`、`ex02_tenant_orders`、`ex10_fsm_order`、`ex40_at_least_once`。
- **MVP**：3 节点购物车 / 订单 + 幂等下单 + 超时取消 + fencing。
- **验收**：库存不为负；同一 opId 只生效一次；旧 token 被拒；节点宕机后实体迁移且状态不丢。
- **风险**：跨实体事务需用 Saga（见方向 12）而非分布式事务；热点实体需要拆分或加入本地缓冲。

#### 9. 金融账户与事件溯源

- **场景**：账户流水、余额、交易幂等、审计回放、故障后状态重建。
- **为什么适合**：事件溯源天然可审计、可回放；`journal_v2` 在 `kill -9` 后不丢事件；`fencing` 与租约防止双写；`CircuitBreaker` 隔离下游。
- **模块与示例**：`persistence`（事件溯源 / 快照 / 投影）、`cluster/fencing`；`best07_event_sourced_account`、`ex24_at_least_once`、`ex40_at_least_once`。
- **MVP**：单机账户事件溯源 + 快照 + 审计回放；进阶到分片 + fencing。
- **验收**：余额由事件重放一致；重复交易只记一次；崩溃恢复后序号连续无缺口；旧持有者写入被拒。
- **风险**：金融场景对一致性要求高，DData 只能做最终一致辅助数据；核心账务必须用事件溯源 + 单写者 / fencing。

#### 10. 事件骨干与持久发布订阅

- **场景**：业务事件统一写入日志，多个下游消费；离线消费者重连后按游标补齐；在线扇出与落日志并存。
- **为什么适合**：`DurableTopic` / `DistributedPubSub.withDurableLog` 提供离线重放与游标；`Projection` 提供断点续跑；`EventSourcedBehavior` 作为事件源。
- **模块与示例**：`persistence/durable_topic`、`cluster/pubsub`；`ex03_event_backbone`、`ex18_durable_pubsub`、`ex51_durable_pubsub`、`ex41_durable_subscriber`。
- **MVP**：单机事件骨干 + 两个消费者 + 离线补齐；进阶到跨节点持久订阅。
- **验收**：离线期间事件不丢；重启后不重复消费；游标可观测；在线与离线语义一致。
- **风险**：普通 `tell` / 在线扇出是至多一次，跨重启至少一次语义需业务幂等。

#### 11. CQRS / 读模型投影服务

- **场景**：写模型产生事件，读模型按 tag 投影成可查询视图；支持全量重建与增量续跑；多读模型互不影响。
- **为什么适合**：`Projection` 已实现「按 tag 取事件 + 偏移落盘 + 幂等 + rebuild」；配 `ReadJournal` 与 `DurableStateStore` 即可，不需要引入外部流平台。
- **模块与示例**：`persistence/projection`、`persistence/query`；`ex37_projection`、`ex44_agent_memory`、`ex13_projection_read_model`。
- **MVP**：单机写模型 + 一个投影读模型 + 全量重建 + 断点续跑。
- **验收**：重建两次结果一致；增量只消费新事件；按 (id, seq) 幂等；重开目录可续跑。
- **风险**：投影偏移存储与事件日志必须对节点可见；读模型重建期间要能承接查询（双写或切换）。

#### 12. 持久化工作流 / Saga 编排

- **场景**：多步骤长流程（审批、履约、Agent 任务）；每步可重试、可补偿；审批点崩溃后可续跑；定时提醒推进。
- **为什么适合**：`EventSourcedBehavior` 记录步骤状态，`thenRun` 在落盘后执行副作用，`reminders` 做超时推进，`SupervisedCall` 受监督执行步骤；这正是 `ex05` 与 `ex42` 验证过的组合。
- **模块与示例**：`persistence`、`persistence/reminders`、`platform/exec`、`platform/durable`；`ex05_durable_workflow`、`ex42_agent_swarm`、`ex47_grain_reminder`。
- **MVP**：单机三步流程 + 审批点崩溃续跑 + 副作用各一次 + 超时提醒。
- **验收**：审批点崩溃后从断点继续；每步副作用只执行一次（幂等键）；提醒只触发一次；trace 覆盖全流程。
- **风险**：补偿逻辑是业务职责，框架只保证步骤状态与重试；跨服务步骤要显式设计幂等与补偿。

#### 13. 分布式任务队列 / Worker 池

- **场景**：任务拆分、Worker 注册与摘除、任务分发与超时重排、本地 / 远端交替执行、外部进程接入。
- **为什么适合**：`Receptionist` 发现 Worker，`Routers` 做池化分发，`ClusterClient` 让集群外进程也能提交任务，`pubsub` 做任务广播。
- **模块与示例**：`core/typed/receptionist`、`patterns/routing`、`cluster/cluster_client`；`ex15_work_queue`、`ex53_distributed_workers`、`ex36_cluster_client`、`ex11_router_pool`。
- **MVP**：3 节点 Worker 池 + 超时重排 + 外部进程提交。
- **验收**：任务不重复执行（或重复可被 Worker 去重）；Worker 停止后自动摘除；外部进程不加入集群也能提交。
- **风险**：任务重排依赖超时判定，网络抖动可能造成重复投递，需 Worker 端幂等。

#### 14. 实时流处理与流式 API

- **场景**：SSE / WebSocket 流式输出、ETL 管道、慢消费者背压、扇出 / 合并 / 配对、跨节点流。
- **为什么适合**：`Source/Flow/Sink` 提供需求驱动背压，`GraphDSL` 提供 broadcast / partitionBy / balance / zip，`StreamRefs` 做跨节点信用背压，`EdgeRouter` 做 SSE 续读。
- **模块与示例**：`streams`、`cluster/streamref`、`platform/edge`；`ex12_streams_sse`、`ex46_live_lakehouse`、`ex59_graph_dsl`、`ex60_graph_balance_zip`、`ex61_stream_actor_fanout`、`ex27_streamref_pipeline`。
- **MVP**：单机有界队列 + 慢消费者背压 + SSE；进阶到跨节点 StreamRefs。
- **验收**：已生产 − 已消费不超过缓冲上界；慢订阅者被隔离或明确丢弃；取消能传播到上游。
- **风险**：不是完整图 DSL；复杂拓扑需用现有 junction 组合或回退到 Actor 编排。

#### 15. 边缘接入与断线续传

- **场景**：客户端长连接落在边缘节点，会话状态在集群任意节点；断线后凭令牌续传；按会话授权。
- **为什么适合**：`EdgeRouter` 把「连接」与「业务状态」分离，出站经 `DurableStream` 落盘，续传从 `lastAck + 1` 开始；`ScopedTokenCodec` 做按 actor 的路径授权。
- **模块与示例**：`platform/edge`、`platform/durable`、`platform/auth`；`ex45_edge_twin`、`ex65_auth_gateway`、`ex67_sleep_sessions`。
- **MVP**：单 Edge 节点 + SSE 续传 + 令牌授权；进阶多 Edge 节点共享流存储。
- **验收**：断线期间消息不丢；重连不重复；越权返回 403、过期 401；非 GET 405。
- **风险**：多 Edge 节点要求共享 `DurableStream` 存储；单连接有驻留上限，需客户端周期性重连。

#### 16. 多租户 SaaS 隔离与配额

- **场景**：租户级会话 / 实体隔离、按租户配额、越权访问拒绝、租户指标可观测。
- **为什么适合**：实体 ID 带租户前缀即可分片隔离；`ScopedToken` 做路径级授权；`RateLimiter` 做租户配额；`DDataKvStore` 存租户配置与计数；多租户示例已在 `ex02` 验证。
- **模块与示例**：`platform/auth`、`platform/limit`、`platform/kv`、`cluster`；`ex02_tenant_orders`、`ex65_auth_gateway`、`ex66_kv_ddata`。
- **MVP**：3 节点租户分片 + 配额 + 令牌隔离 + 指标带租户标签。
- **验收**：A 租户无法访问 B 租户路径；配额超限 429；租户数据在节点迁移后仍隔离。
- **风险**：租户数极大时要评估分片键设计与限流表容量（`RateLimiter` 有 `maxKeys` 上限）。

#### 17. 分布式定时任务 / 单例调度

- **场景**：全局唯一调度器（如每日对账、清理任务）、租约保护下的故障接管、周期提醒。
- **为什么适合**：`ClusterSingleton` 保证唯一实例，`FileLease` / `withLease` 防双主，`reminders` 做一次触发与重启后去重。
- **模块与示例**：`cluster/singleton`、`persistence/reminders`、`foundation/coordination`；`ex08_cluster_singleton_job`、`ex20_singleton_lease`、`ex47_grain_reminder`。
- **MVP**：3 节点单例调度 + 租约 + 宕机接管 + 提醒去重。
- **验收**：同一时刻只有一个实例执行；宕机后新实例接管；提醒重启后已确认的不再投递。
- **风险**：单例是集群级瓶颈，任务要短；长任务应拆分给 Worker（方向 13）。

#### 18. 共享配置 / 缓存 / 配额中心

- **场景**：节点间最终一致的配置、能力开关、配额计数、轻量共享缓存。
- **为什么适合**：`Replicator` 提供多种 CRDT，`DDataKvStore` 提供 LWWMap + PNCounter 门面，过半读在副本不足时明确失败，不返回旧值冒充成功。
- **模块与示例**：`cluster/ddata`、`platform/kv`；`ex04_edge_config`、`ex30_distributed_config`、`ex66_kv_ddata`。
- **MVP**：3 节点配置广播 + 计数 + 过半读失败语义。
- **验收**：离线写入在恢复后收敛；LWW 墓碑不复活；副本不足时读失败而非返回旧值。
- **风险**：只提供最终一致，不能当强一致锁或事务存储；强一致需求接外部 KV。

#### 19. 运维可观测性后台

- **场景**：统一 `/metrics`、集群状态 / 分片 / 单例视图、分布式追踪链路、告警规则。
- **为什么适合**：`MetricsExporter` 把运行时、集群、应用指标合成一次渲染；`attachClusterRoutes` 暴露集群视图；trace 上下文随消息传播；`AlertManager` 提供规则与通知渠道。
- **模块与示例**：`foundation/monitoring`、`cluster/monitoring`、`cluster/ops`；`ex32_distributed_trace`、`ex33_cluster_metrics`、`ex35_otlp_export`、`ex48_metrics_endpoint`、`ex50_trace_chain`。
- **MVP**：单机 `/metrics` + 管理端点 + OTLP JSON 导出；进阶到集群视图与告警。
- **验收**：运行时 / 集群 / 应用三段指标一次渲染无空行；集群视图为同步快照不阻塞；trace 跨 Actor 与跨节点保持同一 traceId。
- **风险**：管理端点要鉴权并限制在内网；指标名全局唯一，重名由接入方修正。

### 3.4 关于 P2 与分组说明

20 个方向按「最核心那条链」的整体就绪度分为两批：

- **P0（阶段 0）**：方向 1–6 与 20。核心链路为 A 级，有可运行示例，适合直接做样板。方向 20 编号靠后，是因为它更偏通用业务建模，但就绪度与契合度均为 A，因此与旗舰方向同批推进。
- **P1（阶段 2）**：方向 7–19。单个模块可能已是 A 级，但价值依赖集群语义（分片迁移、SBR、共享存储、跨节点游标），因此统一按 B 级灰度，先做 3 节点参考部署。

**当前没有只属于 C 级的应用方向**：7–19 的阻塞点不是「模块不存在」，而是「集群生产化未完成」，对应 §6 的缺口清单。因此 P2 暂不单列新方向，工作重心是把 P1 逐项推进到可承诺的成熟度。**明确不做**的方向见 §7。

---

## 4. 分阶段落地计划

> 节拍以仓库版本为准（`ROADMAP.md` §3）：1.3.x 收敛、1.4 HTTP 最小可用、1.5 性能与可靠远程、1.6 集群与生产化、2.0 API 冻结。应用计划不另立版本号，只绑定阶段目标。

### 阶段 0：样板与模板（1.3.x，即刻）

- **目标**：让开发者「照着改就能上线单机应用」。
- **交付物**：
  1. 5 个旗舰方向的**可运行参考应用**（方向 1–5、20），每个 = 可执行示例 + README + 部署说明 + 观测面板说明。
  2. 3 份模板：Agent 会话模板、事件溯源 + 投影模板、Edge + MCP 网关模板。
  3. 统一的 `docs/app/` 应用指南，覆盖：如何选组件、如何做幂等、如何配监督、如何接指标。
- **验收门槛**：模板应用在 `tools/ci.sh` 下自检通过；单机故障演练（kill -9 重启）恢复；文档中的每个公开类型通过 API 快照校验。
- **依赖缺口**：无硬缺口；需把 `agent-integration.md` 的路径固化为可运行模板。

**阶段 0 可执行 backlog**（建议按此顺序推进，每项完成即纳入门禁）：

| 任务 | 方向 | 产出 | 验收 |
|---|---|---|---|
| T0-1 Agent 会话模板 | 1 | 可执行 app + README + SSE + 磁盘恢复 | 消息不乱序；`kill -9` 后恢复；取消无残留 |
| T0-2 推理网关模板 | 3 | 配额、熔断、计费去重、`/metrics` | 429 带 `Retry-After`；熔断半开恢复；不重复计费 |
| T0-3 MCP 网关模板 | 4 | `tools/list` / `tools/call` + 鉴权 + 限流 | 错误码分层正确；401 / 403 / 429 正确 |
| T0-4 实时协作模板 | 5 | chat + party + Edge SSE 续传 | 断线续读不重不丢；非成员被拒 |
| T0-5 状态机业务模板 | 20 | FSM + reminder + 恢复 | 非法迁移被拒；提醒只触发一次 |
| T0-6 事件溯源 + 投影模板 | 11、12 | 写模型 + 投影 + rebuild | 重建幂等；断点续跑 |
| T0-7 应用指南 | 全部 | `docs/app/`：选型、幂等、监督、观测 | 每个公开类型经 API 快照校验 |
| T0-8 门禁接入 | 全部 | 模板纳入 `tools/ci.sh` 自检 | 全绿；无固定 `sleep` |

### 阶段 1：单机生产化（1.4）

- **目标**：单机应用可「受控生产」，明确容量与失败语义。
- **交付物**：
  1. 容量基线：消息吞吐、延迟分位、持久化写入、流背压，在空闲机复测并记录。
  2. 持久化运维手册：文件存储的跨进程约束、单写者、备份与恢复。
  3. 安全基线：MCP / Edge 默认要求鉴权与限流，公网部署清单。
  4. 方向 8、9、11、12 的单机参考实现。
- **验收门槛**：空闲机基准 ±3% 判定；`kill -9` 恢复用例全绿；无弃用警告；安全清单逐项勾选。
- **依赖缺口**：G1-6 类型化热路径性能验收、G2-5 原子观测快照的平台验收（见 `20261130.md`）。

### 阶段 2：集群灰度（1.5–1.6）

- **目标**：3 节点参考部署可灰度，故障可预测、可观测、可恢复。
- **交付物**：
  1. 标准 3 节点部署编排（非 K8s Operator，提供脚本与配置模板）。
  2. 故障演练套件：节点宕机、网络分区、脑裂、滚动升级、租约争抢（复用 `cluster_crash_demo.sh` / `cluster_chaos.sh`）。
  3. 方向 7、10、13、15、16、17 的集群参考实现，均带 SBR 配置。
  4. 运维手册：分片再平衡、单例接管、持久订阅游标、DData 收敛与读一致性。
- **验收门槛**：分区后少数派被 down、多数派接管；分片迁移后状态恢复；持久订阅离线补齐；管理端点可定位问题。
- **依赖缺口**：自动分片全量分配（可用 remember-entities + 事件溯源兜底）、Multi-DC（方向 15/16 跨机房时）。

### 阶段 3：平台化（2.0+）

- **目标**：对外承诺稳定 API 与可复制的平台能力。
- **交付物**：API 冻结与迁移工具；多 DC 预研；应用认证 / 兼容性套件；面向仓颉生态的 SDK 与示例集。
- **验收门槛**：API 快照冻结；跨版本滚动升级通过；应用兼容性矩阵发布。
- **依赖缺口**：Multi-DC 路由、自动分片分配、公开声明收敛（`20261130.md` G2-4）。

---

## 5. 横向支撑能力（所有方向共用）

任何方向落地，都需要这五项「非功能」先行，否则样板无法变成产品：

| 支撑 | 现状 | 落地动作 |
|---|---|---|
| 安全 | `ScopedTokenCodec`、`AuthGate`、`RateLimiter`、TLS 双向认证可用；公网需网关 | 模板默认开启鉴权与限流；给出反代 / 网关参考配置 |
| 可观测 | `MetricsExporter`、`Tracer`、OTLP JSON、`AlertManager`、管理端点 | 每个模板内置 `/metrics` 与 trace 传播；定义关键 SLI |
| 测试 | `BehaviorTestKit`、`TestProbe`、`ManualTime`、集群故障注入 | 模板提供「无 sleep」测试骨架与故障注入用例 |
| 部署 | 脚本化多进程集群、mTLS 测试证书 | 提供 3 节点部署模板；明确存储与端口约定 |
| 性能 | 可复现基准、历史记录 | 每个方向给出容量口径，引用时注明提交 / 硬件 / 编译选项 |

---

## 6. 应用驱动需要补齐的框架缺口

只列「会挡住应用落地」的缺口，按影响排序：

| 缺口 | 挡住哪些方向 | 现状 | 建议阶段 |
|---|---|---|---|
| Multi-DC / 跨机房路由 | 15、16、7 | 仅 DC 属性 + 就近路由（`ex56`） | 阶段 3 |
| 自动分片全量分配 | 7、8、9 | 手动覆盖可落盘（`ex49`），自动分配缺 | 阶段 2–3，先 remember-entities 兜底 |
| at-least-once 高层 API | 8、9、10、13 | 应用层去重表（`ex24`/`ex40`） | 阶段 1–2，先固化模板 |
| 完整 GraphDSL / BroadcastHub | 14 | 常用 junction 已够用 | 按需，不阻塞 |
| 强一致共享存储 | 9、16 | DData 最终一致；文件存储单写者 | 阶段 2，接外部 KV / 数据库 |
| 公开 API 收敛 | 全部对外方向 | 2.0 前不承诺 | 阶段 3 |

---

## 7. 不适用与反模式

**不要用 CActor 做的事**：

1. **硬实时 / 确定性延迟**：调度器与 JVM 类 GC 语义不保证微秒级确定性。
2. **CPU 密集型主负载**：Actor 是编排层，计算应下沉到专用线程池或外部服务，否则占满调度线程。
3. **无状态纯 CRUD**：用普通 HTTP 服务更简单，Actor 只会增加间接层。
4. **要求 Akka 线协议兼容**：明确不做，迁移是语义级。
5. **把 Actor 当数据库**：状态一致性、事务、查询能力仍由存储层负责；Actor 只管串行与生命周期。
6. **在 Actor 内做阻塞调用**：会拖住共享调度线程；用 `ctx.ask` + `pipeToSelf`，或 `SupervisedCall` 的 `ThreadPerTask`。
7. **用 DData 当强一致锁**：它只提供最终一致；锁与互斥用租约 / fencing。
8. **公网裸奔 MCP / Edge**：必须鉴权 + 限流 + 网关。

---

## 8. 度量与复盘

每个应用方向落地时，按同一套指标复盘，避免「跑通即成功」：

| 维度 | 指标 | 采集方式 |
|---|---|---|
| 正确性 | 消息乱序 / 丢失 / 重复计数 | trace + 业务断言 |
| 恢复 | 崩溃后恢复时长、恢复后状态一致性 | 故障演练脚本 |
| 性能 | 吞吐、P50/P99 延迟、背压触发率 | 基准 + `MetricsExporter` |
| 资源 | Actor 数、邮箱积压、线程占用 | 运行时指标 |
| 运维 | 告警数、管理端点可用性 | `AlertManager` + 管理端点 |
| 成本 | 节点数、存储增长、消息量 | 部署观测 |

复盘节奏：每个阶段结束做一次「方向 × 就绪度」重评分，更新本文表格；只有主路径生效且有测试覆盖的方向才升级就绪度。

---

## 9. 结论与下一步

1. **先做透五个旗舰方向**（1–5、20），它们全部是 A 级、全部有可运行示例，是 CActor 相对其他 Actor 框架的真正差异。
2. **把「样板」当成产品**：参考应用 + 模板 + 运维手册，比再加一个模块更能推动采用。
3. **集群方向统一按 B 级灰度**：3 节点参考部署、SBR、故障演练是准入门槛，不跳过。
4. **不追 Akka 的功能清单**：追它的应用版图与工程纪律，放弃线协议、全量 DSL、多语言绑定。
5. **下一步动作**：从阶段 0 开始，先交付方向 1、3、4 的三个模板（Agent 会话、推理网关、MCP 网关），它们复用同一套 `platform` 原语，投入产出比最高。

---

## 附：文档关系

| 文档 | 回答什么 |
|---|---|
| `docs/plan/20261117.md` | 46 条能力对标（唯一能力计分表） |
| `docs/plan/20261117-porting-akka-protoactor.md` | Akka / protoactor 示例逐条移植结论 |
| `docs/plan/20261130.md` | 生产可用性结论与上线前收敛计划 |
| `docs/agent-integration.md` | Agent 宿主如何接入 CActor 原语 |
| `ROADMAP.md` | 版本路线与明确不做清单 |
| **本文** | **应用选型（20 个方向）与分阶段落地计划** |
