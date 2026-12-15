# 🔄 CActor 迁移指南

## 📋 迁移概览

本指南帮助您从其他Actor系统或CActor早期版本迁移到CActor v1.2.0，提供详细的迁移步骤、兼容性说明和最佳实践。

## 🎯 支持的迁移路径

### 从其他Actor系统迁移
- **Akka (Scala/Java)** → CActor
- **Orleans (.NET)** → CActor  
- **Proto.Actor (Go)** → CActor
- **Actix (Rust)** → CActor

### CActor版本升级
- **CActor v1.0.x** → CActor v1.2.0
- **CActor v0.x** → CActor v1.2.0

## 🚀 从Akka迁移

### 1. 概念映射

| Akka概念 | CActor概念 | 说明 |
|---------|-----------|------|
| `ActorSystem` | `CActorSystem` | Actor系统管理 |
| `ActorRef` | `ActorRef` | Actor引用 |
| `Props` | `ActorProps` | Actor属性配置 |
| `Actor` | `Actor` | Actor基类 |
| `UntypedActor` | `Actor` | 非类型化Actor |
| `TypedActor` | `TypedActor` | 类型化Actor |
| `Supervisor` | `SupervisorActor` | 监督者Actor |
| `Router` | `RouterActor` | 路由Actor |

### 2. 代码迁移示例

#### Akka代码 (Scala)
```scala
// Akka Actor定义
class UserActor extends Actor {
  def receive = {
    case CreateUser(name, email) =>
      // 处理创建用户
      sender() ! UserCreated(UUID.randomUUID().toString)
    case GetUser(id) =>
      // 处理获取用户
      sender() ! UserInfo(id, "John", "john@example.com")
  }
}

// 创建Actor系统
val system = ActorSystem("UserSystem")
val userActor = system.actorOf(Props[UserActor], "user-actor")

// 发送消息
userActor ! CreateUser("John", "john@example.com")
```

#### CActor代码 (仓颉)
```cangjie
// CActor Actor定义
class UserActor <: Actor {
    public func receive(message: Message, context: ActorContext): MessageResult {
        match (message) {
            case createUser: CreateUserMessage =>
                // 处理创建用户
                let userId = UUID.randomUUID().toString()
                context.sender.tell(UserCreatedMessage(userId))
                MessageResult.Handled
                
            case getUser: GetUserMessage =>
                // 处理获取用户
                let userInfo = UserInfoMessage(getUser.id, "John", "john@example.com")
                context.sender.tell(userInfo)
                MessageResult.Handled
                
            case _ =>
                MessageResult.Unhandled
        }
    }
}

// 创建Actor系统
let system = CActor.system("UserSystem")
let userActor = system.actorOf(UserActor.props(), "user-actor")

// 发送消息
userActor.tell(CreateUserMessage("John", "john@example.com"))
```

### 3. 配置迁移

#### Akka配置 (application.conf)
```hocon
akka {
  actor {
    provider = "cluster"
    default-dispatcher {
      type = Dispatcher
      executor = "thread-pool-executor"
      thread-pool-executor {
        fixed-pool-size = 16
      }
    }
  }
  
  cluster {
    seed-nodes = [
      "akka://ClusterSystem@127.0.0.1:2551",
      "akka://ClusterSystem@127.0.0.1:2552"
    ]
  }
}
```

#### CActor配置 (cactor.conf)
```hocon
cactor {
  system {
    name = "ClusterSystem"
    provider = "cluster"
  }
  
  dispatcher {
    default {
      type = "thread-pool"
      threads = 16
      throughput = 5
    }
  }
  
  cluster {
    enabled = true
    seeds = [
      "127.0.0.1:2551",
      "127.0.0.1:2552"
    ]
  }
}
```

## 🔄 从Orleans迁移

### 1. 概念映射

| Orleans概念 | CActor概念 | 说明 |
|------------|-----------|------|
| `Grain` | `Actor` | 基本计算单元 |
| `GrainInterface` | `ActorInterface` | Actor接口定义 |
| `Silo` | `ActorSystem` | 运行时主机 |
| `Cluster` | `Cluster` | 集群管理 |
| `Persistence` | `PersistentActor` | 状态持久化 |

### 2. 代码迁移示例

#### Orleans代码 (C#)
```csharp
// Orleans Grain接口
public interface IUserGrain : IGrainWithStringKey
{
    Task<string> CreateUser(string name, string email);
    Task<UserInfo> GetUser();
}

// Orleans Grain实现
public class UserGrain : Grain, IUserGrain
{
    private UserState _state = new UserState();
    
    public async Task<string> CreateUser(string name, string email)
    {
        _state.Name = name;
        _state.Email = email;
        await WriteStateAsync();
        return this.GetPrimaryKeyString();
    }
    
    public Task<UserInfo> GetUser()
    {
        return Task.FromResult(new UserInfo(_state.Name, _state.Email));
    }
}
```

#### CActor代码 (仓颉)
```cangjie
// CActor接口定义
public interface UserActorInterface {
    public func createUser(name: String, email: String): Future<String>
    public func getUser(): Future<UserInfo>
}

// CActor实现
class UserActor <: PersistentActor, UserActorInterface {
    private var state: UserState = UserState()
    
    public func createUser(name: String, email: String): Future<String> {
        state.name = name
        state.email = email
        
        let event = UserCreatedEvent(name, email)
        return persist(event).map { _ =>
            self.path.name
        }
    }
    
    public func getUser(): Future<UserInfo> {
        return Future.successful(UserInfo(state.name, state.email))
    }
    
    public func receiveCommand(message: Message, context: ActorContext): MessageResult {
        match (message) {
            case create: CreateUserCommand =>
                createUser(create.name, create.email).pipeTo(context.sender)
                MessageResult.Handled
            case get: GetUserCommand =>
                getUser().pipeTo(context.sender)
                MessageResult.Handled
        }
    }
}
```

## 📈 CActor版本升级

### 从v1.0.x升级到v1.2.0

#### 1. 重大变更

```cangjie
// v1.0.x 旧API
let system = CActorSystem.create("MySystem")
let actor = system.spawn(MyActor(), "my-actor")

// v1.2.0 新API
let system = CActor.system("MySystem")
let actor = system.actorOf(MyActor.props(), "my-actor")
```

#### 2. 配置变更

```hocon
# v1.0.x 配置
cactor {
  runtime {
    threads = 8
    mailbox-size = 1000
  }
}

# v1.2.0 配置
cactor {
  system {
    threads = 8
  }
  mailbox {
    capacity = 1000
  }
}
```

#### 3. 消息处理变更

```cangjie
// v1.0.x 消息处理
public func onMessage(message: Message): Unit {
    match (message) {
        case msg: MyMessage => handleMessage(msg)
    }
}

// v1.2.0 消息处理
public func receive(message: Message, context: ActorContext): MessageResult {
    match (message) {
        case msg: MyMessage => 
            handleMessage(msg)
            MessageResult.Handled
        case _ => MessageResult.Unhandled
    }
}
```

## 🧭 1.3.0 门面收敛（G1-5）

CActor 1.3.0 收敛了 `ActorSystem` 的公开入口：**一个推荐入口，其余入口只做兼容保留**，不做破坏性删除。
新代码一律从下面这个入口开始。

### 唯一推荐入口

```cangjie
import cactor.api.{CActorSystemFactory}

main() {
    // 经典 + 类型化共用同一个系统；需要配置时传 ActorSystemSettings
    let system = CActorSystemFactory.create("my-system")

    // 经典 Actor
    let worker = system.actorOf({ => MyClassicActor() }, "worker")

    // 类型化 Actor（推荐）
    let assistant = system.typedActorOf<Cmd>(myBehavior, "assistant")

    // 需要类型化系统视图（ask / receptionist / findActor）时
    let typedSystem = system.typed()

    system.terminate()
}
```

### 旧入口 → 推荐入口对照表

| 旧入口（兼容保留） | 所在包 | 推荐入口 | 说明 |
|---|---|---|---|
| `cactor_core.system.ActorSystem`（接口） | `cactor_core.system` | `cactor.api.CActorSystemFactory.create(...)` → `CActorSystem` | core 层抽象，只供上层组件以接口依赖；应用不要直接实现/构造 |
| `cactor_core.typed.TypedActorSystem`（接口） | `cactor_core.typed` | `CActorSystem.typed()`（或直接在 `CActorSystem` 上 `typedActorOf`） | 类型化系统由推荐入口共享同一运行时 |
| `cactor_core.actor.ActorSystemView`（接口） | `cactor_core.actor` | Actor 内 `context.system()` | 只用于 Actor 内部访问系统能力，不是创建入口 |
| `cactor_runtime.RuntimeActorSystem`（实现类） | `cactor_runtime` | `CActorSystemFactory.create(...)` | 运行时实现，应用代码不要直接 `RuntimeActorSystem(...)` |
| `cactor_runtime.typed.TypedActorSystemImpl`（实现类） | `cactor_runtime.typed` | `CActorSystem.typed()` | 同上 |
| `cactor.api.CActorSystem(name)` 直接构造 | `cactor.api` | `CActorSystemFactory.create(name)` | 直接构造缺少统一设置入口，除测试/框架内部外不要用 |
| `cactor.api.public.CActorFactory.createSystem(...)` | `cactor.api.public` | `CActorSystemFactory.create(...)` | 早期工厂，只返回 `ActorSystem` 接口，无类型化入口 |
| `cactor.api.public.CActorSystemBuilder().build()` | `cactor.api.public` | `CActorSystemFactory.create(settings)`（不可变 `ActorSystemSettings`） | 构建器的 `withDispatcher/withMailbox` 已 @Deprecated |

### 迁移示例：构建器 → 不可变设置

```cangjie
// 旧写法（兼容保留）
let old = CActorSystemBuilder().withName("svc").build()

// 新写法：用 ActorSystemSettings 一次性表达
let settings = ActorSystemSettings("svc")
    .withDispatcherMode(DispatcherMode.Affinity)
    .withMaxActors(100_000)
let system = CActorSystemFactory.create(settings)
```

> 说明：`CActorSystemBuilder.withDispatcher` / `withMailbox` 自 1.2.0 起 @Deprecated（系统级名称未接入运行时），
> 计划 2.0.0 移除；请把调度器/邮箱配置放到 `Props` 上。

### 相关迁移

- **经典 ask**：`cactor_patterns.ask.Ask` / `AskPatternManager` / `AskReplyActor` → `cactor_core.dsl.AskInbox.ask(target, message).get(timeout)`
  （目标照常 `context.reply(...)`，无需解包 `AskMessage`）；类型化用 `TypedAsk.ask` / `ctx.ask`。
- **持久化**：`EnhancedEventStore` / `PersistentActor` / CQRS 三套 → `EventSourcedActor + EventStore`（`append / replay / deleteTo`）。
- **配置**：`foundation.config.UnifiedConfigManager` / `GlobalConfigManager` / `ConfigHotReloadManager` → `foundation.config.LayeredConfig`。
- **序列化**：`EnhancedSerializer` / `EnhancedSerializationManager` → `foundation.serialization.SerializationManager` / `Serializer<T>`。
- **状态机**：`cactor_xstate` 已冻结（不提供分布式能力），新代码用 `@StateMachine` 宏。

## 🛠️ 迁移工具

### 1. 代码转换工具

```bash
# CActor迁移工具
cjpm install cactor-migration-tool

# 从Akka迁移
cactor-migrate --from akka --source src/main/scala --target src/main/cangjie

# 从Orleans迁移  
cactor-migrate --from orleans --source src --target src/main/cangjie

# CActor版本升级
cactor-migrate --from cactor-1.0 --source src --target src-v1.2
```

### 2. 配置转换工具

```bash
# 配置文件转换
cactor-config-migrate --from akka.conf --to cactor.conf
cactor-config-migrate --from orleans.json --to cactor.conf
```

## 📋 迁移检查清单

### 迁移前准备

- [ ] **备份现有代码和配置**
- [ ] **分析依赖关系**
- [ ] **制定迁移计划**
- [ ] **准备测试环境**
- [ ] **培训开发团队**

### 代码迁移

- [ ] **Actor类迁移**
- [ ] **消息类型迁移**
- [ ] **配置文件迁移**
- [ ] **测试代码迁移**
- [ ] **构建脚本更新**

### 功能验证

- [ ] **单元测试通过**
- [ ] **集成测试通过**
- [ ] **性能测试通过**
- [ ] **功能完整性验证**
- [ ] **错误处理验证**

### 部署验证

- [ ] **开发环境部署**
- [ ] **测试环境部署**
- [ ] **预生产环境部署**
- [ ] **生产环境部署**
- [ ] **监控和告警配置**

## 🔧 迁移最佳实践

### 1. 渐进式迁移

```cangjie
// 阶段1: 创建适配器层
class AkkaCompatibilityActor <: Actor {
    private let legacyActor: LegacyActor
    
    public func receive(message: Message, context: ActorContext): MessageResult {
        // 将CActor消息转换为遗留格式
        let legacyMessage = convertToCActorMessage(message)
        let result = legacyActor.process(legacyMessage)
        
        // 将结果转换回CActor格式
        let response = convertFromLegacyResult(result)
        context.sender.tell(response)
        
        MessageResult.Handled
    }
}

// 阶段2: 逐步替换核心组件
// 阶段3: 移除适配器层
```

### 2. 数据迁移策略

```cangjie
// 数据格式兼容
class DataMigrationActor <: PersistentActor {
    public func receiveRecover(event: Event): Unit {
        match (event) {
            case legacy: LegacyEvent =>
                // 升级旧格式事件
                let newEvent = upgradeLegacyEvent(legacy)
                updateState(newEvent)
            case current: CurrentEvent =>
                updateState(current)
        }
    }
    
    private func upgradeLegacyEvent(legacy: LegacyEvent): CurrentEvent {
        // 实现数据格式升级逻辑
        return CurrentEvent(
            id: legacy.id,
            data: migrateData(legacy.data),
            version: 2
        )
    }
}
```

### 3. 性能对比验证

```cangjie
// 性能基准测试
class MigrationBenchmark {
    public func comparePerformance(): BenchmarkResult {
        let legacyResult = benchmarkLegacySystem()
        let cactorResult = benchmarkCActorSystem()
        
        return BenchmarkResult(
            legacy: legacyResult,
            cactor: cactorResult,
            improvement: calculateImprovement(legacyResult, cactorResult)
        )
    }
    
    private func benchmarkCActorSystem(): PerformanceMetrics {
        let system = CActor.system("BenchmarkSystem")
        let startTime = System.currentTimeMillis()
        
        // 执行性能测试
        runPerformanceTest(system)
        
        let endTime = System.currentTimeMillis()
        return PerformanceMetrics(
            duration: endTime - startTime,
            throughput: calculateThroughput(),
            latency: calculateLatency()
        )
    }
}
```

## 📞 迁移支持

### 社区支持
- **迁移指南**: [详细文档](MIGRATION.md)
- **GitHub讨论**: [迁移问题讨论](https://github.com/your-repo/cactor/discussions)
- **示例项目**: [迁移示例](https://github.com/your-repo/cactor-migration-examples)

### 专业服务
- **迁移咨询**: 专业的迁移规划和实施
- **代码审查**: 迁移代码质量保证
- **性能优化**: 迁移后性能调优
- **培训服务**: 团队技能提升

## 🎯 迁移成功案例

### 案例1: 电商平台迁移
- **原系统**: Akka (Scala)
- **迁移规模**: 500+ Actors
- **迁移时间**: 3个月
- **性能提升**: 40%吞吐量提升
- **成本节省**: 30%运维成本降低

### 案例2: 金融系统迁移
- **原系统**: Orleans (C#)
- **迁移规模**: 1000+ Grains
- **迁移时间**: 6个月
- **性能提升**: 60%延迟降低
- **可靠性**: 99.99%可用性

---

**CActor v1.2.0 - 平滑迁移，无缝升级！** 🔄

*最后更新: 2025年7月3日*

## Upgrade and Rollback Runbook (W20 / plan section 12)

### Compatibility matrix

| Key | Value | Constraint |
|---|---|---|
| `cactor.sharding.hash` | `2` | fixed-version hash; no mixed-version sharding |
| `cactor.sharding.protocol` | `2` | shard handoff protocol |
| `cactor.cluster.gossip` | `2` | membership encoding |
| `cactor.ddata.protocol` | `3` | ddata value encoding (v3 validates address + boot UID) |

`cactor_cluster.membership.joinIncompatibility` requires an exact key/value match: older nodes without
a compatibility record or any mismatch are rejected. `python3 tools/ddata_upgrade.py` exercises the
v2/v3 stop-the-world upgrade and bidirectional rejection. The matrix is re-checked automatically by
the `compat` stage of `tools/w20_release_acceptance.py`.

### Upgrade procedure (stop, upgrade all nodes)

1. Freeze writes and stop all old-version nodes; confirm no old holder is still writing.
2. Back up data directories (event journals, snapshots, run `CommitStore`, durable streams, artifacts,
   ownership directory) to an **isolated copy**.
3. Run the release gate: `source tools/env.sh && tools/ci.sh`, `python3 tools/api_snapshot.py`,
   `python3 tools/check_module_deps.py`, `bash tools/negative_tests.sh`,
   `tools/cluster_parallel_soak.sh 2 8`.
4. Start new nodes with the same compatibility matrix; mixed versions are rejected by `joinIncompatibility`.
5. Re-verify recovery/upgrade/rollback in an isolated directory with `python3 tools/w20_release_acceptance.py`.
6. Re-open writes and watch `cactor_ops` metrics and health reports.

### Data migration (isolated restore)

```bash
source tools/env.sh
./target/release/bin/cactor_examples.w20_recovery export <srcDir> /tmp/cactor-migration.w07
./target/release/bin/cactor_examples.w20_recovery check-manifest /tmp/cactor-migration.w07
./target/release/bin/cactor_examples.w20_recovery import /tmp/cactor-migration.w07 <newDir>
./target/release/bin/cactor_examples.w20_recovery verify-events <newDir>
```

Export requires a complete 1..N history (source journals compacted with `deleteTo` are rejected).
Import refuses non-empty target streams; `importAll` is not atomic across events/snapshots/ddata, so
discard and recreate the isolated directory on failure.

### Rollback runbook

- **Failure before cutover**: discard the isolated target directory; old version and old data keep serving.
- **Rollback after cutover**: stop new writes -> restore the pre-upgrade isolated backup ->
  `cactor_examples.w20_recovery verify <dir>` (check `STATE`: event count, `eventDigest`, snapshot seq,
  run state/cost invariant, stream offset, object digest) matches the backup point -> start old version
  and re-check the compatibility matrix.
- **Never** overwrite new commits with an old snapshot; if irreversible writes occurred, freeze writes and
  forward-fix or back-project new writes into the old format and verify in an isolated environment first.
- The recovery drill and pass criteria are in `docs/DEPLOYMENT.md` "Production Data Recovery Drill (W20)".

