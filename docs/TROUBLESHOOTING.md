# 🔧 CActor 故障排除指南

## 📋 故障排除概览

本指南帮助您快速诊断和解决CActor应用中的常见问题，包括性能问题、集群问题、内存问题等。

## 🚨 常见问题分类

### 🏃 性能问题
- 消息处理延迟高
- 吞吐量下降
- CPU使用率异常
- 内存使用过高

### 🌐 集群问题
- 节点无法加入集群
- 分片重平衡失败
- 网络分区恢复
- 集群脑裂

### 💾 持久化问题
- 事件存储失败
- 快照恢复错误
- 数据一致性问题

### 🔄 状态机问题
- 状态转换失败
- 死锁检测
- 状态不一致

## 🔍 诊断工具

### 内置诊断命令

```bash
# 系统状态检查
cjpm run --name cactor.tools.system_status

# 性能分析
cjpm run --name cactor.tools.performance_analyzer

# 内存分析
cjpm run --name cactor.tools.memory_analyzer

# 集群状态检查
cjpm run --name cactor.tools.cluster_status
```

### 日志分析

```bash
# 启用详细日志
export CACTOR_LOG_LEVEL=DEBUG

# 查看实时日志
tail -f logs/cactor.log

# 过滤错误日志
grep "ERROR\|WARN" logs/cactor.log

# 分析性能日志
grep "PERF" logs/cactor.log | tail -100
```

### 监控端点

```bash
# 健康检查
curl http://localhost:8080/health

# 系统指标
curl http://localhost:8080/metrics

# Actor统计
curl http://localhost:8080/actors/stats

# 集群状态（需要先 attachClusterRoutes，见下）
curl http://localhost:8080/cluster/status
```

`/cluster/status` 与 `/cluster/shards` 不是内置端点：门面不认识集群类型，由集群模块注入：

```cangjie
import cactor_cluster.ops.attachClusterRoutes
attachClusterRoutes(mgmt, cluster, sharding: Some(carts))   // 不传 sharding 时只挂 /cluster/status
```

没挂就访问会得到 404。两个端点只读本节点快照，不向其他节点发消息：节点卡住时它们照样能返回，但内容反映的是本节点的知识。

## 🏃 性能问题排除

### 问题1: 消息处理延迟高

**症状**:
- P99延迟 > 10ms
- 消息队列积压
- 响应时间不稳定

**诊断步骤**:

```bash
# 1. 检查系统负载
top
htop

# 2. 检查Actor邮箱状态
curl http://localhost:8080/actors/mailbox-stats

# 3. 分析消息处理时间
grep "message-processing-time" logs/cactor.log | tail -50
```

**解决方案**:

```cangjie
// 1. 优化消息处理逻辑
public func receive(message: Message, context: ActorContext): MessageResult {
    // 避免阻塞操作
    match (message) {
        case heavyTask: HeavyTaskMessage =>
            // 异步处理重任务
            context.scheduleAsync { processHeavyTask(heavyTask) }
            MessageResult.Handled
        case _ =>
            // 快速处理轻量消息
            processLightMessage(message)
    }
}

// 2. 调整邮箱配置
let config = CActorRuntimeConfig.createProduction()
    .withMailboxCapacity(1000)  // 减少邮箱容量
    .withBatchSize(50)          // 调整批处理大小
```

### 问题2: 吞吐量下降

**症状**:
- 消息处理速率 < 预期
- CPU使用率低
- 线程池利用率不足

**诊断步骤**:

```bash
# 1. 检查线程池状态
curl http://localhost:8080/threads/stats

# 2. 分析消息分发
curl http://localhost:8080/dispatchers/stats

# 3. 检查GC情况
jstat -gc <pid> 1s 10  # 如果使用JVM
```

**解决方案**:

```cangjie
// 1. 增加工作线程
let config = CActorRuntimeConfig.createProduction()
    .withDispatcherThreads(16)  // 增加线程数

// 2. 优化调度策略
let config = config.withSchedulingStrategy(
    SchedulingStrategy.WorkStealing  // 使用工作窃取
)

// 3. 启用批量处理
let config = config.withBatchProcessing(true)
    .withBatchSize(100)
```

### 问题3: 内存使用过高

**症状**:
- 内存使用持续增长
- 频繁GC
- OutOfMemory错误

**诊断步骤**:

```bash
# 1. 检查内存使用
free -h
ps aux | grep cactor

# 2. 分析内存分配
curl http://localhost:8080/memory/stats

# 3. 检查Actor数量
curl http://localhost:8080/actors/count
```

**解决方案**:

```cangjie
// 1. 实现Actor生命周期管理
public func postStop(): Unit {
    // 清理资源
    cleanupResources()
    releaseMemory()
}

// 2. 使用对象池
let messagePool = ObjectPool<Message>(
    factory: { => Message() },
    maxSize: 1000
)

// 3. 配置内存限制
let config = CActorRuntimeConfig.createProduction()
    .withMaxActors(100000)      // 限制Actor数量
    .withMemoryThreshold(0.8)   // 内存阈值
```

## 🌐 集群问题排除

### 问题1: 节点无法加入集群

**症状**:
- 新节点启动后无法发现其他节点
- 集群成员列表不更新
- 网络连接超时

**诊断步骤**:

```bash
# 1. 检查网络连接
telnet <seed-node-ip> 2551

# 2. 检查集群配置
cat config/cluster.conf

# 3. 查看集群日志
grep "cluster" logs/cactor.log
```

**解决方案**:

```bash
# 1. 验证网络配置
# 确保防火墙开放端口
sudo ufw allow 2551

# 2. 检查种子节点配置
cactor {
  cluster {
    seeds = [
      "192.168.1.10:2551",  # 使用正确的IP
      "192.168.1.11:2551"
    ]
  }
}

# 3. 重启集群服务
sudo systemctl restart cactor-cluster
```

### 问题2: 分片重平衡失败

**症状**:
- 分片分布不均
- 某些分片无响应
- 重平衡过程卡住

**诊断步骤**:

```bash
# 1. 检查分片状态（需 attachClusterRoutes 注入）
curl http://localhost:8080/cluster/shards

# 2. 查看分片归属与负载（管理端点）
curl http://localhost:8080/cluster/shards

# 3. 分析再平衡日志（领导者每 2 s 评估一次，不平衡超过 1.5 倍且差>5 才搬迁，冷却 3 s）
grep "ShardRebalance" logs/cactor.log
```

**解决方案**:

```cangjie
// 1. 立刻触发一次再平衡评估（由领导者执行；无 Leader 时无效）
sharding.rebalance()

// 2. 手动把某个分片迁到指定节点（会广播给全部成员）
sharding.rebalanceShard(shardId, targetAddress)

// 3. 查看各分片负载，判断是否真的不均衡
let (hosted, acquired, _) = sharding.shardStats()
let loads = sharding.busiestShards(5)
```

## 💾 持久化问题排除

### 问题1: 事件存储失败

**症状**:
- 事件无法写入存储
- 持久化Actor重启失败
- 数据丢失

**诊断步骤**:

```bash
# 1. 检查存储状态
ls -la data/events/
df -h  # 检查磁盘空间

# 2. 查看持久化日志
grep "persistence" logs/cactor.log

# 3. 验证存储权限
ls -la data/
```

**解决方案**:

```cangjie
// 1. 实现错误处理
public func onPersistFailure(cause: Exception, event: Event, seqNr: Int64): Unit {
    println("持久化失败: ${cause.message}")
    // 实现重试逻辑
    scheduleRetry(event, seqNr)
}

// 2. 配置存储后端
let persistenceConfig = PersistenceConfig.create()
    .withStorageBackend(StorageBackend.File)
    .withRetryPolicy(RetryPolicy.exponentialBackoff(3))
```

## 🔄 状态机问题排除

### 问题1: 状态转换失败

**症状**:
- 状态机卡在某个状态
- 转换条件不满足
- 事件处理异常

**诊断步骤**:

```bash
# 1. 检查状态机状态
curl http://localhost:8080/xstate/status

# 2. 查看转换日志
grep "state-transition" logs/cactor.log

# 3. 分析事件处理
curl http://localhost:8080/xstate/events
```

**解决方案**:

```cangjie
// 1. 添加状态转换日志
public func onStateTransition(from: State, to: State, event: Event): Unit {
    println("状态转换: ${from} -> ${to}, 事件: ${event}")
}

// 2. 实现错误恢复
public func onTransitionFailure(state: State, event: Event, error: Exception): Unit {
    println("转换失败: ${error.message}")
    // 回退到安全状态
    transitionTo(SafeState())
}
```

## 🛠️ 调试技巧

### 启用调试模式

```bash
# 1. 设置调试级别
export CACTOR_LOG_LEVEL=DEBUG
export CACTOR_DEBUG_MODE=true

# 2. 启用性能分析
export CACTOR_PROFILE=true

# 3. 启用内存跟踪
export CACTOR_MEMORY_TRACKING=true
```

### 使用调试工具

```cangjie
// 1. Actor状态检查
public func debugState(): String {
    return "Actor状态: ${currentState}, 消息队列: ${mailboxSize}"
}

// 2. 性能计时
let startTime = System.currentTimeMillis()
processMessage(message)
let duration = System.currentTimeMillis() - startTime
println("消息处理时间: ${duration}ms")

// 3. 内存使用监控
let memoryBefore = Runtime.getRuntime().totalMemory()
performOperation()
let memoryAfter = Runtime.getRuntime().totalMemory()
println("内存使用变化: ${memoryAfter - memoryBefore} bytes")
```

## 📞 获取帮助

### 社区支持
- **GitHub Issues**: [报告问题](https://github.com/your-repo/cactor/issues)
- **GitHub Discussions**: [技术讨论](https://github.com/your-repo/cactor/discussions)
- **文档**: [完整文档](index.md)

### 专业支持
- **企业支持**: 联系维护团队
- **培训服务**: 技术培训和咨询
- **定制开发**: 功能定制和优化

## 📋 故障报告模板

当遇到问题时，请提供以下信息：

```
### 环境信息
- CActor版本: v1.2.0
- 仓颉版本: 1.2.0
- 操作系统: Ubuntu 20.04
- 硬件配置: 8核CPU, 16GB RAM

### 问题描述
[详细描述问题现象]

### 复现步骤
1. [步骤1]
2. [步骤2]
3. [步骤3]

### 预期行为
[描述预期的正确行为]

### 实际行为
[描述实际发生的行为]

### 日志信息
```
[粘贴相关日志]
```

### 配置信息
```
[粘贴相关配置]
```
```

---

**CActor v1.2.0 - 快速诊断，高效解决！** 🔧

*最后更新: 2025年7月3日*

## 验证故障注入（E62）

`attachFaultInjectionRoutes(mgmt, transport)` 挂上 `/cluster/blackhole?addr=host:port`、`/cluster/heal[?addr=]`、`/cluster/faults`。
`tools/cluster_chaos.sh` 用 3 个真进程把整条链路跑一遍：黑洞 node0 -> node2 后，**node2 会先把 node0 判为不可达**（单向黑洞只让收不到心跳的一端报警），
`droppedCount` 增长；`heal` 之后三节点重新收敛。排障时同样可以先 `curl /cluster/status` 看 `unreachable`，再决定要不要注入。

## Capacity Boundary and Known Limitations (W20 sign-off)

### Verified boundary (reproducible on this host)

| Area | Status | Evidence |
|---|---|---|
| Single-node features | W01–W16 accepted; W17 ops primitives landed (not counted) | `docs/plan/20261212.md`, `docs/plan/20261213.md` |
| Recovery / upgrade-rollback | isolated-process drill passes | `tools/w20_release_acceptance.py` |
| Small cluster soak | 2 rounds x 8 parallel, 344/344 pass, 0 crashes | `tools/cluster_parallel_soak.sh 2 8` |
| Local message throughput | smoke number only (not a guarantee) | capacity report in `tools/w20_release_acceptance.py` |
| Single-node actor scale | 50,000-actor scale test (reference) | `cactor_examples.scale_test` |

### Unverified / explicitly not claimed scale

- **S1** (1,000 R / 10,000 E): not verified; control traffic <=2 KiB/s, RSS and 24h steady state untested.
- **S2** (10,000 R / 100,000 E, 10 domains): not verified; cross-domain p99 untested.
- **S3** (100,000 R / 1,000,000 E, 3 regions, 72h): **not verified**; W17 delivers primitives and manifests only.
- **S4** (1,000,000 R / 10,000,000 E): not verified.
- **S5** (10,000,000 R): not verified; no capacity evidence for 10M independent runtimes in this repository.

No unverified scale may be claimed via smaller runs or simulated connections; if capacity is insufficient,
stop at the verified level and disclose the limit.

### Known limitations and sign-off notes

1. **Storage / file backends**: cross-process `FileEventStore` writers need `crossProcessLock: true`;
   `FileCommitStore` journals are rewritten atomically per commit (O(n^2)); `FileOwnershipDirectory` is not
   cross-process; `FileToolPort` external effect and receipt write are not atomic; `FileArtifactStore` has no
   cross-process lock and pins are in-process leases; `DurableStreamRegistry.delete` passes the current revision.
2. **Network / security protocols**: `mux-stream` is a self-developed protocol, not QUIC-compatible; federation
   directory/gateway/relay use plaintext self-developed text protocols with shared-secret HMAC tokens and no
   consensus; TLS peer-subject checks have no OCSP/CRL online revocation.
3. **Agent boundary**: no LLM client/model routing/prompts/tool schema registry/long-term memory/vector index;
   `AgentPlan` was removed; `cactor_adapters` MCP client is local-transport + JSON-RPC mapping, A2A is a thin
   data mapping; `cactor_tasks` is a local single-process executor without Ray/GPU/distributed object storage.
4. **Ops primitives**: `cactor_ops` exports text metrics and scaling advice only (no scraper, alerting, long-term
   storage or cloud autoscaling backend); traces are bounded in-process sampling without an external backend;
   release manifest is local verification only (no upload/signing).
5. **Domain semantics**: ddata `WriteMajority` counts local peers (an isolated node sees 1/1); partition replica
   sets must judge quorum against the fixed target set (W11 tests); pruning drops version vectors—cleanup before merge.
6. **Fail explicitly**: torn journals, tampered manifests, incompatible compatibility keys, stale-epoch writes and
   exhausted quotas fail with a reason; run recovery drills on a copy first and keep `STATE`/`STATE-EVENTS` logs and exit codes.

