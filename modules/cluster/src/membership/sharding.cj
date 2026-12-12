/*
 * CActor Cluster - 集群分片（对标 Akka Cluster Sharding 的消息路由、按需创建实体、移交与再平衡）
 *
 * - 实体 ID → 分片：FNV-1a(实体 ID) 经 fmix64 混合后 mod 分片数（与进程无关的稳定哈希，不能用 String.hashCode）。
 * - 分片 → 节点：在本节点看到的全部 Up 成员上做最高随机权重（rendezvous）哈希，成员变化时只有约 1/n 的分片移动。
 *   算法版本（SHARDING_HASH_VERSION）在加入集群时比对，版本不同的节点被拒绝加入（E42，见 membership.cj）。
 * - 单活（E13′）：节点只在征得其他每个可能托管该分片的成员（Up / Leaving / Exiting）确认"已停止该分片"之后
 *   才托管它（BEGIN → 对方停止实体、全部终止 → STOPPED → 本节点创建实体）。视图不一致只影响可用性，不会双活；
 *   因此路由不需要等成员视图收敛：只有"拥有者不可达"或"正在获取"的分片缓冲消息，其他分片照常投递。
 * - 每个节点一个 Region（暴露为 "sharding-<类型名>"）：本节点托管的分片中的实体按需创建为子 Actor；
 *   其他分片的消息转发给拥有者的 Region。实体状态如需在移交后保留，请结合持久化（事件溯源）使用。
 * - 投递是至多一次；同一发送方发给同一实体的消息在没有移交时保持顺序（缓冲按分片保持顺序）。
 *   节点离开集群、缓冲区满时丢弃的消息交给死信（CActorSystem.publishDeadLetter）。
 * - 钝化（ShardingSettings.passivateAfter）：空闲超过给定时长的实体被停止，之后的消息重新创建它。
 *   实体停止期间到达的消息先缓冲，收到 Terminated 后再投递（子 Actor 名称释放后才能重建）。
 * - remember-entities（ShardingSettings.rememberEntities）：实体 ID 保存在 Replicator 的 ORSet
 *   （键 "sharding/<类型名>/<分片>"）中，新拥有者获取分片后主动启动这些实体，不需要等新消息；
 *   实体自己停止时从集合中删除。与钝化互斥（与 Akka 相同：记住的实体不会被自动钝化）。
 *   ORSet 经 gossip 复制，新创建的实体在一个 gossip 间隔内复制到其他节点；在此之前宕机则不会被自动重启。
 * - 前提：集群中每个节点都用相同的 typeName、numberOfShards 创建 Region（获取分片要等每个成员确认）。
 * - 按分片租约（DA4，对标 Akka sharding use-lease，默认关闭）：许可式移交只防得住"双方视图都包含对方"的情形；
 *   非对称分区 / 单侧 down / 长停顿下旧宿主仍在托管时，新宿主的 askSet 里已没有它，移交会立即"完成"。
 *   ShardingSettings.withLease 后，移交确认收齐还必须取得该分片的租约（后台线程获取，失败指数退避，绝不超时强行托管）
 *   才创建实体；持有期间失去租约立即停止该分片的实体并放弃托管；移交 / 放弃获取 / 区域停止时，实体全部终止后交还租约，
 *   移交时先交还再回 STOPPED。实体用 ShardLeases.leaseForEntity 取得守护自己的租约，包装成
 *   FencedEventStore / FencedDurableStateStore 后写入自动携带 fencing token。
 */
package cactor_cluster.membership

import std.sync.*
import std.time.*
import std.collection.*
import std.convert.*
import std.sort.*
import cactor.api.{CActorSystem}
import cactor_core.actor.{Actor, ActorContext, ActorRef, Terminated, PoisonPill}
import cactor_core.message.{Message, MessageResult, MessageSerializer, MessageCodec, MessageCodecRegistry}
import cactor_foundation.network.{NetworkAddress}
import cactor_foundation.logging.{Logging}
import cactor_remote.{SimpleRemoteManager}
import cactor_persistence.{DurableStateStore}
import cactor_cluster.ddata.{Replicator, FieldWriter, FieldReader}
import cactor_foundation.detector.{monotonicMillis}
import cactor_core.typed.{TypedPromise}
import cactor_foundation.coordination.{Lease}

public class ClusterSharding {
    private let cluster: Cluster
    private let region: ActorRef
    private let shared = RegionShared()
    private let system: CActorSystem
    private let remote: SimpleRemoteManager
    public let typeName: String
    public let numberOfShards: Int64
    private let leases: Option<ShardLeases>

    public init(cluster: Cluster, system: CActorSystem, remote: SimpleRemoteManager, typeName: String,
        numberOfShards: Int64, entityFactory: (String) -> Actor) {
        this(cluster, system, remote, typeName, numberOfShards, entityFactory, 10000)
    }

    public init(cluster: Cluster, system: CActorSystem, remote: SimpleRemoteManager, typeName: String,
        numberOfShards: Int64, entityFactory: (String) -> Actor, bufferSize: Int64) {
        this(cluster, system, remote, typeName, numberOfShards, entityFactory,
            ShardingSettings(bufferSize, None<Duration>, None<Replicator>))
    }

    public init(cluster: Cluster, system: CActorSystem, remote: SimpleRemoteManager, typeName: String,
        numberOfShards: Int64, entityFactory: (String) -> Actor, settings: ShardingSettings) {
        if (numberOfShards <= 0) {
            throw IllegalArgumentException("分片数必须为正数: ${numberOfShards}")
        }
        MessageCodecRegistry.register("cactor.ShardingEnvelope", ShardingEnvelopeCodec())
        MessageCodecRegistry.register("cactor.ShardControl", ShardControlCodec())
        MessageCodecRegistry.register("cactor.ShardRebalance", ShardRebalanceCodec())
        MessageCodecRegistry.register("cactor.ShardLoadReport", ShardLoadReportCodec())
        this.cluster = cluster
        this.system = system
        this.remote = remote
        this.typeName = typeName
        this.numberOfShards = numberOfShards
        this.leases = settings.lease
        // P1-7：租约默认关闭。非对称分区 / 单侧 down 时，许可式移交可能"双方视图不一致"而让同一实体双托管
        // （状态分叉）。这里给出显式启动告警，提示生产环境配置 withLease + FencedDurableStateStore。
        if (settings.lease.isNone()) {
            shardingInitLog.warn("分片 ${typeName} 未配置租约（use-lease）：非对称分区下存在同一实体双托管/状态分叉风险。" +
                "生产环境请用 ShardingSettings.withLease(...) 并配合 FencedDurableStateStore。")
        }
        if (let Some(rep) <- settings.rememberEntities) {
            ClusterReplicatorBinding.bind(cluster, rep)
        }
        let sh = shared
        this.region = system.actorOf({ => ShardRegionActor(typeName, numberOfShards, cluster, remote, system, entityFactory, settings, sh) },
            "sharding-${typeName}-${cluster.selfAddress.replace(":", "_").replace(".", "_")}")
        remote.exposeActor("sharding-${typeName}", region)
    }

    /** 发给实体（消息需要能被远程序列化） */
    public func tell(entityId: String, message: Message): Unit {
        region.tell(ShardingEnvelope(entityId, message))
    }

    /**
     * 带发送方发给实体（E12′）：实体用 context.reply / senderRef 回复到 sender，
     * 实体在其他节点时回复经远程直接送回 sender（sender 须是本地 Actor 或远程引用）
     */
    public func tell(entityId: String, message: Message, sender: ActorRef): Unit {
        region.tell(ShardingEnvelope(entityId, message, 0, Some(sender)))
    }

    /**
     * 请求-响应（E12′，对标 Akka `EntityRef.ask`）：实体用 context.reply 回复，timeout 内没有回复时
     * Promise 以 TypedAskTimeoutException 失败。不阻塞：Actor 内用 onComplete / pipeToSelf 接收结果
     *
     * ```
     * let total = carts.ask("user-42", StringMessage("total"), 2.seconds).get(3.seconds)
     * ```
     */
    public func ask(entityId: String, message: Message, timeout: Duration): TypedPromise<Message> {
        askVia("${typeName}/${entityId}", timeout, { replyTo => tell(entityId, message, replyTo) })
    }

    /** 本节点当前运行的实体 */
    public func localEntityIds(): Array<String> {
        synchronized(shared.lock) {
            shared.entityIds.toArray()
        }
    }

    /** 分片区域当前用于路由的 Up 成员数（0 = 还没有可用视图）。用于诊断/测试等待成员视图就绪。 */
    public func ownerCount(): Int64 {
        synchronized(shared.lock) {
            shared.ownerCount
        }
    }

    public func localEntityCount(): Int64 {
        synchronized(shared.lock) {
            shared.entityIds.size
        }
    }

    /** (本地投递数, 转发数, 移交的实体数, 因缓冲区满丢弃数, 当前缓冲数) */
    public func stats(): (Int64, Int64, Int64, Int64, Int64) {
        synchronized(shared.lock) {
            (shared.deliveredLocal, shared.forwarded, shared.handedOff, shared.dropped, shared.buffered)
        }
    }

    /** 因空闲被钝化的实体数 */
    public func passivatedCount(): Int64 {
        synchronized(shared.lock) {
            shared.passivated
        }
    }

    /**
     * 分片的移交状态：(本节点托管的分片数, 正在获取的分片数, 已完成的获取次数)。
     * 获取 = 征得其他成员"已停止该分片"的确认（E13′），完成后才在本节点创建实体
     */
    public func shardStats(): (Int64, Int64, Int64) {
        synchronized(shared.lock) {
            (shared.hostedShards, shared.acquiringShards, shared.acquisitionsCompleted)
        }
    }

    /**
     * 获取健康度（见 AcquisitionHealth）：托管/获取中的分片数、等待超过阈值的分片数与成员。
     * 快照由区域的重发循环维护，最多滞后一个 tick；数量小、无需额外调度。
     */
    public func acquisitionHealth(): AcquisitionHealth {
        synchronized(shared.lock) {
            let pending = ArrayList<String>(shared.pendingAcquireMembers)
            sort(pending)
            let blocked = ArrayList<String>(shared.unreachableAcquireMembers)
            sort(blocked)
            AcquisitionHealth(shared.hostedShards, shared.acquiringShards, shared.slowAcquires,
                shared.oldestAcquireMs, pending.toArray(), shared.acquireSlowWarnings, shared.leaseWaitingSince.size,
                blocked.toArray())
        }
    }

    /**
     * 按分片租约的状态（DA4）：本节点持有租约的分片与 token、只差租约的分片与已等待时长、累计计数。
     * 未启用租约时 enabled = false。与 acquisitionHealth 一样读共享快照，可在任何线程调用。
     */
    public func leaseStatus(): ShardLeaseStatus {
        let ls = match (leases) {
            case Some(l) => l
            case None => return ShardLeaseStatus(false, "", [], [], 0, 0, 0)
        }
        let created = ls.created()
        let owner = if (created.isEmpty()) { "" } else { created[0].settings.ownerName }
        let now = monotonicMillis()
        synchronized(shared.lock) {
            let held = ArrayList<(Int64, Int64)>()
            for ((sh, t) in shared.leaseHeldTokens) {
                held.add((sh, t))
            }
            let waiting = ArrayList<(Int64, Int64)>()
            for ((sh, since) in shared.leaseWaitingSince) {
                waiting.add((sh, now - since))
            }
            // 按分片号排序：HashMap 迭代顺序不稳定，运维比对与测试都需要确定的顺序
            // 分片号是 HashMap 键、不会重复，按首个元素排序即可得到确定顺序（无需稳定排序）
            sort(held, by: { a, b => a[0].compare(b[0]) })
            sort(waiting, by: { a, b => a[0].compare(b[0]) })
            ShardLeaseStatus(true, owner, held.toArray(), waiting.toArray(), shared.leaseAttempts,
                shared.leaseFailures, shared.leaseLost)
        }
    }

    /**
     * 保护实体 entityId 所在分片的租约（未启用租约时为 None）。实体用它包装持久化存储，写入自动携带 fencing token：
     * `FencedDurableStateStore(inner, fence, lease)` / `FencedEventStore(inner, fence, lease)`（cactor_persistence）。
     * 实体工厂里拿不到 ClusterSharding 实例时，直接用 ShardLeases.leaseForEntity（同一个对象）。
     */
    public func entityLease(entityId: String): Option<Lease> {
        match (leases) {
            case Some(l) => Some(l.leaseForEntity(typeName, numberOfShards, entityId))
            case None => None<Lease>
        }
    }

    /** 实体所在分片的当前 fencing token（未启用租约或本节点未持有时为 None） */
    public func fencingToken(entityId: String): Option<Int64> {
        match (entityLease(entityId)) {
            case Some(l) => l.fencingToken()
            case None => None<Int64>
        }
    }

    /** remember-entities 主动恢复（不经新消息）启动的实体数 */
    public func restartedCount(): Int64 {
        synchronized(shared.lock) {
            shared.restarted
        }
    }

    /**
     * 本节点各分片当前运行的实体数（负载报告，E13′/再平衡基础）。
     * 返回的映射为分片号 -> 实体数的快照；未托管的分片计数为 0。
     * 跨节点的负载均衡决策应结合所有成员的报告；本方法只报告本节点。
     */
    public func shardLoad(): Map<Int64, Int64> {
        let out = HashMap<Int64, Int64>()
        synchronized(shared.lock) {
            for (sh in 0..numberOfShards) {
                out[sh] = shared.shardCounts.get(sh) ?? 0
            }
        }
        out
    }

    /**
     * 负载最重的 n 个分片号（按本节点实体数降序），供再平衡决策使用。
     * n 大于分片数时返回全部分片。
     */
    public func busiestShards(n: Int64): Array<Int64> {
        let load = shardLoad()
        let entries = ArrayList<(Int64, Int64)>()
        for ((sh, c) in load) {
            entries.add((sh, c))
        }
        // 简单选择排序（分片数通常 ≤ 几百，性能可接受）
        let size = entries.size
        let limit = if (n < size) { n } else { size }
        let result = ArrayList<Int64>()
        let used = HashSet<Int64>()
        for (_ in 0..limit) {
            var best: Int64 = -1
            var bestLoad: Int64 = -1
            for (i in 0..size) {
                let (sh, c) = entries[i]
                if (!used.contains(sh) && c > bestLoad) {
                    bestLoad = c
                    best = sh
                }
            }
            if (best >= 0) {
                result.add(best)
                used.add(best)
            }
        }
        result.toArray()
    }

    /**
     * 把指定分片的拥有者改为 targetAddress（手动再平衡，E13′ 之后的再平衡基础）。
     * 本节点与集群中所有成员的区域都会收到覆盖指令并重新评估归属；targetAddress 必须是当前 Up 成员之一。
     */
    public func rebalanceShard(shardId: Int64, targetAddress: String): Unit {
        if (shardId < 0 || shardId >= numberOfShards) {
            throw IllegalArgumentException("分片号越界: ${shardId}")
        }
        region.tell(ShardRebalance(shardId, targetAddress))
    }

    /**
     * 自动再平衡（基础版）：本节点作为领导者（Up 成员中地址最小者）时，
     * 根据本节点的负载报告，把负载最重的分片迁移到负载最轻的成员。
     * 跨节点负载需要各节点报告；本版仅在单节点视图下做"把本节点最忙的分片迁出到地址最小的其他成员"
     * 的保守决策，完整跨节点聚合归后续版本。
     */
    /**
     * 触发一次自动再平衡评估（运维 / 测试入口）。
     *
     * 常规情况下领导者每 2s 自己评估一次（并在收到负载报告时评估），本方法只是让 Region
     * 立即评估一遍；是否迁移仍由 evaluateRebalance 的条件（全部成员报告、视图稳定、阈值、冷却）决定。
     */
    public func rebalance(): Unit {
        region.tell(RebalanceEvaluate())
    }

    /** 已加载的放置覆盖（4.4，观测/测试）：分片 -> 目标地址 */
    public func loadedOverrideOf(shardId: Int64): Option<String> {
        synchronized(shared.lock) {
            shared.placementOverridesLoaded.get(shardId)
        }
    }

    /** 已加载的放置覆盖条数 */
    public func loadedOverrideCount(): Int64 {
        synchronized(shared.lock) {
            Int64(shared.placementOverridesLoaded.size)
        }
    }

    /** 启动时从存储恢复的"分片 -> 宿主"归属（差距 4.4 全量映射） */
    public func loadedAssignmentOf(shardId: Int64): Option<String> {
        synchronized(shared.lock) {
            shared.assignmentLoaded.get(shardId)
        }
    }

    /** 已恢复的全量归属条数 */
    public func loadedAssignmentCount(): Int64 {
        synchronized(shared.lock) {
            Int64(shared.assignmentLoaded.size)
        }
    }

    /** 全量归属的存储键（与区域内部一致；运维/测试可直接按此键读写） */
    public static func assignmentKey(typeName: String): String {
        "shard-assignments-${typeName}"
    }

    public func stop(): Unit {
        remote.unexposeActor("sharding-${typeName}")
        system.stop(region)
    }
}
