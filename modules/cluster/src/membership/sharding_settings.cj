/*
 * CActor Cluster - 集群分片（P2-20 拆分文件）
 *
 * 原 sharding.cj（2827 行）按分区注释拆为同包多个文件，公开 API 不变：
 * - sharding.cj            ClusterSharding 入口与 Region 的创建/停止
 * - sharding_hash.cj       实体 ID → 分片的稳定哈希
 * - sharding_codec.cj      ShardingEnvelope 及其编解码器
 * - sharding_settings.cj   ShardingSettings / ShardLeases / 分配策略 / 健康结构
 * - sharding_protocol.cj   移交协议消息（E13′）
 * - sharding_region.cj     ShardRegionActor（分片区域）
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

// ======================= 设置 =======================

/** 分片租约的名字（每种实体类型的每个分片一个；ShardLeases 的工厂收到的就是它） */
public func shardLeaseName(typeName: String, shardId: Int64): String {
    "shard-${typeName}-${shardId}"
}

/**
 * 按分片的租约来源（DA4，对标 Akka sharding use-lease）：每个节点一个，工厂按租约名（shardLeaseName）
 * 创建本节点在该分片上的 Lease（同一个 leaseName、本节点唯一的 ownerName）。
 *
 * 为什么是一个对象而不是裸闭包：同一个分片的 Lease 必须在区域与实体之间共享——区域用它判断能否托管，
 * 实体用它的 fencing token 包装持久化存储（FencedEventStore / FencedDurableStateStore 直接接受 Lease）。
 * 同名的两个 Lease 对象互相续约会让对方失去租约，所以这里按名字记忆，保证一个名字只有一个对象。
 *
 * ```
 * let leases = ShardLeases({ name => FileLease("/shared/leases", LeaseSettings(name, "${addr}#${uid}")) })
 * let carts = ClusterSharding(cluster, system, remote, "cart", 64, { id =>
 *     let store = FencedDurableStateStore(inner, fence, leases.leaseForEntity("cart", 64, id))
 *     CartActor(id, store)
 * }, ShardingSettings.defaults().withLease(leases))
 * ```
 */
public class ShardLeases {
    private let factory: (String) -> Lease
    private let lock = Mutex()
    private let leases = HashMap<String, Lease>()

    public init(factory: (String) -> Lease) {
        this.factory = factory
    }

    /** 名为 leaseName 的租约（首次调用时创建，之后返回同一个对象）；工厂返回的租约名必须与之一致 */
    public func leaseFor(leaseName: String): Lease {
        synchronized(lock) {
            if (let Some(l) <- leases.get(leaseName)) {
                return l
            }
            let l = factory(leaseName)
            if (l.settings.leaseName != leaseName) {
                // 名字不一致会让多个分片共用一个后端记录：同一持有者重复获取会互相顶掉对方的 token
                throw IllegalArgumentException("分片租约工厂返回的租约名 ${l.settings.leaseName} 与请求的 ${leaseName} 不一致")
            }
            leases[leaseName] = l
            l
        }
    }

    /** 保护 typeName 第 shardId 个分片的租约 */
    public func leaseForShard(typeName: String, shardId: Int64): Lease {
        leaseFor(shardLeaseName(typeName, shardId))
    }

    /** 保护实体 entityId 所在分片的租约（实体用它包装持久化存储，写入自动携带 fencing token） */
    public func leaseForEntity(typeName: String, numberOfShards: Int64, entityId: String): Lease {
        leaseForShard(typeName, shardOf(entityId, numberOfShards))
    }

    /** 实体所在分片的当前 fencing token（本节点未持有该分片的租约时为 None） */
    public func fencingToken(typeName: String, numberOfShards: Int64, entityId: String): Option<Int64> {
        leaseForEntity(typeName, numberOfShards, entityId).fencingToken()
    }

    /** 已创建过的租约（诊断用） */
    func created(): Array<Lease> {
        synchronized(lock) {
            leases.values().toArray()
        }
    }
}

/**
 * 分片分配策略（对标 Akka ShardAllocationStrategy 的 SPI）。
 *
 * `allocate` 必须是**纯函数**：各节点在各自视图上计算，结果一致才能避免同一分片被多个节点托管。
 * 成员集合由区域从集群视图给出（已排序去重不保证，实现需要自己处理）。
 */
public interface ShardAllocationStrategy {
    /** 为分片选宿主；没有可用成员时返回 None */
    func allocate(shard: Int64, members: Array<String>): Option<String>
}

/** 默认策略：rendezvous 哈希（现有行为，成员变化时只有约 1/n 的分片移动） */
public class RendezvousAllocation <: ShardAllocationStrategy {
    public init() {}

    public func allocate(shard: Int64, members: Array<String>): Option<String> {
        shardOwner(shard, members)
    }
}

/** 便于测试/演示：总是选地址最小（排序后第一个）的成员 */
public class FirstMemberAllocation <: ShardAllocationStrategy {
    public init() {}

    public func allocate(shard: Int64, members: Array<String>): Option<String> {
        if (members.isEmpty()) {
            return None<String>
        }
        var best = members[0]
        for (i in 1..members.size) {
            if (members[i] < best) {
                best = members[i]
            }
        }
        Some(best)
    }
}

/** 分片的可选行为 */
public class ShardingSettings {
    /** Region 中等待路由的消息上限，超出丢弃最旧的 */
    public let bufferSize: Int64
    /** 空闲超过该时长的实体被停止（钝化）；None 表示不钝化 */
    public let passivateAfter: Option<Duration>
    /** 记住实体 ID 的复制器；Some 表示开启 remember-entities */
    public let rememberEntities: Option<Replicator>
    /** 自动再平衡策略；决策逻辑见 rebalance.cj 的 decideRebalance（纯函数） */
    public let rebalance: RebalancePolicy
    /**
     * 获取分片等待该时长后开始告警、并计入 acquisitionHealth 的 slow 计数（默认 10 s）。
     * 只影响观测，不影响正确性：获取仍会一直重发直到对方确认（否则可能两个节点同时托管同一分片）。
     *
     * 不可达风险（G1-2 / G1-11）：不可达但仍 Up 的成员同样必须确认。默认 downing 是 KeepMajority（稳定 7 s 后
     * 把少数派一侧的不可达成员 down 掉），被 down 的成员不再阻止移交；在被 down 之前（约 7 s + 故障检测），
     * 相关分片的获取 / 移交会暂时停在"获取中"（见 acquisitionHealth 的 unreachablePending）。
     * 显式配置 NoDowning 时，网络断开的成员不会被自动 down，移交会一直等它——此时请由运维手动 down 或改用 SBR。
     */
    public let acquireWarnAfter: Duration
    /**
     * 按分片的租约（DA4，默认 None = 不使用，行为与之前完全相同）。启用后，许可式移交完成还不够，
     * 必须再取得该分片的租约才托管、才创建实体；获取失败按 leaseRetryMin ~ leaseRetryMax 指数退避，绝不超时强行托管。
     */
    public let lease: Option<ShardLeases>
    public let leaseRetryMin: Duration
    public let leaseRetryMax: Duration
    /**
     * 严格租约模式（P1-7，默认 false）：为 true 时**必须**配置分片租约，否则构造即抛错。
     * 生产部署应显式开启，避免非对称分区下许可式移交瞬间完成而旧宿主仍在托管导致双激活。
     * 默认关闭以保持 1.x 行为（不强制改现有部署）。
     */
    public let requireLease: Bool
    /** 分片分配策略（默认 rendezvous；见 ShardAllocationStrategy） */
    public let allocation: ShardAllocationStrategy
    /**
     * 分片宿主角色（对标 Akka ClusterShardingSettings.withRole）。Some 时只有带该角色的 Up 成员
     * 参与分片归属计算与移交确认；没带该角色的节点仍可作为区域转发消息，但绝不托管分片。
     */
    public let role: Option<String>
    /**
     * 协调状态存储（差距 4.4）：放置覆盖（手动再平衡）落盘，区域重启后继续生效。
     * 与其它字段一样是不可变的：`withStateStore` 返回新设置，不会修改原对象。
     */
    public let store: Option<DurableStateStore>

    public init(bufferSize: Int64, passivateAfter: Option<Duration>, rememberEntities: Option<Replicator>,
        rebalance!: RebalancePolicy = RebalancePolicy(),
        acquireWarnAfter!: Duration = Duration.second * 10,
        lease!: Option<ShardLeases> = None<ShardLeases>,
        leaseRetryMin!: Duration = Duration.millisecond * 200,
        leaseRetryMax!: Duration = Duration.second * 5,
        allocation!: ShardAllocationStrategy = RendezvousAllocation(),
        role!: Option<String> = None<String>,
        store!: Option<DurableStateStore> = None<DurableStateStore>,
        requireLease!: Bool = false) {
        if (bufferSize <= 0) {
            throw IllegalArgumentException("缓冲区大小必须为正数: ${bufferSize}")
        }
        if (passivateAfter.isSome() && rememberEntities.isSome()) {
            throw IllegalArgumentException("remember-entities 与自动钝化不能同时开启")
        }
        if (requireLease && lease.isNone()) {
            throw IllegalArgumentException("requireLease 已开启但未配置分片租约：请用 withLease(...) 提供租约，" +
                "否则非对称分区下许可式移交可能瞬间完成而旧宿主仍在托管，造成同一分片双激活")
        }
        this.bufferSize = bufferSize
        this.passivateAfter = passivateAfter
        this.rememberEntities = rememberEntities
        this.rebalance = rebalance
        if (acquireWarnAfter <= Duration.Zero) {
            throw IllegalArgumentException("acquireWarnAfter 必须为正数: ${acquireWarnAfter}")
        }
        this.acquireWarnAfter = acquireWarnAfter
        if (leaseRetryMin <= Duration.Zero || leaseRetryMax < leaseRetryMin) {
            throw IllegalArgumentException("租约重试间隔必须为正且 max >= min")
        }
        this.lease = lease
        this.leaseRetryMin = leaseRetryMin
        this.leaseRetryMax = leaseRetryMax
        this.allocation = allocation
        this.role = role
        this.store = store
        this.requireLease = requireLease
    }

    public static func defaults(): ShardingSettings {
        ShardingSettings(10000, None<Duration>, None<Replicator>)
    }

    public static func passivating(idle: Duration): ShardingSettings {
        ShardingSettings(10000, Some(idle), None<Replicator>)
    }

    public static func remembering(replicator: Replicator): ShardingSettings {
        ShardingSettings(10000, None<Duration>, Some(replicator))
    }

    // 所有 withXxx 经这一处构造：新增字段时只需改这里与各自的参数
    private func make(bufferSize: Int64, passivateAfter: Option<Duration>, rememberEntities: Option<Replicator>,
        rebalance: RebalancePolicy, acquireWarnAfter: Duration, lease: Option<ShardLeases>, leaseRetryMin: Duration,
        leaseRetryMax: Duration, allocation: ShardAllocationStrategy, role: Option<String>,
        store: Option<DurableStateStore>): ShardingSettings {
        ShardingSettings(bufferSize, passivateAfter, rememberEntities, rebalance: rebalance,
            acquireWarnAfter: acquireWarnAfter, lease: lease, leaseRetryMin: leaseRetryMin, leaseRetryMax: leaseRetryMax,
            allocation: allocation, role: role, store: store, requireLease: this.requireLease)
    }

    /**
     * 开启/关闭严格租约模式（P1-7）。开启时若未配置租约，构造会立即抛 IllegalArgumentException。
     * 生产部署建议 `ShardingSettings...withLease(...).withRequireLease(true)`。
     */
    public func withRequireLease(enabled: Bool): ShardingSettings {
        ShardingSettings(bufferSize, passivateAfter, rememberEntities, rebalance: rebalance,
            acquireWarnAfter: acquireWarnAfter, lease: lease, leaseRetryMin: leaseRetryMin, leaseRetryMax: leaseRetryMax,
            allocation: allocation, role: role, store: store, requireLease: enabled)
    }

    /** 换再平衡策略（链式：ShardingSettings.passivating(1.minutes).withRebalance(...)） */
    public func withRebalance(policy: RebalancePolicy): ShardingSettings {
        make(bufferSize, passivateAfter, rememberEntities, policy, acquireWarnAfter, lease, leaseRetryMin, leaseRetryMax, allocation, role, store)
    }

    public func withBufferSize(size: Int64): ShardingSettings {
        make(size, passivateAfter, rememberEntities, rebalance, acquireWarnAfter, lease, leaseRetryMin, leaseRetryMax, allocation, role, store)
    }

    public func withPassivation(idle: Duration): ShardingSettings {
        make(bufferSize, Some(idle), None<Replicator>, rebalance, acquireWarnAfter, lease, leaseRetryMin, leaseRetryMax, allocation, role, store)
    }

    /** 换获取等待的告警阈值（只影响观测；链式与 withRebalance 一致） */
    public func withAcquireWarnAfter(after: Duration): ShardingSettings {
        make(bufferSize, passivateAfter, rememberEntities, rebalance, after, lease, leaseRetryMin, leaseRetryMax, allocation, role, store)
    }

    /** 启用按分片租约（DA4）；leases 在本节点的区域与实体之间共享 */
    public func withLease(leases: ShardLeases): ShardingSettings {
        make(bufferSize, passivateAfter, rememberEntities, rebalance, acquireWarnAfter, Some(leases), leaseRetryMin,
            leaseRetryMax, allocation, role, store)
    }

    /** 启用按分片租约：factory 收到租约名（shardLeaseName），返回本节点在该分片上的 Lease */
    public func withLease(factory: (String) -> Lease): ShardingSettings {
        withLease(ShardLeases(factory))
    }

    public func withoutLease(): ShardingSettings {
        make(bufferSize, passivateAfter, rememberEntities, rebalance, acquireWarnAfter, None<ShardLeases>,
            leaseRetryMin, leaseRetryMax, allocation, role, store)
    }

    /** 租约获取失败后的指数退避区间（默认 200 ms ~ 5 s，对标 Akka lease-retry-interval） */
    public func withLeaseRetry(min: Duration, max: Duration): ShardingSettings {
        make(bufferSize, passivateAfter, rememberEntities, rebalance, acquireWarnAfter, lease, min, max, allocation, role, store)
    }

    /**
     * 启用分片协调状态持久化（差距 4.4）：目前持久化"放置覆盖"（手动 rebalance 的 分片->地址），
     * 区域重启后仍按覆盖分配。返回新设置，不修改原对象（与其它 withXxx 一致）。
     */
    public func withStateStore(s: DurableStateStore): ShardingSettings {
        make(bufferSize, passivateAfter, rememberEntities, rebalance, acquireWarnAfter, lease, leaseRetryMin,
            leaseRetryMax, allocation, role, Some<DurableStateStore>(s))
    }

    /** 协调状态存储（未启用为 None） */
    public func stateStore(): Option<DurableStateStore> {
        store
    }

    /** 只让带该角色的成员托管分片（对标 Akka ClusterShardingSettings.withRole） */
    public func withRole(role: String): ShardingSettings {
        make(bufferSize, passivateAfter, rememberEntities, rebalance, acquireWarnAfter, lease, leaseRetryMin,
            leaseRetryMax, allocation, Some<String>(role), store)
    }

    /** 换分片分配策略（差距 4.4 的 SPI；默认 rendezvous） */
    public func withAllocationStrategy(strategy: ShardAllocationStrategy): ShardingSettings {
        make(bufferSize, passivateAfter, rememberEntities, rebalance, acquireWarnAfter, lease, leaseRetryMin,
            leaseRetryMax, strategy, role, store)
    }
}

/**
 * 按分片租约的状态快照（运维观测，DA4）。enabled = false 时其余字段为空 / 0。
 *   - held：本节点持有租约的分片及 token；
 *   - waiting：移交确认已收齐、只差租约的分片及已等待毫秒数（"waiting for lease"）——
 *     长时间不为空通常意味着旧宿主仍在续约（分区 / 停顿的旧宿主），或租约存储不可达；
 *   - attempts / failures / lost：累计发起获取、获取失败（含被他人占用与后端异常）、持有期间失去的次数。
 */
public struct ShardLeaseStatus <: ToString {
    public let enabled: Bool
    public let owner: String
    public let held: Array<(Int64, Int64)>
    public let waiting: Array<(Int64, Int64)>
    public let attempts: Int64
    public let failures: Int64
    public let lost: Int64

    public init(enabled: Bool, owner: String, held: Array<(Int64, Int64)>, waiting: Array<(Int64, Int64)>,
        attempts: Int64, failures: Int64, lost: Int64) {
        this.enabled = enabled
        this.owner = owner
        this.held = held
        this.waiting = waiting
        this.attempts = attempts
        this.failures = failures
        this.lost = lost
    }

    /** 某个分片当前是否由本节点持有租约 */
    public func holds(shardId: Int64): Bool {
        held.iterator().any({ p => p[0] == shardId })
    }

    /** 某个分片是否正在等待租约 */
    public func isWaiting(shardId: Int64): Bool {
        waiting.iterator().any({ p => p[0] == shardId })
    }

    public func toString(): String {
        "ShardLeaseStatus(启用 ${enabled}, 持有 ${held.size}, 等待 ${waiting.size}, 获取 ${attempts}, 失败 ${failures}, 失去 ${lost})"
    }
}

/**
 * 分片获取的健康度快照（运维观测，E13′ 补充）。
 *
 * 获取是两阶段移交：本方必须等到其他每个可能托管者回复"已停止"，否则两个节点可能同时托管同一分片。
 * 因此这里**不设超时强推**——只把"卡了多久、在等谁"变成可查询、可告警的数据：
 *   - `slow`：等待超过 `ShardingSettings.acquireWarnAfter` 的分片数；
 *   - `oldestMs`：最久的一个已经等了多久；
 *   - `pendingMembers`：这些分片还在等的成员地址（通常是没跑同类型 ClusterSharding 的节点）；
 *   - `slowWarnings`：累计告警次数（每过一个阈值窗口 +1）；
 *   - `unreachablePending`：pendingMembers 中当前不可达的成员（G1-2）。默认 KeepMajority 会在稳定窗口后把它们 down，
 *     移交随之继续；显式配置 NoDowning 时它们不会被自动 down，获取会一直等到它们恢复或被手动 down——这是最常见的
 *     "分片长期不可用"原因，此时请配置 SBR。
 */
public struct AcquisitionHealth <: ToString {
    public let hosted: Int64
    public let acquiring: Int64
    public let slow: Int64
    public let oldestMs: Int64
    public let pendingMembers: Array<String>
    public let slowWarnings: Int64
    /** 移交确认已收齐、只差租约的分片数（DA4；未启用租约时恒为 0），计入 acquiring */
    public let awaitingLease: Int64
    /** pendingMembers 中当前不可达的成员（排序） */
    public let unreachablePending: Array<String>

    public init(hosted: Int64, acquiring: Int64, slow: Int64, oldestMs: Int64, pendingMembers: Array<String>, slowWarnings: Int64) {
        this(hosted, acquiring, slow, oldestMs, pendingMembers, slowWarnings, 0)
    }

    public init(hosted: Int64, acquiring: Int64, slow: Int64, oldestMs: Int64, pendingMembers: Array<String>,
        slowWarnings: Int64, awaitingLease: Int64) {
        this(hosted, acquiring, slow, oldestMs, pendingMembers, slowWarnings, awaitingLease, Array<String>())
    }

    public init(hosted: Int64, acquiring: Int64, slow: Int64, oldestMs: Int64, pendingMembers: Array<String>,
        slowWarnings: Int64, awaitingLease: Int64, unreachablePending: Array<String>) {
        this.hosted = hosted
        this.acquiring = acquiring
        this.slow = slow
        this.oldestMs = oldestMs
        this.pendingMembers = pendingMembers
        this.slowWarnings = slowWarnings
        this.awaitingLease = awaitingLease
        this.unreachablePending = unreachablePending
    }

    public func toString(): String {
        "AcquisitionHealth(托管 ${hosted}, 获取中 ${acquiring}, 等租约 ${awaitingLease}, 慢 ${slow}, 最久 ${oldestMs} ms, 等待 ${String.join(pendingMembers, delimiter: ",")}, 其中不可达 ${String.join(unreachablePending, delimiter: ",")})"
    }
}

/** remember-entities 在 Replicator 中使用的键 */
public func rememberedEntitiesKey(typeName: String, shard: Int64): String {
    "sharding/${typeName}/${shard}"
}

