/*
 * CActor Cluster.DData - Replicator 消息与一致性级别（P2-20 拆分文件）
 *
 * 原 replicator.cj（1759 行）拆为同包两个文件，公开 API 不变：
 * - replicator.cj            ReplicatorActor（状态同步）、统计结构与 Replicator 对外接口
 * - replicator_messages.cj   一致性级别、更新/读取请求与内部消息、副本存储结构
 */
package cactor_cluster.ddata
import std.sync.*
import std.time.*
import std.collection.*
import std.convert.*
import std.sort.*
import std.random.*
import cactor.api.{CActorSystem}
import cactor_core.actor.{Actor, ActorContext, ActorRef}
import cactor_core.message.{Message, MessageResult, StringMessage}
import cactor_foundation.network.{NetworkAddress}
import cactor_foundation.logging.{Logger, Logging}
import cactor_foundation.coordination.{HybridLogicalClock}
import cactor_remote.{SimpleRemoteManager}
import cactor_core.typed.{TypedPromise}

class LocalUpdate <: Message {
    let key: String
    let initial: ReplicatedValue
    let modify: (ReplicatedValue) -> ReplicatedValue
    let done: Option<SyncSignal>

    init(key: String, initial: ReplicatedValue, modify: (ReplicatedValue) -> ReplicatedValue, done: Option<SyncSignal>) {
        this.key = key
        this.initial = initial
        this.modify = modify
        this.done = done
    }

    public func messageType(): String {
        "ReplicatorLocalUpdate"
    }
}

// ======================= 一致性级别（E64，对标 Akka WriteMajority / ReadMajority） =======================

/**
 * 写一致性：本地应用后，等多少个副本（含本节点）确认收到新值才算成功。
 * 过半 = ⌊n/2⌋ + 1，n 为本节点 + 操作开始时的对等节点数（集群绑定下 = 未 Down 的成员，不可达的也计入，
 * 分区的少数派因此不会"自成多数"）；n 在操作期间冻结，之后加入的对等节点不会收到这次 W、也不计入确认。
 * 时限内达不到时以 ReplicatorConsistencyException 失败（本地值已更新、部分副本可能已收到，
 * 之后仍经推送与反熵传播，同 Akka）：失败表示结果未知，不是回滚
 */
public enum WriteConsistency {
    | WriteLocal
    | WriteMajority(Duration)
    | WriteAll(Duration)
    /**
     * 至少 n 个副本确认即返回（对标 Akka Distributed Data 的 `WriteTo(n)` / `minCap`）。
     * `n` 超过当前视图副本数时按实际副本数处理；`n` 必须为正。
     */
    | WriteMinCap(Int64, Duration)
}

/**
 * 读一致性：向对等节点取值并与本地值合并，收到多少个副本（含本节点）的回应才返回；
 * 合并结果写回本地（同 Akka）。写方与读方的成员视图相同时，过半写 + 过半读必然相交，读得到之前成功的过半写；
 * 视图不同（扩缩容尚未传播到某一方）时不保证相交（DA5，ddata_consistency_matrix_test 的 Q5）。
 * 这不是线性一致：没有全局顺序，也不保证读到并发进行中的写
 */
public enum ReadConsistency {
    | ReadLocal
    | ReadMajority(Duration)
    | ReadAll(Duration)
    /**
     * 至少 n 个副本回应即返回（对标 Akka Distributed Data 的 `minCap`）。
     * 用于"写方 3 节点视图、读方 5 节点视图"这类视图不一致场景：过半读必须 3 个回应，
     * 而读方只想等 2 个；n 超过当前视图副本数时按实际副本数处理。n 必须为正。
     */
    | ReadMinCap(Int64, Duration)
}

/**
 * 一致性级别要求的副本数没有在时限内达到。
 * 失败不代表回滚：本地值已更新、部分副本可能已收到，之后仍经推送与反熵传播（结果"未知"而非"未发生"）。
 * replied / needed / total 是本次操作开始时冻结的计数（total = 本节点 + 当时的对等节点数），
 * 供调用方与验收测试区分"副本不足"与"视图变化"，不必解析消息文本
 */
public class ReplicatorConsistencyException <: Exception {
    /** 时限内回应的副本数（含本节点） */
    public let replied: Int64
    /** 需要的副本数 */
    public let needed: Int64
    /** 操作开始时视图中的副本总数（含本节点） */
    public let total: Int64

    public init(message: String) {
        super(message)
        this.replied = 0
        this.needed = 0
        this.total = 0
    }

    public init(message: String, replied: Int64, needed: Int64, total: Int64) {
        super(message)
        this.replied = replied
        this.needed = needed
        this.total = total
    }
}

/** 需要的副本数（含本节点）："majority" = ⌊n/2⌋ + 1，"all" = n，"local" = 1 */
func requiredReplicas(total: Int64, mode: String): Int64 {
    if (mode.startsWith("mincap:")) {
        let n = Int64.parse(mode[7..])
        // 视图里的副本不够时按实际数量处理；至少 1（本节点）
        return if (n > total) { total } else if (n < 1) { 1 } else { n }
    }
    match (mode) {
        case "majority" => total / 2 + 1
        case "all" => total
        case _ => 1
    }
}

class ConsistentUpdate <: Message {
    let key: String
    let initial: ReplicatedValue
    let modify: (ReplicatedValue) -> ReplicatedValue
    let mode: String
    let timeout: Duration
    let promise: TypedPromise<Unit>

    init(key: String, initial: ReplicatedValue, modify: (ReplicatedValue) -> ReplicatedValue, mode: String,
        timeout: Duration, promise: TypedPromise<Unit>) {
        this.key = key
        this.initial = initial
        this.modify = modify
        this.mode = mode
        this.timeout = timeout
        this.promise = promise
    }

    public func messageType(): String {
        "ReplicatorConsistentUpdate"
    }
}

class ConsistentRead <: Message {
    let key: String
    let mode: String
    let timeout: Duration
    let promise: TypedPromise<Option<ReplicatedValue>>

    init(key: String, mode: String, timeout: Duration, promise: TypedPromise<Option<ReplicatedValue>>) {
        this.key = key
        this.mode = mode
        this.timeout = timeout
        this.promise = promise
    }

    public func messageType(): String {
        "ReplicatorConsistentRead"
    }
}

class OpTimeout <: Message {
    let id: Int64

    init(id: Int64) {
        this.id = id
    }

    public func messageType(): String {
        "ReplicatorOpTimeout"
    }
}

/** 进行中的一致性读写：已回应的副本、读到的合并值 */
class PendingOp {
    let id: Int64
    let key: String
    let needed: Int64
    let total: Int64
    let replied = HashSet<String>()
    // 本次操作实际发往的节点集合：只接受这些节点的确认，挡住"非目标节点伪造 WA 提前满足多数派"（P1-8）
    let targets = HashSet<String>()
    var merged: Option<ReplicatedValue>
    let writePromise: Option<TypedPromise<Unit>>
    let readPromise: Option<TypedPromise<Option<ReplicatedValue>>>

    init(id: Int64, key: String, needed: Int64, total: Int64, merged: Option<ReplicatedValue>,
        writePromise: Option<TypedPromise<Unit>>, readPromise: Option<TypedPromise<Option<ReplicatedValue>>>) {
        this.id = id
        this.key = key
        this.needed = needed
        this.total = total
        this.merged = merged
        this.writePromise = writePromise
        this.readPromise = readPromise
    }
}

func ignoreOutcome(_: Bool): Unit {}

let MONO_EPOCH = MonoTime.now()

func monotonicNow(): Int64 {
    (MonoTime.now() - MONO_EPOCH).toMilliseconds()
}

/** 屏障：Replicator 按顺序处理到这里时回调（之前提交的本地更新都已生效） */
class UpdateBarrier <: Message {
    let callback: () -> Unit

    init(callback: () -> Unit) {
        this.callback = callback
    }

    public func messageType(): String {
        "ReplicatorUpdateBarrier"
    }
}

class GossipTick <: Message {
    public func messageType(): String {
        "ReplicatorGossipTick"
    }
}

/** 断档请求的重试：请求或回应丢失、来源之后又没有新增量时，不必等下一轮反熵 */
class GapRetry <: Message {
    let gapKey: String
    let originAddr: String
    let key: String

    init(gapKey: String, originAddr: String, key: String) {
        this.gapKey = gapKey
        this.originAddr = originAddr
        this.key = key
    }

    public func messageType(): String {
        "ReplicatorGapRetry"
    }
}

/** 断档请求最多重试几次（来源可能已宕机；之后交给反熵） */
let GAP_RETRY_LIMIT = 5

/** 更新完成信号（update 的同步版本使用） */
class SyncSignal {
    let lock = Mutex()
    let cond: Condition
    var done = false
    var error: Option<Exception> = None

    init() {
        cond = synchronized(lock) { lock.condition() }
    }

    func complete(e: Option<Exception>): Unit {
        synchronized(lock) {
            done = true
            error = e
            cond.notifyAll()
        }
    }

    func await(timeout: Duration): Bool {
        synchronized(lock) {
            let deadline = MonoTime.now() + timeout
            while (!done) {
                let left = deadline - MonoTime.now()
                if (left <= Duration.Zero) {
                    return false
                }
                cond.wait(timeout: left)
            }
            if (let Some(e) <- error) {
                throw e
            }
            true
        }
    }
}

/**
 * Replicator 的共享状态：Actor 写入，任意线程读取。
 *
 * 锁只保护这里的容器（键 → 值的引用、订阅表、对等节点、统计），持锁时间与值的大小无关：
 * 存进 values 的 ReplicatedValue 是深度不可变的（CRDT 的 add / remove / merge 都返回新实例，
 * 内部 HashMap 构造完后不再写），经这把锁发布后，任意线程在锁外并发读取、遍历、合并、编码
 * 都没有数据竞争。
 *
 * 历史（N0 / E43）：3e48028、4157d01 把 merge、encode、digest 全部挪进锁内、get() 改为编码再解码的副本，
 * 认为"锁外并发遍历 HashMap"导致 SIGSEGV。E43 复核：同一批对象 9 线程并发 merge / 编码、
 * 叠加四种 GC 配置连跑 50 轮无一次崩溃，旧写法也一样；锁内遍历反而让读线程长时间占锁、
 * 压住 Actor 的写入（并行跑集群套件时 testConcurrentReadsDuringLocalUpdates 因此超时）。见计划 §3.7 第 13 批。
 */
class ReplicaStore {
    let lock = Mutex()
    let values = HashMap<String, ReplicatedValue>()
    let subscribers = HashMap<String, ArrayList<(ReplicatedValue) -> Unit>>()
    let peers = ArrayList<NetworkAddress>()
    var gossipsSent: Int64 = 0
    var mergesReceived: Int64 = 0
    var decodeErrors: Int64 = 0
    var bytesSent: Int64 = 0
    var digestRounds: Int64 = 0
    // delta 传播（E64）：关闭时每次更新推送整值（对照与排障用）
    var deltaEnabled: Bool = true
    var deltaPushes: Int64 = 0
    var fullPushes: Int64 = 0
    var deltaGaps: Int64 = 0
    var deltasApplied: Int64 = 0
    // pruning（E64）：每个键的标记（被移除节点 -> 标记，标记不可变）；已移除节点 -> 得知的单调时间（毫秒）
    let pruning = HashMap<String, HashMap<String, PruningMarker>>()
    let removedNodes = HashMap<String, Int64>()
    var membership: Option<PruningMembership> = None
    var acceptsReplica: Option<(String, UInt64) -> Bool> = None
    var rejectedFrames: Int64 = 0
    var pruningTtl: Duration = DEFAULT_PRUNING_MARKER_TTL
    var pruningInterval: Duration = DEFAULT_PRUNING_INTERVAL
    var pruningDissemination: Duration = DEFAULT_PRUNING_DISSEMINATION
    var pruningInitialized: Int64 = 0
    var pruningPerformed: Int64 = 0
}

/**
 * 一次写入/合并提交后的通知项：锁内取好的快照（before / next 均为不可变值）。
 * 用户回调必须在锁外执行——回调可能很慢，不能压住并发读线程。
 */
class AppliedChange {
    let before: Option<ReplicatedValue>
    let next: ReplicatedValue
    let subs: Array<(ReplicatedValue) -> Unit>

    init(before: Option<ReplicatedValue>, next: ReplicatedValue, subs: Array<(ReplicatedValue) -> Unit>) {
        this.before = before
        this.next = next
        this.subs = subs
    }
}

/** 本地更新一次提交的全部结果：订阅通知、编码与网络推送都在锁外据此完成（DA8 合并临界区） */
class LocalCommit {
    let key: String
    let applied: AppliedChange
    let payload: ReplicatedDelta
    let seq: Int64
    let peers: Array<NetworkAddress>
    let markers: Option<HashMap<String, PruningMarker>>

    init(key: String, applied: AppliedChange, payload: ReplicatedDelta, seq: Int64,
        peers: Array<NetworkAddress>, markers: Option<HashMap<String, PruningMarker>>) {
        this.key = key
        this.applied = applied
        this.payload = payload
        this.seq = seq
        this.peers = peers
        this.markers = markers
    }
}

