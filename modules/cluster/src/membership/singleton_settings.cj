/*
 * CActor Cluster - 集群单例（P2-20 拆分文件）
 *
 * 原 singleton.cj（1017 行）拆为同包两个文件，公开 API 不变：
 * - singleton_settings.cj  内部消息、ClusterSingletonSettings 与健康结构
 * - singleton.cj           SingletonManager 与 ClusterSingleton 入口
 */
package cactor_cluster.membership
import std.sync.*
import std.time.*
import std.convert.*
import std.sort.*
import std.collection.*
import cactor.api.{CActorSystem}
import cactor_core.actor.{Actor, ActorContext, ActorRef, Terminated, PoisonPill}
import cactor_core.message.{Message, MessageResult, StringMessage}
import cactor_foundation.network.{NetworkAddress}
import cactor_foundation.logging.{Logging}
import cactor_foundation.detector.{monotonicMillis}
import cactor_foundation.coordination.{Lease}
import cactor_remote.{SimpleRemoteManager, RemoteActorRef, parseRemoteSender}
import cactor_cluster.ddata.{FieldWriter, FieldReader}
import cactor_core.typed.{TypedPromise}

class SingletonTick <: Message {
    public func messageType(): String {
        "SingletonTick"
    }
}

class ProxyEnvelope <: Message {
    let payload: Message
    let sender: Option<ActorRef>

    init(payload: Message, sender: Option<ActorRef>) {
        this.payload = payload
        this.sender = sender
    }

    public func messageType(): String {
        "SingletonProxyEnvelope"
    }
}

/** 其他节点管理器发来的 HandOver 控制消息（本节点内传递，文本经 singleton-ctl-<名称> 入口送达） */
class SingletonControl <: Message {
    let text: String

    init(text: String) {
        this.text = text
    }

    public func messageType(): String {
        "SingletonControl"
    }
}

class SingletonShared {
    let lock = Mutex()
    var runningHere = false
    var startCount: Int64 = 0
    var location: Option<String> = None
    var dropped: Int64 = 0
    var handOvers: Int64 = 0
    var leaseHeld = false
    var leaseAttempts: Int64 = 0
    var leaseFailures: Int64 = 0
    var leaseLost: Int64 = 0
    // HandOver 等待的观测数据（管理器每个 tick 刷新，见 SingletonHandOverHealth）
    var handOverWaiting = false
    var handOverWaitedMs: Int64 = 0
    var handOverSlow = false
    var handOverPending: Array<String> = Array<String>()
    var handOverUnreachable: Array<String> = Array<String>()
    var handOverSlowWarnings: Int64 = 0
}

/** 租约获取结果（获取在独立线程上执行，结果回送管理器） */
class SingletonLeaseResult <: Message {
    let attempt: Int64
    let acquired: Bool
    let failure: Option<Exception>

    init(attempt: Int64, acquired: Bool, failure: Option<Exception>) {
        this.attempt = attempt
        this.acquired = acquired
        this.failure = failure
    }

    public func messageType(): String {
        "SingletonLeaseResult"
    }
}

/** 租约丢失（租约内部线程回调后发给管理器） */
class SingletonLeaseLost <: Message {
    let attempt: Int64
    let reason: Option<Exception>

    init(attempt: Int64, reason: Option<Exception>) {
        this.attempt = attempt
        this.reason = reason
    }

    public func messageType(): String {
        "SingletonLeaseLost"
    }
}

/**
 * ClusterSingleton 设置（不可变，withXxx 返回新值）。
 *   - bufferSize：位置未知时代理缓冲的消息数（默认 1000）。
 *   - lease：可选租约（默认无，行为与之前完全相同）。每个节点传入自己的 Lease 对象：同一个 leaseName、各自唯一的 ownerName。
 *   - leaseRetryMin / leaseRetryMax：获取失败后的指数退避区间（默认 200 ms ~ 5 s，对标 Akka lease-retry-interval）。
 *   - handOverWarnAfter：HandOver 等待超过该时长开始告警（每过一个窗口再告警一次），并计入
 *     ClusterSingleton.handOverHealth 的 slow（默认 10 s）。只影响观测，不影响正确性：
 *     最老成员仍会一直等每个 Up / Leaving / Exiting 成员确认，绝不因等久了就启动实例（否则可能两个实例同时运行）。
 *
 * 默认 downing 是 KeepMajority（稳定 7 s 后把少数派一侧的不可达成员 down 掉），被 down 的成员不再阻止 HandOver；
 * 在被 down 之前（约 7 s + 故障检测）单例暂不启动。显式配置 NoDowning 时，网络断开的成员一直是「不可达但 Up」，
 * HandOver 会一直等它，单例在它恢复或被手动 down 之前不会启动——此时请配置 SBR
 * （DowningStrategy.KeepMajority / KeepOldest / StaticQuorum），或由运维根据 handOverHealth 手动 down。
 */
public struct ClusterSingletonSettings {
    public let bufferSize: Int64
    public let lease: Option<Lease>
    public let leaseRetryMin: Duration
    public let leaseRetryMax: Duration
    public let handOverWarnAfter: Duration

    public init() {
        this(1000, None<Lease>, Duration.millisecond * 200, Duration.second * 5)
    }

    public init(bufferSize: Int64, lease: Option<Lease>, leaseRetryMin: Duration, leaseRetryMax: Duration) {
        this(bufferSize, lease, leaseRetryMin, leaseRetryMax, Duration.second * 10)
    }

    public init(bufferSize: Int64, lease: Option<Lease>, leaseRetryMin: Duration, leaseRetryMax: Duration,
        handOverWarnAfter: Duration) {
        if (bufferSize <= 0) {
            throw IllegalArgumentException("单例缓冲区大小必须为正：${bufferSize}")
        }
        if (leaseRetryMin <= Duration.Zero || leaseRetryMax < leaseRetryMin) {
            throw IllegalArgumentException("租约重试间隔必须为正且 max >= min")
        }
        if (handOverWarnAfter <= Duration.Zero) {
            throw IllegalArgumentException("handOverWarnAfter 必须为正：${handOverWarnAfter}")
        }
        this.bufferSize = bufferSize
        this.lease = lease
        this.leaseRetryMin = leaseRetryMin
        this.leaseRetryMax = leaseRetryMax
        this.handOverWarnAfter = handOverWarnAfter
    }

    public func withBufferSize(n: Int64): ClusterSingletonSettings {
        ClusterSingletonSettings(n, lease, leaseRetryMin, leaseRetryMax, handOverWarnAfter)
    }

    public func withLease(l: Lease): ClusterSingletonSettings {
        ClusterSingletonSettings(bufferSize, Some(l), leaseRetryMin, leaseRetryMax, handOverWarnAfter)
    }

    public func withoutLease(): ClusterSingletonSettings {
        ClusterSingletonSettings(bufferSize, None<Lease>, leaseRetryMin, leaseRetryMax, handOverWarnAfter)
    }

    public func withLeaseRetry(min: Duration, max: Duration): ClusterSingletonSettings {
        ClusterSingletonSettings(bufferSize, lease, min, max, handOverWarnAfter)
    }

    /** HandOver 告警阈值（见 handOverWarnAfter），其余不变 */
    public func withHandOverWarnAfter(d: Duration): ClusterSingletonSettings {
        ClusterSingletonSettings(bufferSize, lease, leaseRetryMin, leaseRetryMax, d)
    }
}

/**
 * 单例 HandOver 的健康度快照（运维观测，G1-2）。
 *
 * 最老成员启动实例前必须收齐其他每个 Up / Leaving / Exiting 成员的 HANDOVER_DONE（单活不依赖视图收敛），
 * 因此这里不设超时强启——只把"卡了多久、在等谁"变成可查询、可告警的数据：
 *   - `waiting`：本节点是否正在等待 HandOver 确认；
 *   - `waitedMs`：本轮已等待多久（不在等待时为 0）；
 *   - `slow`：是否已超过 ClusterSingletonSettings.handOverWarnAfter；
 *   - `pendingMembers`：还没确认的成员地址（排序）；
 *   - `unreachablePending`：其中当前不可达的成员——默认 KeepMajority 会在稳定窗口后 down 掉少数派一侧，
 *     显式 NoDowning 下它们不会被自动 down，需要运维处理；
 *   - `slowWarnings`：累计告警次数（每过一个阈值窗口 +1）。
 */
public struct SingletonHandOverHealth <: ToString {
    public let waiting: Bool
    public let waitedMs: Int64
    public let slow: Bool
    public let pendingMembers: Array<String>
    public let unreachablePending: Array<String>
    public let slowWarnings: Int64

    public init(waiting: Bool, waitedMs: Int64, slow: Bool, pendingMembers: Array<String>,
        unreachablePending: Array<String>, slowWarnings: Int64) {
        this.waiting = waiting
        this.waitedMs = waitedMs
        this.slow = slow
        this.pendingMembers = pendingMembers
        this.unreachablePending = unreachablePending
        this.slowWarnings = slowWarnings
    }

    public func toString(): String {
        "SingletonHandOverHealth(等待 ${waiting}, ${waitedMs} ms, 慢 ${slow}, 未确认 ${String.join(pendingMembers, delimiter: ",")}, " +
            "其中不可达 ${String.join(unreachablePending, delimiter: ",")}, 告警 ${slowWarnings})"
    }
}

/** 成员离开方式（集群事件经回调转给管理器） */
class SingletonMemberEvent <: Message {
    let address: String
    // "graceful"（Leaving / Exiting）、"downed"、"removed"、"up"（同址新实例）
    let kind: String

    init(address: String, kind: String) {
        this.address = address
        this.kind = kind
    }

    public func messageType(): String {
        "SingletonMemberEvent"
    }
}

/** 一次获取：等待这些成员回 HANDOVER_DONE */
class SingletonAcquisition {
    let round: Int64
    let pending: HashSet<String>
    var lastSentMs: Int64 = -1
    // 正常离开后已被移除的成员：从何时起不在成员表里（超过宽限期不再等）
    let goneSince = HashMap<String, Int64>()
    // 本轮开始等待的时刻与上次告警时已等待的时长（毫秒，-1 = 还没告警过）
    let startedMs: Int64
    var lastWarnMs: Int64 = -1

    init(round: Int64, pending: HashSet<String>) {
        this.round = round
        this.pending = pending
        this.startedMs = monotonicMillis()
    }
}

let SINGLETON_HANDOVER_RESEND_MS: Int64 = 200
/** 正常离开后已被移除、却一直没有回应的成员最多等多久（它的进程多半已退出） */
public let SINGLETON_HANDOVER_GRACE_MS: Int64 = 10000

/** 成员地址排序后返回（告警与健康度输出稳定，便于比对） */
func sortedMembers(set: HashSet<String>): Array<String> {
    let l = ArrayList<String>(set)
    sort(l)
    l.toArray()
}

func singletonEndpoint(name: String): String {
    "singleton-${name}"
}

func singletonControlEndpoint(name: String): String {
    "singleton-ctl-${name}"
}

