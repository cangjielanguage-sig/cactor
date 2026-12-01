/*
 * CActor Cluster - Cluster Singleton（对标 Akka Cluster Singleton）
 *
 * 整个集群中只运行一个实例，位于最老的 Up 成员上（upNumber 最小）。
 * - 选择最老成员时不排除不可达成员：网络分区不会让另一侧再启动一个实例；
 *   只有原节点离开（Leaving）、被 down 或被移除后，实例才会在下一个最老的成员上启动。
 *   因此宕机节点需要被 down 掉（默认 KeepMajority 自动完成；显式 NoDowning 时需手动 down 或配置 SBR，见 sbr.cj）。
 * - HandOver 握手（对标 Akka HandOverToMe / HandOverDone，N16）：成为最老成员的节点先向其他每个
 *   Up / Leaving / Exiting 成员发 HANDOVER_TO_ME，对方若运行着实例就发 PoisonPill（先处理完邮箱里的消息），
 *   实例终止后回 HANDOVER_DONE；收齐才启动新实例。任何时刻最多一个实例，即使旧实例停止得很慢。
 *   已 down 的成员不需要回应（down 的节点由 SBR 保证已自行停止）；正常离开（Leaving / Exiting）后被移除的成员
 *   进程通常还在、实例可能还在停止，继续等它回应，最多 SINGLETON_HANDOVER_GRACE_MS（10 s，对标 Akka 的
 *   hand-over-retry）。两种离开方式经集群事件区分：成员被移除前，所有可达节点都必定看到过它的 Exiting 或 Down。
 *   收到请求的节点无条件让出（放弃自己的获取），视图暂时不一致时只影响可用性、不会出现两个实例。
 *   代价（G1-2 / G1-11）：不可达但仍 Up 的成员同样要确认。默认 downing 是 KeepMajority（稳定 7 s 后把少数派一侧的
 *   不可达成员 down 掉），被 down 的成员不再阻止 HandOver；在被 down 之前（约 7 s + 故障检测）单例暂不启动。
 *   显式配置 NoDowning 时它不会被自动 down，HandOver 会一直等，单例在它恢复或被手动 down 之前不启动。
 *   等待超过 handOverWarnAfter 记 WARN（按窗口重复）并经 handOverHealth() 暴露在等谁、其中谁不可达；
 *   显式 NoDowning 下请配置 SBR（见 sbr.cj），不要指望超时强启。
 * - 每个节点都可以通过 proxy 发送消息：消息先进本节点的管理器，本节点运行着实例就直接投递，
 *   否则经远程发给最老成员的管理器（入口 singleton-<名称>）；对方正在握手时由它缓冲，实例启动后按序投递。
 *   还不知道实例在哪里时先缓冲（默认最多 1000 条，超出丢弃最早的）。
 * - 实例所在成员不可达、或发送失败（连接被拒绝等）时，消息留在缓冲区按顺序重试，成员被 down 后发往新位置。
 * - 投递仍是至多一次：已写入连接、但对方在处理前宕机的消息会丢失，需要可靠性时由业务层确认重发。
 * - 透传 sender（E12′，N16）：tell(message, sender) / ask 的发送方随缓冲与远程发送保留，实例 context.reply 即可回复。
 * - 实例自己停止（例如异常后被停止）时，管理器在下一轮重新获取并启动新实例。
 * - 租约（DA4，对标 Akka singleton use-lease，默认关闭）：以上保证都建立在成员视图之上；非对称分区、长停顿、
 *   手动 / 错误 down 后旧宿主仍在运行时，两侧都可能认为自己最老。配置 ClusterSingletonSettings.withLease 后，
 *   HandOver 完成还不够，必须再获取租约（在独立线程上执行，结果以消息回送）才启动实例；获取失败按指数退避重试，
 *   绝不因等待超时而强行启动。持有期间租约丢失（续约被拒 / 超出有效期 / 后端撤销）立即停止实例（不等邮箱处理完：
 *   此时可能已有新持有者），之后仍是最老成员时重新获取。移交时旧实例终止后先释放租约再回 HANDOVER_DONE，
 *   新宿主可立即获取。租约只保证"自认为持有"的时段不重叠，持久化写入还应经 fencing token 校验
 *   （cactor_persistence.FencedEventStore / FencedDurableStateStore）。
 */
package cactor_cluster.membership

import std.sync.*
import std.time.*
import std.collection.*
import std.convert.*
import std.sort.*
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

class SingletonManager <: Actor {
    let cluster: Cluster
    let system: CActorSystem
    let remote: SimpleRemoteManager
    let singletonName: String
    let factory: () -> Actor
    let bufferSize: Int64
    let shared: SingletonShared
    let lease: Option<Lease>
    let leaseRetryMinMs: Int64
    let leaseRetryMaxMs: Int64
    let handOverWarnMs: Int64
    // 租约状态：本管理器视角下是否持有、是否有获取在途、第几次获取（迟到的结果 / lost 信号按它过滤）
    var leaseHeld = false
    var leaseAcquiring = false
    var leaseAttempt: Int64 = 0
    var leaseNextAttemptMs: Int64 = 0
    var leaseBackoffMs: Int64 = 0
    var selfRef: Option<ActorRef> = None
    var instance: Option<ActorRef> = None
    // 正在停止的实例（已发 PoisonPill、等 Terminated）与等它停止后要回 DONE 的请求方
    var stopping: Option<ActorRef> = None
    let doneOwed = HashMap<String, Int64>()
    var acquisition: Option<SingletonAcquisition> = None
    var nextRound: Int64 = 0
    var generation: Int64 = 0
    let buffer = ArrayList<ProxyEnvelope>()
    // 地址 -> 是否正常离开（true：Leaving / Exiting；false：被 down）
    let departures = HashMap<String, Bool>()
    let log = Logging.logger("cactor.cluster.singleton")

    init(cluster: Cluster, system: CActorSystem, remote: SimpleRemoteManager, singletonName: String,
        factory: () -> Actor, settings: ClusterSingletonSettings, shared: SingletonShared) {
        this.cluster = cluster
        this.system = system
        this.remote = remote
        this.singletonName = singletonName
        this.factory = factory
        this.bufferSize = settings.bufferSize
        this.shared = shared
        this.lease = settings.lease
        this.leaseRetryMinMs = settings.leaseRetryMin.toMilliseconds()
        this.leaseRetryMaxMs = settings.leaseRetryMax.toMilliseconds()
        this.leaseBackoffMs = settings.leaseRetryMin.toMilliseconds()
        this.handOverWarnMs = settings.handOverWarnAfter.toMilliseconds()
    }

    public prop name: String {
        get() { "singleton-manager" }
    }

    public prop description: String {
        get() { "cluster singleton manager" }
    }

    public func onStarted(context: ActorContext): Unit {
        selfRef = Some(context.self)
        context.timers.startTimerWithFixedDelay("check", SingletonTick(), Duration.millisecond * 50)
    }

    public func postStop(): Unit {
        if (let Some(ref) <- instance) {
            system.stop(ref)
            instance = None
        }
        synchronized(shared.lock) {
            shared.runningHere = false
        }
        // 管理器停止（节点离开 / 关闭）：实例已停，交还租约让新宿主不必等 ttl 过期
        releaseLease()
    }

    public func receive(message: Message, context: ActorContext): MessageResult {
        match (message) {
            case _: SingletonTick =>
                evaluate(context)
                publishHandOverHealth()
                flush()
            case p: ProxyEnvelope =>
                buffer.add(p)
                if (buffer.size > bufferSize) {
                    buffer.remove(at: 0)
                    synchronized(shared.lock) {
                        shared.dropped++
                    }
                }
                flush()
            case c: SingletonControl => onControl(c.text, context)
            case e: SingletonMemberEvent =>
                match (e.kind) {
                    case "graceful" => departures[e.address] = true
                    case "downed" => departures[e.address] = false
                    case "up" => departures.remove(e.address)
                    case _ => ()
                }
            case t: Terminated => onTerminated(t.actor, context)
            case r: SingletonLeaseResult => onLeaseResult(r, context)
            case l: SingletonLeaseLost => onLeaseLost(l.attempt, l.reason, context)
            case _ => return MessageResult.Unhandled
        }
        MessageResult.Handled
    }

    /** 实例应在的成员：最老的 Up 成员（不排除不可达成员） */
    private func targetLocation(): Option<String> {
        if (cluster.isTerminated()) {
            return None
        }
        var best: Option<Member> = None
        for (m in cluster.members()) {
            if (m.status != MemberStatus.Up) {
                continue
            }
            match (best) {
                case Some(b) where b.isOlderThan(m) => ()
                case _ => best = Some(m)
            }
        }
        match (best) {
            case Some(m) => Some(m.address)
            case None => None<String>
        }
    }

    /** 可能运行着实例、需要确认已停止的成员：除自己以外的 Up / Leaving / Exiting 成员 */
    private func askSet(): HashSet<String> {
        let s = HashSet<String>()
        for (m in cluster.members()) {
            if (m.address == cluster.selfAddress) {
                continue
            }
            let mayRun = match (m.status) {
                case Up | Leaving | Exiting => true
                case _ => false
            }
            if (mayRun) {
                s.add(m.address)
            }
        }
        s
    }

    private func evaluate(context: ActorContext): Unit {
        let target = targetLocation()
        synchronized(shared.lock) {
            shared.location = target
        }
        if (target != Some(cluster.selfAddress)) {
            // 不再是（或还不是）最老成员：放弃获取；运行着实例就让它停止（先处理完邮箱）
            acquisition = None
            if (instance.isSome()) {
                log.info("Singleton ${singletonName} 从 ${cluster.selfAddress} 移交")
                beginStop(context)
            } else if (stopping.isNone()) {
                // 已不是最老成员且没有实例在跑：持有的租约交还（例如获取成功的结果到达时已不再是目标）
                releaseLease()
            }
            return
        }
        if (instance.isSome()) {
            // 本地视角下租约已失效而 lost 回调尚未到达（例如回调线程被饿死）：同样立即停止
            if (let Some(l) <- lease) {
                if (leaseHeld && !l.checkLease()) {
                    onLeaseLost(leaseAttempt, None<Exception>, context)
                }
            }
            return
        }
        if (stopping.isSome()) {
            // 自己的旧实例还在停止（它终止后下一轮再获取）
            return
        }
        let asked = askSet()
        let acq = match (acquisition) {
            case Some(a) => a
            case None =>
                nextRound++
                let a = SingletonAcquisition(nextRound, asked)
                acquisition = Some(a)
                a
        }
        // 不再需要回应的成员：已 down；或已被移除且不是正常离开的；或正常离开后移除、超过宽限期仍无回应
        let statuses = HashMap<String, MemberStatus>()
        for (m in cluster.members()) {
            statuses[m.address] = m.status
        }
        let now0 = monotonicMillis()
        let gone = ArrayList<String>()
        for (p in acq.pending) {
            match (statuses.get(p)) {
                case Some(st) where st == MemberStatus.Down => gone.add(p)
                case Some(_) => acq.goneSince.remove(p)
                case None =>
                    if (departures.get(p) == Some(true)) {
                        let since = match (acq.goneSince.get(p)) {
                            case Some(t) => t
                            case None =>
                                acq.goneSince[p] = now0
                                now0
                        }
                        if (now0 - since >= SINGLETON_HANDOVER_GRACE_MS) {
                            log.warn("Singleton ${singletonName}：${p} 离开后 ${SINGLETON_HANDOVER_GRACE_MS} ms 没有确认移交，按已停止处理")
                            gone.add(p)
                        }
                    } else {
                        gone.add(p)
                    }
            }
        }
        for (p in gone) {
            acq.pending.remove(p)
        }
        if (acq.pending.isEmpty()) {
            startWhenLeased(context)
            return
        }
        let now = monotonicMillis()
        warnIfHandOverSlow(acq, now)
        if (acq.lastSentMs < 0 || now - acq.lastSentMs >= SINGLETON_HANDOVER_RESEND_MS) {
            acq.lastSentMs = now
            for (p in acq.pending) {
                sendControl(p, "HO", acq.round)
            }
        }
    }

    /**
     * HandOver 等待超过阈值时告警，每过一个阈值窗口再告警一次（一次性的 warn 在长时间故障里会被后续日志淹没）。
     * 只告警不强启：未确认的成员可能还运行着实例，提前启动就是双活。
     */
    private func warnIfHandOverSlow(acq: SingletonAcquisition, now: Int64): Unit {
        let waited = now - acq.startedMs
        if (waited < handOverWarnMs || (acq.lastWarnMs >= 0 && waited - acq.lastWarnMs < handOverWarnMs)) {
            return
        }
        acq.lastWarnMs = waited
        synchronized(shared.lock) {
            shared.handOverSlowWarnings++
        }
        let unreachable = HashSet<String>(cluster.state().unreachable)
        let pending = sortedMembers(acq.pending)
        let blocked = ArrayList<String>()
        for (p in pending) {
            if (unreachable.contains(p)) {
                blocked.add(p)
            }
        }
        let hint = if (blocked.isEmpty()) {
            "（这些节点需要创建同名 ClusterSingleton 且网络可达）"
        } else {
            "，其中不可达：${blocked.toArray()}——不可达成员被 down 之前不会被跳过；" +
                "当前 downing 为 ${downingName(cluster.downingStrategy())}，显式 NoDowning 下请手动 down 或配置 SBR"
        }
        log.warn("Singleton ${singletonName} 在 ${cluster.selfAddress} 的 HandOver 已等待 ${waited} ms，仍未确认的成员：${pending}${hint}")
    }

    /** 把 HandOver 等待状态写进共享区：告警之外，运维还能经 ClusterSingleton.handOverHealth 查询卡在等谁 */
    private func publishHandOverHealth(): Unit {
        match (acquisition) {
            case Some(a) where !a.pending.isEmpty() =>
                let waited = monotonicMillis() - a.startedMs
                let unreachable = HashSet<String>(cluster.state().unreachable)
                let pending = sortedMembers(a.pending)
                let blocked = ArrayList<String>()
                for (p in pending) {
                    if (unreachable.contains(p)) {
                        blocked.add(p)
                    }
                }
                synchronized(shared.lock) {
                    shared.handOverWaiting = true
                    shared.handOverWaitedMs = waited
                    shared.handOverSlow = waited >= handOverWarnMs
                    shared.handOverPending = pending
                    shared.handOverUnreachable = blocked.toArray()
                }
            case _ =>
                synchronized(shared.lock) {
                    shared.handOverWaiting = false
                    shared.handOverWaitedMs = 0
                    shared.handOverSlow = false
                    shared.handOverPending = Array<String>()
                    shared.handOverUnreachable = Array<String>()
                }
        }
    }

    private func onControl(text: String, context: ActorContext): Unit {
        let (kind, round, from) = try {
            let r = FieldReader(text)
            (r.next(), r.nextInt(), r.next())
        } catch (_: Exception) {
            return
        }
        match (kind) {
            case "HO" =>
                // 对方要接手：无条件让出（放弃自己的获取），实例停止后回 DONE
                acquisition = None
                if (instance.isSome()) {
                    beginStop(context)
                }
                if (stopping.isSome()) {
                    doneOwed[from] = round
                } else {
                    sendControl(from, "HD", round)
                }
            case "HD" =>
                if (let Some(a) <- acquisition) {
                    if (a.round == round) {
                        a.pending.remove(from)
                        if (a.pending.isEmpty() && instance.isNone() && stopping.isNone() &&
                            targetLocation() == Some(cluster.selfAddress)) {
                            startWhenLeased(context)
                        }
                    }
                }
            case _ => ()
        }
    }

    private func onTerminated(ref: ActorRef, context: ActorContext): Unit {
        if (let Some(s) <- stopping) {
            if (s.path.toString() == ref.path.toString()) {
                stopping = None
                // 先交还租约再回 DONE：新宿主收齐 DONE 后马上就能获取，不必等 ttl 过期
                if (targetLocation() != Some(cluster.selfAddress)) {
                    releaseLease()
                }
                for ((to, round) in doneOwed) {
                    sendControl(to, "HD", round)
                }
                doneOwed.clear()
                return
            }
        }
        if (let Some(i) <- instance) {
            if (i.path.toString() == ref.path.toString()) {
                // 实例自己停止了：下一轮重新获取并启动
                log.warn("Singleton ${singletonName} 在 ${cluster.selfAddress} 上意外停止，将重新启动")
                instance = None
                synchronized(shared.lock) {
                    shared.runningHere = false
                }
            }
        }
    }

    /** HandOver 已完成：没有配置租约直接启动；否则持有租约才启动，未持有时发起（或按退避等待下一次）获取 */
    private func startWhenLeased(context: ActorContext): Unit {
        let l = match (lease) {
            case Some(x) => x
            case None =>
                startInstance(context)
                return
        }
        if (leaseHeld) {
            if (l.checkLease()) {
                startInstance(context)
                return
            }
            onLeaseLost(leaseAttempt, None<Exception>, context)
        }
        if (leaseAcquiring || monotonicMillis() < leaseNextAttemptMs) {
            return
        }
        let me = match (selfRef) {
            case Some(r) => r
            case None => return
        }
        leaseAcquiring = true
        leaseAttempt++
        let attempt = leaseAttempt
        synchronized(shared.lock) {
            shared.leaseAttempts++
        }
        // 获取可能访问外部存储（阻塞）：放到独立线程，结果与 lost 信号都以消息回送，管理器状态只在自己的线程上改
        spawn {
            let result = try {
                let ok = l.acquire({ reason => me.tell(SingletonLeaseLost(attempt, reason)) })
                SingletonLeaseResult(attempt, ok, None<Exception>)
            } catch (e: Exception) {
                SingletonLeaseResult(attempt, false, Some(e))
            }
            me.tell(result)
        }
    }

    private func onLeaseResult(r: SingletonLeaseResult, context: ActorContext): Unit {
        if (r.attempt != leaseAttempt) {
            // 已作废的获取（期间释放过或管理器已不需要）：真拿到了也立即交还
            if (r.acquired && !leaseHeld) {
                if (let Some(l) <- lease) {
                    try {
                        l.release()
                    } catch (_: Exception) {}
                }
            }
            return
        }
        leaseAcquiring = false
        if (r.acquired) {
            leaseHeld = true
            leaseBackoffMs = leaseRetryMinMs
            synchronized(shared.lock) {
                shared.leaseHeld = true
            }
            log.info("Singleton ${singletonName} 在 ${cluster.selfAddress} 获得租约")
            // 仍是目标且握手已完成则立即启动；否则 evaluate 会把租约交还
            evaluate(context)
            return
        }
        synchronized(shared.lock) {
            shared.leaseFailures++
        }
        let why = match (r.failure) {
            case Some(e) => "：${e}"
            case None => "（被其他持有者占用）"
        }
        log.info("Singleton ${singletonName} 在 ${cluster.selfAddress} 获取租约失败${why}，${leaseBackoffMs} ms 后重试")
        // 只退避、不超时强启：拿不到租约就不启动，宁可不可用也不双活
        leaseNextAttemptMs = monotonicMillis() + leaseBackoffMs
        leaseBackoffMs = min(leaseBackoffMs * 2, leaseRetryMaxMs)
    }

    private func onLeaseLost(attempt: Int64, reason: Option<Exception>, context: ActorContext): Unit {
        if (attempt != leaseAttempt || !leaseHeld) {
            return
        }
        leaseHeld = false
        synchronized(shared.lock) {
            shared.leaseHeld = false
            shared.leaseLost++
        }
        let why = match (reason) {
            case Some(e) => "${e}"
            case None => "本地有效期已过"
        }
        log.warn("Singleton ${singletonName} 在 ${cluster.selfAddress} 失去租约（${why}），立即停止实例")
        if (let Some(ref) <- instance) {
            // 不用 PoisonPill：新持有者可能已经启动，邮箱里剩下的消息不能再处理
            instance = None
            stopping = Some(ref)
            system.stop(ref)
            synchronized(shared.lock) {
                shared.runningHere = false
            }
        }
        leaseNextAttemptMs = monotonicMillis() + leaseBackoffMs
    }

    private func releaseLease(): Unit {
        if (let Some(l) <- lease) {
            leaseAttempt++ // 在途的获取结果与旧的 lost 信号都作废
            leaseAcquiring = false
            if (leaseHeld) {
                leaseHeld = false
                synchronized(shared.lock) {
                    shared.leaseHeld = false
                }
                try {
                    l.release()
                } catch (e: Exception) {
                    log.warn("Singleton ${singletonName} 释放租约失败（将在 ttl 后过期）：${e}")
                }
            }
        }
    }

    private func startInstance(context: ActorContext): Unit {
        acquisition = None
        generation++
        let ref = system.actorOf(factory,
            "singleton-${singletonName}-${generation}-${cluster.selfAddress.replace(":", "_").replace(".", "_")}")
        context.watch(ref)
        instance = Some(ref)
        log.info("Singleton ${singletonName} 在 ${cluster.selfAddress} 启动")
        synchronized(shared.lock) {
            shared.runningHere = true
            shared.startCount++
        }
        flush()
    }

    /** 让实例停止：PoisonPill 排在已入队的消息之后，邮箱里的消息先处理完（同 Akka 默认 terminationMessage） */
    private func beginStop(context: ActorContext): Unit {
        if (let Some(ref) <- instance) {
            instance = None
            stopping = Some(ref)
            ref.tell(PoisonPill())
            synchronized(shared.lock) {
                shared.runningHere = false
                shared.handOvers++
            }
        }
    }

    private func sendControl(to: String, kind: String, round: Int64): Unit {
        try {
            remote.sendControl(NetworkAddress.parse(to), singletonControlEndpoint(singletonName),
                StringMessage(FieldWriter().put(kind).put(round).put(cluster.selfAddress).done()))
        } catch (_: Exception) {
            // 对方不可达：获取方每 200 ms 重发；对方被 down 后不再需要它回应
        }
    }

    private func flush(): Unit {
        if (buffer.isEmpty()) {
            return
        }
        let target = synchronized(shared.lock) { shared.location }
        match ((target, instance)) {
            case (Some(t), Some(ref)) where t == cluster.selfAddress =>
                for (p in buffer) {
                    match (p.sender) {
                        case Some(s) => ref.tell(p.payload, s)
                        case None => ref.tell(p.payload)
                    }
                }
                buffer.clear()
            case (Some(t), _) where t != cluster.selfAddress =>
                // 实例所在成员已不可达（多半已宕机，等待被 down）：继续缓冲，down 后发往新位置
                for (u in cluster.state().unreachable) {
                    if (u == t) {
                        return
                    }
                }
                // 发给目标节点的管理器入口：对方正在握手时由它缓冲，不会因实例尚未启动而丢失
                let remoteRef = remote.remoteActorOf(NetworkAddress.parse(t), singletonEndpoint(singletonName))
                var sent: Int64 = 0
                for (p in buffer) {
                    try {
                        match (p.sender) {
                            case Some(s) => remoteRef.tell(p.payload, s)
                            case None => remoteRef.tell(p.payload)
                        }
                        sent++
                    } catch (e: Exception) {
                        // 发送失败（例如连接被拒绝）：这一条及之后的消息留在缓冲区，下一轮按顺序重试
                        log.warn("发送给 Singleton ${singletonName}@${t} 失败，稍后重试: ${e}")
                        break
                    }
                }
                buffer.remove(0..sent)
            case _ => () // 位置未知，或本节点是目标但实例还在握手中：继续缓冲
        }
    }
}

/**
 * 本节点上的 Singleton 管理器与代理。集群中每个节点都要创建（使用同样的 name 和 factory）。
 *
 * ```
 * let counter = ClusterSingleton(cluster, system, remote, "counter", { => CounterActor() })
 * counter.tell(StringMessage("inc"))      // 无论在哪个节点调用，都发给唯一的实例
 * ```
 */
public class ClusterSingleton {
    private let manager: ActorRef
    private let shared = SingletonShared()
    private let system: CActorSystem
    private let singletonName: String
    private let remote: SimpleRemoteManager
    private let singletonLease: Option<Lease>

    public init(cluster: Cluster, system: CActorSystem, remote: SimpleRemoteManager, name: String, factory: () -> Actor) {
        this(cluster, system, remote, name, factory, 1000)
    }

    public init(cluster: Cluster, system: CActorSystem, remote: SimpleRemoteManager, name: String, factory: () -> Actor,
        bufferSize: Int64) {
        this(cluster, system, remote, name, factory, ClusterSingletonSettings().withBufferSize(bufferSize))
    }

    /** 完整设置（例如 withLease 启用租约，DA4） */
    public init(cluster: Cluster, system: CActorSystem, remote: SimpleRemoteManager, name: String, factory: () -> Actor,
        settings: ClusterSingletonSettings) {
        this.system = system
        this.singletonName = name
        this.remote = remote
        this.singletonLease = settings.lease
        let sh = shared
        let mgr = system.actorOf({ => SingletonManager(cluster, system, remote, name, factory, settings, sh) },
            "singleton-manager-${name}-${cluster.selfAddress.replace(":", "_").replace(".", "_")}")
        this.manager = mgr
        // 其他节点代理发来的消息先进本节点管理器（保留远程发送方，实例 reply 可以送回）；HandOver 控制消息走单独入口
        let rm = remote
        remote.getReceiver().registerHandler(singletonEndpoint(name), { m: Message, from: Option<String> =>
            let sender: Option<ActorRef> = match (from) {
                case Some(f) => match (parseRemoteSender(f)) {
                    case Some((addr, n)) => Some(RemoteActorRef(rm, addr, n))
                    case None => None<ActorRef>
                }
                case None => None<ActorRef>
            }
            mgr.tell(ProxyEnvelope(m, sender))
        })
        remote.getReceiver().registerHandler(singletonControlEndpoint(name), { m: Message, _: Option<String> =>
            if (let Some(s) <- (m as StringMessage)) {
                mgr.tell(SingletonControl(s.getContent()))
            }
        })
        // 成员离开方式：移除前所有可达节点都会看到 Exiting 或 Down，事件可靠地区分"正常离开"与"被 down"
        cluster.subscribe({ e =>
            let ev: Option<SingletonMemberEvent> = match (e) {
                case ClusterEvent.MemberLeft(m) => Some(SingletonMemberEvent(m.address, "graceful"))
                case ClusterEvent.MemberExited(m) => Some(SingletonMemberEvent(m.address, "graceful"))
                case ClusterEvent.MemberDowned(m) => Some(SingletonMemberEvent(m.address, "downed"))
                case ClusterEvent.MemberJoined(m) => Some(SingletonMemberEvent(m.address, "up"))
                case _ => None<SingletonMemberEvent>
            }
            if (let Some(x) <- ev) {
                mgr.tell(x)
            }
        })
    }

    /** 发送给集群中唯一的实例（消息需要能被远程序列化，例如 StringMessage 或注册了编解码器的消息） */
    public func tell(message: Message): Unit {
        manager.tell(ProxyEnvelope(message, None<ActorRef>))
    }

    /** 带发送方发送（E12′）：实例用 context.reply 回复到 sender，实例在其他节点时回复经远程直接送回 */
    public func tell(message: Message, sender: ActorRef): Unit {
        manager.tell(ProxyEnvelope(message, Some(sender)))
    }

    /** 请求-响应（E12′）：实例 context.reply 的回复；timeout 内没有回复时以 TypedAskTimeoutException 失败 */
    public func ask(message: Message, timeout: Duration): TypedPromise<Message> {
        askVia("singleton ${singletonName}", timeout, { replyTo => tell(message, replyTo) })
    }

    /** 实例当前是否运行在本节点 */
    public func isRunningHere(): Bool {
        synchronized(shared.lock) {
            shared.runningHere
        }
    }

    /** 本节点上启动过实例的次数 */
    public func startCount(): Int64 {
        synchronized(shared.lock) {
            shared.startCount
        }
    }

    /** 本节点认为实例所在的成员地址 */
    public func location(): Option<String> {
        synchronized(shared.lock) {
            shared.location
        }
    }

    /** 因缓冲区满而丢弃的消息数 */
    public func droppedCount(): Int64 {
        synchronized(shared.lock) {
            shared.dropped
        }
    }

    /** 本节点让出实例的次数（HandOver：收到更新的最老成员的请求或自己不再是最老成员时停止实例） */
    public func handOverCount(): Int64 {
        synchronized(shared.lock) {
            shared.handOvers
        }
    }

    /**
     * HandOver 健康度（G1-2）：本节点作为最老成员正在等哪些成员确认、等了多久、其中哪些不可达。
     * 默认 KeepMajority 会在稳定窗口后把少数派一侧的不可达成员 down；显式 NoDowning 下不可达的 Up 成员会让
     * HandOver 一直等待，运维据此决定手动 down 或配置 SBR。
     */
    public func handOverHealth(): SingletonHandOverHealth {
        synchronized(shared.lock) {
            SingletonHandOverHealth(shared.handOverWaiting, shared.handOverWaitedMs, shared.handOverSlow,
                shared.handOverPending, shared.handOverUnreachable, shared.handOverSlowWarnings)
        }
    }

    /** 本节点管理器当前是否持有租约（未配置租约时恒为 false） */
    public func isLeaseHeld(): Bool {
        synchronized(shared.lock) {
            shared.leaseHeld
        }
    }

    /** 单例名 */
    public prop name: String {
        get() { singletonName }
    }

    /**
     * 保护本节点实例的租约（未配置时为 None）。实例的持久化写入应经它的 fencing token 校验：
     * `FencedEventStore(inner, fence, lease)` / `FencedDurableStateStore(inner, fence, lease)`（cactor_persistence），
     * 实例工厂里直接用传给 withLease 的同一个对象即可。
     */
    public func lease(): Option<Lease> {
        singletonLease
    }

    /** 本节点当前持有租约时的 fencing token（未配置租约或未持有时为 None） */
    public func fencingToken(): Option<Int64> {
        match (singletonLease) {
            case Some(l) => l.fencingToken()
            case None => None<Int64>
        }
    }

    /** 租约统计：(发起获取次数, 获取失败次数, 持有期间失去次数) */
    public func leaseStats(): (Int64, Int64, Int64) {
        synchronized(shared.lock) {
            (shared.leaseAttempts, shared.leaseFailures, shared.leaseLost)
        }
    }

    /** 停止本节点的管理器（本地实例随之停止） */
    public func stop(): Unit {
        remote.getReceiver().unregisterHandler(singletonEndpoint(singletonName))
        remote.getReceiver().unregisterHandler(singletonControlEndpoint(singletonName))
        system.stop(manager)
    }
}
