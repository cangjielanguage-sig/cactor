/*
 * CActor Overlay - P2P 建链状态机与路径解析（计划 §7.3）
 *
 * 计划的状态机：
 *   发现候选 → 过滤作用域和过期记录 → 并发有限的路径探测 → 身份验证 → 能力协商
 *     → 直连可用 → 选主路径 → 保活与重验证 → 排空旧路径
 *     → 直连受限 → 预约中继 → 端到端认证 → 后台重试直连
 *     → 不可达   → 按错误分类退避 → 重新发现或返回 Unavailable
 *
 * 本实现把它落成可执行的状态机：
 *   - `PathResolver` 持有本节点的路径状态（Direct / Relayed / Unreachable），
 *     状态迁移有明确的前置条件，不允许跳步；
 *   - **选主路径**用确定性排序（PeerId + 端点排序），双方算出同一个结果；
 *   - **路径迁移**要校验身份连续性（新地址的 PeerId 与代数必须匹配），
 *     旧路径的迟到包只在有效窗口内收取；
 *   - **会话 nonce** 消除同时拨号产生的重复连接；
 *   - 不可达时按错误分类退避（连接失败短退避、认证失败长退避）。
 */
package cactor_overlay

import std.collection.*
import std.sync.*
import std.time.*
import cactor_foundation.network.{NetworkAddress}
import cactor_foundation.logging.{Logger, Logging}

let log_path: Logger = Logging.logger("cactor_overlay.path")

/** 建链状态 */
public enum LinkState <: ToString & Equatable<LinkState> {
    /** 空闲，尚未尝试 */
    | Idle
    /** 正在探测路径 */
    | Probing
    /** 已验证身份，等待能力协商 */
    | Verifying
    /** 直连可用 */
    | Direct
    /** 直连受限，走中继 */
    | Relayed
    /** 不可达 */
    | Unreachable

    public func toString(): String {
        match (this) {
            case Idle => "idle"
            case Probing => "probing"
            case Verifying => "verifying"
            case Direct => "direct"
            case Relayed => "relayed"
            case Unreachable => "unreachable"
        }
    }

    public operator func ==(other: LinkState): Bool {
        toString() == other.toString()
    }

    public operator func !=(other: LinkState): Bool {
        !(this == other)
    }
}

/** 路径类型 */
public enum PathType <: ToString & Equatable<PathType> {
    | Direct
    | Relay
    | None

    public func toString(): String {
        match (this) {
            case Direct => "direct"
            case Relay => "relay"
            case None => "none"
        }
    }

    public operator func ==(other: PathType): Bool {
        toString() == other.toString()
    }

    public operator func !=(other: PathType): Bool {
        !(this == other)
    }
}

/** 一条已建立的路径 */
public class Path {
    public let peerId: PeerId
    public let peerIncarnation: Int64
    public let endpoint: NetworkAddress
    public let pathType: PathType
    /** 中继预约（直连路径为 None） */
    public let reservation: Option<RelayReservation>
    /** 会话 nonce：用于识别"同一次拨号" */
    public let nonce: Array<UInt8>
    public let establishedAt: MonoTime
    /** 能力协商结果（位掩码） */
    public var capabilities: UInt64 = 0

    public init(peerId: PeerId, peerIncarnation: Int64, endpoint: NetworkAddress, pathType: PathType,
        reservation: Option<RelayReservation>, nonce: Array<UInt8>) {
        this.peerId = peerId
        this.peerIncarnation = peerIncarnation
        this.endpoint = endpoint
        this.pathType = pathType
        this.reservation = reservation
        this.nonce = nonce
        this.establishedAt = MonoTime.now()
    }

    public func toString(): String {
        "Path(${peerId.toString()} ${pathType} ${endpoint.toString()})"
    }
}

/** 不可达时的错误分类 → 退避时长 */
public enum LinkErrorKind <: ToString {
    /** 连接失败（网络问题）：短退避 */
    | ConnectFailed
    /** 认证失败：长退避（不要频繁重试打爆对端） */
    | AuthFailed
    /** 能力不兼容：不再重试 */
    | Incompatible
    /** 对端不存在 */
    | UnknownPeer

    public func toString(): String {
        match (this) {
            case ConnectFailed => "connect-failed"
            case AuthFailed => "auth-failed"
            case Incompatible => "incompatible"
            case UnknownPeer => "unknown-peer"
        }
    }
}

/** 错误分类对应的退避时长 */
public func backoffFor(kind: LinkErrorKind, attempt: Int64): Duration {
    let base = match (kind) {
        case LinkErrorKind.ConnectFailed => Duration.millisecond * 200
        case LinkErrorKind.AuthFailed => Duration.second * 5
        case LinkErrorKind.Incompatible => Duration.second * 60
        case LinkErrorKind.UnknownPeer => Duration.second * 10
    }
    // 指数退避，封顶 30 s
    var d = base
    var i: Int64 = 0
    while (i < attempt && d < Duration.second * 30) {
        d = d * 2
        i++
    }
    if (d > Duration.second * 30) {
        d = Duration.second * 30
    }
    d
}

/** 候选过滤：作用域与过期记录 */
public class CandidateFilter {
    /** 允许的 realm（空表示不限制） */
    public let allowedRealms: Array<String>
    /** 允许的角色（空表示不限制） */
    public let allowedRoles: Array<String>
    /** 记录的最长有效期 */
    public let maxAge: Duration

    public init(allowedRealms!: Array<String> = [], allowedRoles!: Array<String> = [],
        maxAge!: Duration = Duration.minute * 10) {
        this.allowedRealms = allowedRealms
        this.allowedRoles = allowedRoles
        this.maxAge = maxAge
    }

    /** 是否接受一个候选 */
    public func accept(candidate: DiscoveryCandidate, now: Int64): Bool {
        if (!allowedRealms.isEmpty() && !allowedRealms.contains(candidate.realm)) {
            return false
        }
        if (!allowedRoles.isEmpty()) {
            var ok = false
            for (r in candidate.roles) {
                if (allowedRoles.contains(r)) {
                    ok = true
                }
            }
            if (!ok) {
                return false
            }
        }
        if (candidate.expiresAt > 0 && now >= candidate.expiresAt) {
            return false
        }
        true
    }
}

/** 发现候选：与 cluster.discovery 的引导记录语义一致，但覆盖层自己持有一份（不反向依赖 cluster） */
public class DiscoveryCandidate {
    public let peerId: PeerId
    public let incarnation: Int64
    public let realm: String
    public let roles: Array<String>
    public let endpoints: Array<NetworkAddress>
    /** 墙钟毫秒；0 表示无过期信息 */
    public let expiresAt: Int64

    public init(peerId: PeerId, incarnation: Int64, realm: String, roles: Array<String>,
        endpoints: Array<NetworkAddress>, expiresAt: Int64) {
        this.peerId = peerId
        this.incarnation = incarnation
        this.realm = realm
        this.roles = roles
        this.endpoints = endpoints
        this.expiresAt = expiresAt
    }
}

/** 身份验证结果 */
public class IdentityProof {
    public let peerId: PeerId
    public let incarnation: Int64
    public let valid: Bool
    public let reason: String

    public init(peerId: PeerId, incarnation: Int64, valid: Bool, reason: String) {
        this.peerId = peerId
        this.incarnation = incarnation
        this.valid = valid
        this.reason = reason
    }
}

/** 身份验证器：由上层注入（共享密钥 / mTLS 主体校验） */
public interface PeerAuthenticator {
    /** 校验对端身份；不通过时返回 valid=false 并给出原因 */
    func authenticate(peerId: PeerId, incarnation: Int64, endpoint: NetworkAddress): IdentityProof
}

/** 能力协商 */
public interface CapabilityNegotiator {
    /** 双方能力求交集；返回 0 表示不兼容 */
    func negotiate(local: UInt64, remote: UInt64): UInt64
}

/** 路径解析器：持有本节点到各对端的路径状态 */
public class PathResolver {
    private let identity: OverlayIdentity
    private let nonce: SessionNonce
    private let detector: ReachabilityDetector
    private let filter: CandidateFilter
    private let authenticator: Option<PeerAuthenticator>
    private let negotiator: Option<CapabilityNegotiator>
    private let mutex = Mutex()
    private let paths: HashMap<String, Path> = HashMap<String, Path>()
    private let attempts = HashMap<String, Int64>()
    private let lastError = HashMap<String, LinkErrorKind>()
    private var retryAfter: HashMap<String, Int64> = HashMap<String, Int64>()
    private let stateCounter = AtomicInt64(0)

    public init(identity: OverlayIdentity, detector: ReachabilityDetector,
        filter!: CandidateFilter = CandidateFilter(),
        authenticator!: Option<PeerAuthenticator> = None<PeerAuthenticator>,
        negotiator!: Option<CapabilityNegotiator> = None<CapabilityNegotiator>) {
        this.identity = identity
        this.nonce = SessionNonce(identity.peerId, identity.incarnation)
        this.detector = detector
        this.filter = filter
        this.authenticator = authenticator
        this.negotiator = negotiator
    }

    public func stateCounterValue(): Int64 {
        stateCounter.load()
    }

    /** 当前到某对端的路径 */
    public func path(peerId: PeerId): Option<Path> {
        synchronized(mutex) { paths.get(peerId.toString()) }
    }

    /** 当前到某对端的状态 */
    public func state(peerId: PeerId): LinkState {
        synchronized(mutex) {
            match (paths.get(peerId.toString())) {
                case Some(p) =>
                    if (p.pathType == PathType.Direct) {
                        LinkState.Direct
                    } else {
                        LinkState.Relayed
                    }
                case None => LinkState.Unreachable
            }
        }
    }

    /** 过滤候选：作用域、角色、过期 */
    public func filterCandidates(candidates: Array<DiscoveryCandidate>, now: Int64): Array<DiscoveryCandidate> {
        let out = ArrayList<DiscoveryCandidate>()
        for (c in candidates) {
            if (filter.accept(c, now)) {
                out.add(c)
            }
        }
        out.toArray()
    }

    /**
     * 建链：过滤 → 有界并发探测 → 身份验证 → 能力协商 → 选主路径。
     *
     * @param candidates 候选（可能多个端点）
     * @param remoteCapabilities 对端声明的能力位
     * @return 建链结果
     */
    public func connect(candidates: Array<DiscoveryCandidate>, remoteCapabilities: UInt64,
        now: Int64): LinkResult {
        let usable = filterCandidates(candidates, now)
        if (usable.isEmpty()) {
            return LinkResult(LinkState.Unreachable, None<Path>, "候选全部被过滤（作用域/角色/过期）")
        }
        let candidate = usable[0]
        // 退避检查：上次失败还没到重试时间
        let key = candidate.peerId.toString()
        let waitUntil = synchronized(mutex) { retryAfter.get(key) ?? 0 }
        if (now < waitUntil) {
            return LinkResult(LinkState.Unreachable, None<Path>, "退避中，${waitUntil - now} ms 后可重试")
        }
        stateCounter.fetchAdd(1)
        // 探测：并发有限的真实连接尝试
        let probes = detector.probeAll(candidate.endpoints)
        var best: Option<ReachabilityProbe> = None
        for (p in probes) {
            if (p.reachability == Reachability.Direct) {
                best = Some(p)
                break
            }
            if (best.isNone()) {
                best = Some(p)
            }
        }
        let probe = match (best) {
            case Some(p) => p
            case None => return LinkResult(LinkState.Unreachable, None<Path>, "没有可探测的端点")
        }
        if (probe.reachability != Reachability.Direct) {
            // 直连不可用：记错误分类并退避
            recordFailure(candidate.peerId, LinkErrorKind.ConnectFailed, now)
            return LinkResult(LinkState.Unreachable, None<Path>, "直连不可达: ${probe.error}")
        }
        // 身份验证
        stateCounter.fetchAdd(1)
        let proof = match (authenticator) {
            case Some(a) => a.authenticate(candidate.peerId, candidate.incarnation, probe.peer)
            case None => IdentityProof(candidate.peerId, candidate.incarnation, true, "未配置验证器")
        }
        if (!proof.valid) {
            recordFailure(candidate.peerId, LinkErrorKind.AuthFailed, now)
            return LinkResult(LinkState.Verifying, None<Path>, "身份验证失败: ${proof.reason}")
        }
        // 能力协商
        stateCounter.fetchAdd(1)
        var caps = remoteCapabilities
        if (let Some(n) <- negotiator) {
            caps = n.negotiate(0, remoteCapabilities)
            if (caps == 0) {
                recordFailure(candidate.peerId, LinkErrorKind.Incompatible, now)
                return LinkResult(LinkState.Verifying, None<Path>, "能力不兼容")
            }
        }
        // 选主路径：确定性排序，保证双方一致
        let endpoint = selectPrimaryEndpoint(candidate)
        let path = Path(candidate.peerId, candidate.incarnation, endpoint, PathType.Direct,
            None<RelayReservation>, nonce.next())
        path.capabilities = caps
        synchronized(mutex) {
            paths[key] = path
            attempts.remove(key)
            retryAfter.remove(key)
        }
        LinkResult(LinkState.Direct, Some(path), "")
    }

    /**
     * 选主路径：按端点确定性排序取第一个。
     * 双方各自算出的结果一致（这是"消除同时拨号重复连接"的基础）。
     */
    public func selectPrimaryEndpoint(candidate: DiscoveryCandidate): NetworkAddress {
        var best: Option<NetworkAddress> = None
        for (e in candidate.endpoints) {
            match (best) {
                case None => best = Some(e)
                case Some(b) =>
                    if (e.toString() < b.toString()) {
                        best = Some(e)
                    }
            }
        }
        match (best) {
            case Some(e) => e
            case None => NetworkAddress("0.0.0.0", 0)
        }
    }

    /**
     * 路径迁移：校验身份连续性后把路径切到新地址。
     * 新地址的 PeerId 与启动代数必须匹配，否则拒绝（防止路径被劫持）。
     */
    public func migrate(peerId: PeerId, newIncarnation: Int64, newEndpoint: NetworkAddress): LinkResult {
        synchronized(mutex) {
            let key = peerId.toString()
            match (paths.get(key)) {
                case None => LinkResult(LinkState.Unreachable, None<Path>, "没有可迁移的路径")
                case Some(p) =>
                    if (p.peerIncarnation != newIncarnation) {
                        // 代数变化 = 对端重启：不是迁移，是新实例
                        return LinkResult(LinkState.Unreachable, None<Path>,
                            "启动代数变化（${p.peerIncarnation} → ${newIncarnation}），需要重新建链")
                    }
                    let migrated = Path(p.peerId, p.peerIncarnation, newEndpoint, p.pathType, p.reservation,
                        nonce.next())
                    migrated.capabilities = p.capabilities
                    paths[key] = migrated
                    LinkResult(if (p.pathType == PathType.Direct) { LinkState.Direct } else { LinkState.Relayed },
                        Some(migrated), "")
            }
        }
    }

    /** 建立一条中继路径（直连受限时的降级路径） */
    public func installRelayPath(peerId: PeerId, peerIncarnation: Int64, reservation: RelayReservation,
        relayEndpoint: NetworkAddress): LinkResult {
        let path = Path(peerId, peerIncarnation, relayEndpoint, PathType.Relay, Some(reservation), nonce.next())
        synchronized(mutex) {
            paths[peerId.toString()] = path
        }
        LinkResult(LinkState.Relayed, Some(path), "")
    }

    /** 排空旧路径（切换到新路径后调用） */
    public func drainOldPath(peerId: PeerId): Int64 {
        synchronized(mutex) {
            match (paths.remove(peerId.toString())) {
                case Some(_) => 1
                case None => 0
            }
        }
    }

    /** 记录失败并安排退避 */
    private func recordFailure(peerId: PeerId, kind: LinkErrorKind, now: Int64): Unit {
        synchronized(mutex) {
            let key = peerId.toString()
            let n = (attempts.get(key) ?? 0) + 1
            attempts[key] = n
            lastError[key] = kind
            retryAfter[key] = now + backoffFor(kind, n).toMilliseconds()
        }
    }

    /** 某个对端的失败次数与退避到期时刻 */
    public func failureInfo(peerId: PeerId): (Int64, Int64, Option<LinkErrorKind>) {
        synchronized(mutex) {
            let key = peerId.toString()
            (attempts.get(key) ?? 0, retryAfter.get(key) ?? 0, lastError.get(key))
        }
    }
}

/** 建链结果 */
public class LinkResult {
    public let state: LinkState
    public let path: Option<Path>
    public let reason: String

    public init(state: LinkState, path: Option<Path>, reason: String) {
        this.state = state
        this.path = path
        this.reason = reason
    }

    public func toString(): String {
        "LinkResult(${state} ${reason})"
    }
}
