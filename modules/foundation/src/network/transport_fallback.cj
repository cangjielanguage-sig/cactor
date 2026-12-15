/*
 * CActor Foundation.Network - 传输回退（W09，计划 §7.1 传输能力矩阵「降级规则」/ §5 三种拓扑）
 *
 * 规则（计划原话）："UDP 不通可切换等价认证的 TCP"；"降级只允许等价或更高认证等级"；
 * "禁止降低原通道授权等级"。
 *
 * 本实现：
 *   - 主链路与回退链路都是真实的传输实例（多路流传输 / TCP / 认证数据报…）；
 *   - 健康检查是**真实的连接探测**（TCP 握手级 connect），不是猜的；
 *   - 连续失败达到阈值才切换；切换前检查回退链路的认证等级不低于主链路，低于则**拒绝降级**并记录原因；
 *   - 主链路恢复后按恢复阈值切回；每一次切换都留下事件记录（谁切到谁、为什么）。
 *
 * 诚实边界：回退是"新连接走另一条链路"，已建立的连接不会被迁移；回退链路不支持时上层按操作 ID 恢复
 * （业务幂等由 W05 的 processed 级收件箱保证）。
 */
package cactor_foundation.network

import std.sync.*
import std.time.*
import std.collection.*

/** 通道健康快照 */
public class TransportHealth {
    /** 通道当前是否可用 */
    public let available: Bool
    /** 不可用或降级的原因（可用时为空串） */
    public let reason: String
    /** 连续失败次数 */
    public let consecutiveFailures: Int64

    public init(available: Bool, reason: String, consecutiveFailures: Int64) {
        this.available = available
        this.reason = reason
        this.consecutiveFailures = consecutiveFailures
    }

    public func toString(): String {
        "TransportHealth(available=${available}, failures=${consecutiveFailures}, reason=${reason})"
    }
}

/** 带健康检查能力的传输：回退路由需要它判断"主链路是不是真的不通了" */
public interface TransportWithHealth <: NetworkTransport {
    /** 本传输自身的健康状态（不产生网络流量） */
    func health(): TransportHealth

    /**
     * 主动探测到 peer 的健康状态（会做一次真实连接尝试）。
     * 失败时累计连续失败次数；成功时清零。
     */
    func probeHealth(peer: NetworkAddress, timeout: Duration): TransportHealth
}

/** 回退策略 */
public struct FallbackPolicy {
    /** 连续失败多少次后切到回退链路 */
    public let failureThreshold: Int64
    /** 主链路连续成功多少次后切回 */
    public let recoveryThreshold: Int64
    /** 两次探测之间的最小间隔（避免每次发送都去探测） */
    public let probeInterval: Duration
    /** 单次探测超时 */
    public let probeTimeout: Duration

    public init(failureThreshold!: Int64 = 3, recoveryThreshold!: Int64 = 2,
        probeInterval!: Duration = Duration.second, probeTimeout!: Duration = Duration.millisecond * 500) {
        if (failureThreshold <= 0 || recoveryThreshold <= 0) {
            throw IllegalArgumentException("回退阈值必须为正数")
        }
        if (probeInterval <= Duration.Zero || probeTimeout <= Duration.Zero) {
            throw IllegalArgumentException("探测间隔与超时必须为正数")
        }
        this.failureThreshold = failureThreshold
        this.recoveryThreshold = recoveryThreshold
        this.probeInterval = probeInterval
        this.probeTimeout = probeTimeout
    }
}

/** 回退事件 */
public class FallbackEvent {
    /** 事件类型：Switched（切换）/ SwitchBack（切回）/ Refused（拒绝降级） */
    public let kind: String
    public let from: ChannelKind
    public let to: ChannelKind
    public let reason: String
    public let at: MonoTime

    public init(kind: String, from: ChannelKind, to: ChannelKind, reason: String, at: MonoTime) {
        this.kind = kind
        this.from = from
        this.to = to
        this.reason = reason
        this.at = at
    }

    public func toString(): String {
        "FallbackEvent(${kind}: ${from} -> ${to}, ${reason})"
    }
}

/**
 * 回退传输：把主链路与回退链路包装成一个传输。
 *
 * 用法：
 * ```
 * let router = FallbackTransport(
 *     primary: streamTransport, primaryKind: ChannelKind.MultiplexedStream, primaryAuth: AuthLevel.MutualTls,
 *     fallback: tcpTransport, fallbackKind: ChannelKind.TcpTls, fallbackAuth: AuthLevel.MutualTls)
 * router.setDataHandler(...)
 * router.start()
 * ```
 */
public class FallbackTransport <: NetworkTransport {
    private let primary: TransportWithHealth
    private let fallback: TransportWithHealth
    private let primaryKind: ChannelKind
    private let fallbackKind: ChannelKind
    private let primaryAuth: AuthLevel
    private let fallbackAuth: AuthLevel
    private let policy: FallbackPolicy
    private let mutex = Mutex()
    private var activeIsFallback: Bool = false
    private var consecutiveFailures: Int64 = 0
    private var consecutiveSuccesses: Int64 = 0
    // 主链路与回退链路各自的探测节流时间：探测一条链路不应影响另一条的节流
    private var lastPrimaryProbe: Option<MonoTime> = None
    private var lastFallbackProbe: Option<MonoTime> = None
    private let events = ArrayList<FallbackEvent>()
    private var dataHandler: Option<(Array<UInt8>) -> Unit> = None
    private var started: Bool = false

    public init(primary: TransportWithHealth, primaryKind: ChannelKind, primaryAuth: AuthLevel,
        fallback: TransportWithHealth, fallbackKind: ChannelKind, fallbackAuth: AuthLevel,
        policy!: FallbackPolicy = FallbackPolicy()) {
        this.primary = primary
        this.fallback = fallback
        this.primaryKind = primaryKind
        this.fallbackKind = fallbackKind
        this.primaryAuth = primaryAuth
        this.fallbackAuth = fallbackAuth
        this.policy = policy
    }

    /** 当前生效的通道 */
    public func currentKind(): ChannelKind {
        synchronized(mutex) {
            if (activeIsFallback) { fallbackKind } else { primaryKind }
        }
    }

    /** 当前生效链路的认证等级 */
    public func currentAuthLevel(): AuthLevel {
        synchronized(mutex) {
            if (activeIsFallback) { fallbackAuth } else { primaryAuth }
        }
    }

    /** 是否已发生回退 */
    public func usedFallback(): Bool {
        synchronized(mutex) { activeIsFallback }
    }

    /** 回退事件（按时间顺序） */
    public func fallbackEvents(): Array<FallbackEvent> {
        synchronized(mutex) { events.toArray() }
    }

    public func setDataHandler(handler: (Array<UInt8>) -> Unit): Unit {
        synchronized(mutex) { dataHandler = Some(handler) }
        primary.setDataHandler(handler)
        fallback.setDataHandler(handler)
    }

    public func setHandshake(handshake: TransportHandshake): Unit {
        primary.setHandshake(handshake)
        fallback.setHandshake(handshake)
    }

    public func setSecurity(security: TransportSecurity): Unit {
        primary.setSecurity(security)
        fallback.setSecurity(security)
    }

    public func setMaxFrameBytes(maxBytes: Int64): Unit {
        primary.setMaxFrameBytes(maxBytes)
        fallback.setMaxFrameBytes(maxBytes)
    }

    public func start(): Unit {
        synchronized(mutex) {
            if (started) { return }
            started = true
        }
        primary.start()
        fallback.start()
    }

    public func stop(): Unit {
        synchronized(mutex) { started = false }
        primary.stop()
        fallback.stop()
    }

    public func getLocalAddress(): NetworkAddress {
        synchronized(mutex) {
            if (activeIsFallback) { fallback.getLocalAddress() } else { primary.getLocalAddress() }
        }
    }

    public func isActive(): Bool {
        synchronized(mutex) {
            if (activeIsFallback) { fallback.isActive() } else { primary.isActive() }
        }
    }

    public func send(address: NetworkAddress, data: Array<UInt8>): Unit {
        let target = pickTarget(address)
        target.send(address, data)
    }

    public func sendPriority(address: NetworkAddress, data: Array<UInt8>): Unit {
        let target = pickTarget(address)
        target.sendPriority(address, data)
    }

    public func resetOutbound(address: NetworkAddress): Unit {
        primary.resetOutbound(address)
        fallback.resetOutbound(address)
    }

    public func closeInboundFrom(peerKey: String): Int64 {
        primary.closeInboundFrom(peerKey) + fallback.closeInboundFrom(peerKey)
    }

    public func securedConnectionCount(): Int64 {
        primary.securedConnectionCount() + fallback.securedConnectionCount()
    }

    public func rejectedConnectionCount(): Int64 {
        primary.rejectedConnectionCount() + fallback.rejectedConnectionCount()
    }

    public func goAwaySentCount(): Int64 {
        primary.goAwaySentCount() + fallback.goAwaySentCount()
    }

    /**
     * 选择本次发送走哪条链路：先按当前生效链路，必要时先做一次健康探测再决定是否切换。
     * 探测有间隔，避免每次发送都去握手。
     */
    private func pickTarget(address: NetworkAddress): TransportWithHealth {
        // 已经处于回退状态：探测主链路是否恢复
        let onFallback = synchronized(mutex) { activeIsFallback }
        if (onFallback) {
            if (shouldProbePrimary()) {
                let health = probe(primary, address, true)
                synchronized(mutex) {
                    if (health.available) {
                        consecutiveSuccesses++
                        consecutiveFailures = 0
                        if (consecutiveSuccesses >= policy.recoveryThreshold) {
                            activeIsFallback = false
                            consecutiveSuccesses = 0
                            addEvent("SwitchBack", fallbackKind, primaryKind, "主链路已恢复")
                        }
                    } else {
                        consecutiveSuccesses = 0
                        consecutiveFailures++
                    }
                }
            }
            let useFallback = synchronized(mutex) { activeIsFallback }
            return if (useFallback) { fallback } else { primary }
        }

        // 主链路：探测失败达到阈值才回退
        if (shouldProbePrimary()) {
            let health = probe(primary, address, true)
            synchronized(mutex) {
                if (health.available) {
                    consecutiveFailures = 0
                    consecutiveSuccesses++
                } else {
                    consecutiveFailures++
                    consecutiveSuccesses = 0
                    if (consecutiveFailures >= policy.failureThreshold) {
                        trySwitch(address)
                    }
                }
            }
        }
        let useFallback = synchronized(mutex) { activeIsFallback }
        if (useFallback) { fallback } else { primary }
    }

    /** 切换到回退链路：先检查认证等级，再看回退链路自身是否健康 */
    private func trySwitch(address: NetworkAddress): Unit {
        if (fallbackAuth.rank() < primaryAuth.rank()) {
            addEvent("Refused", primaryKind, fallbackKind,
                "回退链路认证等级 ${fallbackAuth} 低于主链路 ${primaryAuth}，禁止降级")
            return
        }
        let health = probe(fallback, address, false)
        if (!health.available) {
            addEvent("Refused", primaryKind, fallbackKind, "回退链路也不可用：${health.reason}")
            return
        }
        activeIsFallback = true
        consecutiveFailures = 0
        consecutiveSuccesses = 0
        addEvent("Switched", primaryKind, fallbackKind, "主链路连续失败")
    }

    /** 探测节流：距离上次探测不足间隔就不探测 */
    /** 主链路的探测节流 */
    private func shouldProbePrimary(): Bool {
        synchronized(mutex) {
            match (lastPrimaryProbe) {
                case Some(t) => (MonoTime.now() - t) >= policy.probeInterval
                case None => true
            }
        }
    }

    /** 回退链路的探测节流 */
    private func shouldProbeFallback(): Bool {
        synchronized(mutex) {
            match (lastFallbackProbe) {
                case Some(t) => (MonoTime.now() - t) >= policy.probeInterval
                case None => true
            }
        }
    }

    private func probe(target: TransportWithHealth, address: NetworkAddress, isPrimary: Bool): TransportHealth {
        let health = target.probeHealth(address, policy.probeTimeout)
        synchronized(mutex) {
            if (isPrimary) {
                lastPrimaryProbe = Some(MonoTime.now())
            } else {
                lastFallbackProbe = Some(MonoTime.now())
            }
        }
        health
    }

    private func addEvent(kind: String, from: ChannelKind, to: ChannelKind, reason: String): Unit {
        synchronized(mutex) { events.add(FallbackEvent(kind, from, to, reason, MonoTime.now())) }
    }
}
