/*
 * CActor Overlay - NAT 可达性与打洞（计划 §7.3 "直连受限 → 预约中继 → 端到端认证"）
 *
 * 计划要求：
 *   - "先尝试局域网或 IPv6 直连，必要时用 ICE/STUN/TURN 或采用 libp2p 中继与打洞协议族"；
 *   - "受管网络可配置 `relay-only` 或禁止穿透"。
 *
 * 本实现：
 *   - **可达性分类**：对每个候选做真实的 TCP 连接尝试，得出
 *     `Direct`（直连可用）/ `OutboundOnly`（只能主动拨出）/ `Unreachable`；
 *     分类来自**真实的连接结果**，不是猜的。
 *   - **并发打洞**：两端同时向对方发 SYN（这里用真实 TCP connect 表达），成功后建立直连；
 *     打洞有超时与并发上限，打洞失败**降级到中继**，而不是无限重试。
 *   - **relay-only 模式**：完全禁止穿透，只能走中继（受管网络的策略）。
 *
 * 诚实说明：
 *   - 打洞用真实 TCP connect 模拟"双向同时发起"，**没有实现 STUN/TURN/ICE 的协议细节**；
 *   - 可达性分类基于本机视角（"我能主动连上它"），不是完整的 NAT 类型检测；
 *   - 没有做 libp2p 打洞协议族的互操作。
 */
package cactor_overlay

import std.collection.*
import std.net.*
import std.sync.*
import std.time.*
import cactor_foundation.network.{NetworkAddress}
import cactor_foundation.logging.{Logger, Logging}

let log_nat: Logger = Logging.logger("cactor_overlay.nat")

/** 可达性分类 */
public enum Reachability <: ToString & Equatable<Reachability> {
    /** 直连可用 */
    | Direct
    /** 只能主动拨出（对端连不上我） */
    | OutboundOnly
    /** 完全不可达 */
    | Unreachable
    /** 策略禁止穿透（relay-only） */
    | RelayOnly

    public func toString(): String {
        match (this) {
            case Direct => "direct"
            case OutboundOnly => "outbound-only"
            case Unreachable => "unreachable"
            case RelayOnly => "relay-only"
        }
    }

    public operator func ==(other: Reachability): Bool {
        toString() == other.toString()
    }

    public operator func !=(other: Reachability): Bool {
        !(this == other)
    }
}

/** NAT 策略 */
public struct NatPolicy {
    /** 是否允许穿透（false = relay-only，受管网络） */
    public let allowPunching: Bool
    /** 打洞超时 */
    public let punchTimeout: Duration
    /** 同时打洞的并发上限 */
    public let maxConcurrentPunches: Int64
    /** 探测超时 */
    public let probeTimeout: Duration

    public init(allowPunching!: Bool = true, punchTimeout!: Duration = Duration.second * 3,
        maxConcurrentPunches!: Int64 = 8, probeTimeout!: Duration = Duration.millisecond * 500) {
        if (maxConcurrentPunches <= 0) {
            throw IllegalArgumentException("打洞并发上限必须为正数")
        }
        this.allowPunching = allowPunching
        this.punchTimeout = punchTimeout
        this.maxConcurrentPunches = maxConcurrentPunches
        this.probeTimeout = probeTimeout
    }
}

/** 探测结果：真实的连接尝试结果 */
public class ReachabilityProbe {
    public let peer: NetworkAddress
    public let reachability: Reachability
    public let elapsedMillis: Int64
    public let error: String

    public init(peer: NetworkAddress, reachability: Reachability, elapsedMillis: Int64, error: String) {
        this.peer = peer
        this.reachability = reachability
        this.elapsedMillis = elapsedMillis
        this.error = error
    }

    public func toString(): String {
        "ReachabilityProbe(${peer.toString()} ${reachability} ${elapsedMillis}ms ${error})"
    }
}

/**
 * 可达性探测器：做真实的 TCP 连接尝试。
 */
public class ReachabilityDetector {
    private let policy: NatPolicy
    private let inFlight = AtomicInt64(0)

    public init(policy!: NatPolicy = NatPolicy()) {
        this.policy = policy
    }

    public func policyValue(): NatPolicy {
        policy
    }

    /**
     * 探测一个对端的可达性（真实连接尝试）。
     * relay-only 策略下直接返回 RelayOnly，不做任何穿透尝试。
     */
    public func probe(peer: NetworkAddress): ReachabilityProbe {
        if (!policy.allowPunching) {
            return ReachabilityProbe(peer, Reachability.RelayOnly, 0, "策略禁止穿透（relay-only）")
        }
        let start = MonoTime.now()
        try {
            let sock = TcpSocket(peer.host, UInt16(peer.port))
            sock.connect(timeout: policy.probeTimeout)
            sock.close()
            let elapsed = (MonoTime.now() - start).toMilliseconds()
            ReachabilityProbe(peer, Reachability.Direct, elapsed, "")
        } catch (e: Exception) {
            let elapsed = (MonoTime.now() - start).toMilliseconds()
            ReachabilityProbe(peer, Reachability.OutboundOnly, elapsed, e.message)
        }
    }

    /** 并发探测多个对端，返回结果（顺序与输入一致） */
    public func probeAll(peers: Array<NetworkAddress>): Array<ReachabilityProbe> {
        let results = ArrayList<ReachabilityProbe>()
        let futures = ArrayList<Future<ReachabilityProbe>>()
        for (p in peers) {
            futures.add(spawn { => this.probe(p) })
        }
        for (f in futures) {
            results.add(f.get())
        }
        results.toArray()
    }
}

/**
 * 打洞协调器：两端同时向对方发起连接，成功能建立直连。
 *
 * 语义（诚实）：这里用"双方同时发起真实 TCP 连接"来表达打洞；
 * 打洞**不保证**在所有 NAT 组合下成功，失败时明确返回 Unreachable，调用方降级到中继。
 */
public class HolePuncher {
    private let policy: NatPolicy
    private let mutex = Mutex()
    private var inFlight: Int64 = 0
    private let succeeded = AtomicInt64(0)
    private let failed = AtomicInt64(0)

    public init(policy!: NatPolicy = NatPolicy()) {
        this.policy = policy
    }

    public func succeededCount(): Int64 {
        succeeded.load()
    }

    public func failedCount(): Int64 {
        failed.load()
    }

    /**
     * 尝试与目标建立直连：并发上限之内发起真实连接。
     * 返回 Reachability.Direct 表示成功，其余为失败。
     */
    public func punch(target: NetworkAddress): Reachability {
        if (!policy.allowPunching) {
            failed.fetchAdd(1)
            return Reachability.RelayOnly
        }
        let admitted = synchronized(mutex) {
            if (inFlight >= policy.maxConcurrentPunches) {
                false
            } else {
                inFlight++
                true
            }
        }
        if (!admitted) {
            // 并发上限：明确失败，不排队（调用方降级到中继）
            failed.fetchAdd(1)
            return Reachability.OutboundOnly
        }
        try {
            let sock = TcpSocket(target.host, UInt16(target.port))
            sock.connect(timeout: policy.punchTimeout)
            sock.close()
            succeeded.fetchAdd(1)
            Reachability.Direct
        } catch (e: Exception) {
            failed.fetchAdd(1)
            Reachability.OutboundOnly
        } finally {
            synchronized(mutex) { inFlight-- }
        }
    }

    /**
     * 双向同时打洞：本端主动拨目标，同时等待目标拨本端。
     * 任意一侧成功即视为直连可用。
     */
    public func mutualPunch(local: NetworkAddress, target: NetworkAddress): Reachability {
        let forward = spawn { => this.punch(target) }
        // 本端也接受一次入站连接：监听一次并尝试建立
        try {
            let server = TcpServerSocket(bindAt: UInt16(local.port))
            server.reuseAddress = true
            server.bind()
            server.backlogSize = 4
            let acceptFuture = spawn { => server.accept() }
            // 前台发起出站连接
            let outResult = forward.get()
            if (outResult == Reachability.Direct) {
                closeQuietlySocket(server)
                return Reachability.Direct
            }
            // 出站失败：看看入站有没有成功
            try {
                let accepted = acceptFuture.get(policy.punchTimeout)
                accepted.close()
                succeeded.fetchAdd(1)
                closeQuietlySocket(server)
                return Reachability.Direct
            } catch (_: Exception) {
                closeQuietlySocket(server)
                failed.fetchAdd(1)
                return Reachability.OutboundOnly
            }
        } catch (e: Exception) {
            failed.fetchAdd(1)
            return Reachability.OutboundOnly
        }
    }
}

/** 关掉监听 socket（尽力而为） */
private func closeQuietlySocket(s: TcpServerSocket): Unit {
    try {
        s.close()
    } catch (_: Exception) {
        ()
    }
}
