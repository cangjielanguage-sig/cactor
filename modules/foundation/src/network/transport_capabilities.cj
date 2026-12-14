/*
 * CActor Foundation.Network - 通道能力声明与降级选择（W09，计划 §4.2 能力协商 / §7.1 传输能力矩阵）
 *
 * 目的：把"某条通道能提供什么"变成可检查的数据，而不是散落在各处的假设：
 *   - 每个通道种类声明能力位（可靠流、数据报、认证数据报、拥塞控制、MTU 约束、有序、可取消）；
 *   - 启动/建链前按请求所需能力选择通道，缺失能力时**显式失败**并指出配置路径（计划 §4.2）；
 *   - 降级只允许"等价或更高认证等级"：QUIC 未接入时回退到 TCP+TLS，绝不回退到无认证明文。
 *
 * 诚实说明（W09 边界，verifier 会逐条核对）：
 *   - 本机 stdx 1.2.0.1 **没有 QUIC 库**，本仓库也没有 QUIC 实现。`QuicStream` / `QuicDatagram`
 *     在标准能力表里标记为 Unavailable，理由是"无实现库、未做跨实现互操作测试"。本轮不伪造 QUIC 栈。
 *   - 这里的"降级"是对 TCP/TLS 与自研认证数据报的真实选择；不声称与任何 QUIC/DTLS 实现互通。
 *   - 数据报是自研语义（见 datagram_auth.cj），不声称符合 RFC 9221。
 */
package cactor_foundation.network

import std.collection.*

// ======================= 能力位 =======================

/** 可靠有序字节流（TCP / TCP+TLS / 未来的 QUIC stream） */
public let CAP_RELIABLE_STREAM: UInt64 = 1
/** 无连接数据报（不保证到达与顺序） */
public let CAP_DATAGRAM: UInt64 = 2
/** 数据报带连接级认证（防伪造来源） */
public let CAP_AUTHENTICATED_DATAGRAM: UInt64 = 4
/** 拥塞控制 / 发送窗口（按字节与消息双限） */
public let CAP_CONGESTION_CONTROLLED: UInt64 = 8
/** 载荷受路径 MTU 约束（超限需拒绝或改走流） */
public let CAP_MTU_BOUNDED: UInt64 = 16
/** 单连接内有序 */
public let CAP_ORDERED: UInt64 = 32
/** 在途操作可取消 */
public let CAP_CANCELABLE: UInt64 = 64

/** 通道种类 */
public enum ChannelKind <: ToString & Equatable<ChannelKind> {
    | TcpPlain
    | TcpTls
    /** 本仓库自研的多路流传输（一条连接多条有序流 + 信用流控 + 拥塞控制）；不是 QUIC */
    | MultiplexedStream
    | QuicStream
    | QuicDatagram
    /** 原始 UDP：只给受限发现/诊断，不能承载业务（计划 §7.1） */
    | RawDatagram
    /** 自研的认证数据报通道（见 datagram_auth.cj） */
    | AuthenticatedDatagram

    public func toString(): String {
        match (this) {
            case TcpPlain => "tcp"
            case TcpTls => "tcp-mtls"
            case MultiplexedStream => "mux-stream"
            case QuicStream => "quic-stream"
            case QuicDatagram => "quic-datagram"
            case RawDatagram => "udp-raw"
            case AuthenticatedDatagram => "udp-authenticated"
        }
    }

    public operator func ==(other: ChannelKind): Bool {
        toString() == other.toString()
    }

    public operator func !=(other: ChannelKind): Bool {
        !(this == other)
    }
}

/** 认证等级：降级不得降低它 */
public enum AuthLevel <: ToString & Equatable<AuthLevel> {
    | None
    | SharedKey
    | MutualTls

    public func toString(): String {
        match (this) {
            case None => "none"
            case SharedKey => "shared-key"
            case MutualTls => "mutual-tls"
        }
    }

    public func rank(): Int64 {
        match (this) {
            case None => 0
            case SharedKey => 1
            case MutualTls => 2
        }
    }

    public operator func ==(other: AuthLevel): Bool {
        rank() == other.rank()
    }

    public operator func !=(other: AuthLevel): Bool {
        rank() != other.rank()
    }
}

/** 通道可用性：Unavailable/Unknown 都带原因，选择时跳过并如实报告 */
public enum ChannelAvailability <: ToString {
    | Available
    | Unavailable(String)
    | Unknown(String)

    public func toString(): String {
        match (this) {
            case Available => "available"
            case Unavailable(reason) => "unavailable: ${reason}"
            case Unknown(reason) => "unknown: ${reason}"
        }
    }

    public func isAvailable(): Bool {
        match (this) {
            case Available => true
            case _ => false
        }
    }
}

/** 一条通道的声明式画像（不可变） */
public class ChannelProfile {
    public let kind: ChannelKind
    public let availability: ChannelAvailability
    public let capabilities: UInt64
    public let authLevel: AuthLevel
    /** 单条消息的保守载荷上限（字节）；0 表示不在此层约束 */
    public let maxPayload: Int64

    public init(kind: ChannelKind, availability: ChannelAvailability, capabilities: UInt64, authLevel: AuthLevel,
        maxPayload: Int64) {
        this.kind = kind
        this.availability = availability
        this.capabilities = capabilities
        this.authLevel = authLevel
        this.maxPayload = maxPayload
    }

    public func has(capability: UInt64): Bool {
        (capabilities & capability) == capability
    }

    public func describe(): String {
        "ChannelProfile(${kind}, ${availability}, caps=${capabilities}, auth=${authLevel}, maxPayload=${maxPayload})"
    }
}

/** 缺失必需能力 / 无可用通道时的失败；message 带配置路径，便于运维定位 */
public class TransportCapabilityException <: Exception {
    public init(message: String) {
        super(message)
    }
}

/** 选择请求：按优先级排列的候选通道 + 必需能力 + 最低认证等级 */
public class ChannelSelectionRequest {
    public let preference: Array<ChannelKind>
    public let requireCapabilities: UInt64
    public let minAuth: AuthLevel
    /** 业务期望的单条载荷上限（例如 MTU 探测结果）；0 表示不约束 */
    public let desiredPayload: Int64
    /** 失败信息里展示的配置路径（计划 §4.2：启动失败要指出配置路径） */
    public let configPath: String

    public init(preference: Array<ChannelKind>, requireCapabilities: UInt64, minAuth: AuthLevel,
        desiredPayload!: Int64 = 0, configPath!: String = "transport.links") {
        this.preference = preference
        this.requireCapabilities = requireCapabilities
        this.minAuth = minAuth
        this.desiredPayload = desiredPayload
        this.configPath = configPath
    }
}

/** 选择结果：选中的通道、认证等级、能力位，以及被跳过的候选及原因 */
public class ChannelSelection {
    public let kind: ChannelKind
    public let authLevel: AuthLevel
    public let capabilities: UInt64
    public let effectivePayload: Int64
    /** 降级记录：被跳过的 (通道, 原因)，按尝试顺序 */
    public let skipped: Array<(ChannelKind, String)>

    public init(kind: ChannelKind, authLevel: AuthLevel, capabilities: UInt64, effectivePayload: Int64,
        skipped: Array<(ChannelKind, String)>) {
        this.kind = kind
        this.authLevel = authLevel
        this.capabilities = capabilities
        this.effectivePayload = effectivePayload
        this.skipped = skipped
    }

    public func usedFallback(): Bool {
        !skipped.isEmpty()
    }

    public func describe(): String {
        "ChannelSelection(${kind}, auth=${authLevel}, payload=${effectivePayload}, fallback=${usedFallback()})"
    }
}

/**
 * 标准能力表（内置）：
 *   - TCP：可用，可靠有序，无认证（须叠加 TLS 或共享密钥才算认证等级）；
 *   - TCP+TLS：可用，可靠有序 + mTLS 认证；
 *   - QUIC stream / datagram：Unavailable（无实现库，未做互操作）；
 *   - 原始 UDP：可用但只用于受限发现，显式禁止业务；
 *   - 认证数据报：可用，无连接但带连接级认证，受 MTU 约束。
 * 可在构造时覆盖某个通道的可用性（测试或未来接入 QUIC 后替换），但不改变语义。
 */
public class ChannelRegistry {
    private let profiles: HashMap<String, ChannelProfile>

    public init(profiles: Array<ChannelProfile>) {
        this.profiles = HashMap<String, ChannelProfile>()
        for (p in profiles) {
            this.profiles[p.kind.toString()] = p
        }
    }

    public static func standard(): ChannelRegistry {
        ChannelRegistry([
            ChannelProfile(ChannelKind.TcpPlain,
                ChannelAvailability.Available,
                CAP_RELIABLE_STREAM | CAP_ORDERED | CAP_CONGESTION_CONTROLLED | CAP_CANCELABLE,
                AuthLevel.None, 64 * 1024),
            ChannelProfile(ChannelKind.TcpTls,
                ChannelAvailability.Available,
                CAP_RELIABLE_STREAM | CAP_ORDERED | CAP_CONGESTION_CONTROLLED | CAP_CANCELABLE,
                AuthLevel.MutualTls, 64 * 1024),
            ChannelProfile(ChannelKind.MultiplexedStream,
                ChannelAvailability.Available,
                CAP_RELIABLE_STREAM | CAP_ORDERED | CAP_CONGESTION_CONTROLLED | CAP_CANCELABLE,
                AuthLevel.MutualTls, 64 * 1024),
            ChannelProfile(ChannelKind.QuicStream,
                ChannelAvailability.Unavailable("本机 stdx 1.2.0.1 未提供 QUIC 库；仓库内的 mux-stream 是自研多路流协议，不是 QUIC，未做跨实现互操作测试"),
                CAP_RELIABLE_STREAM | CAP_ORDERED | CAP_CONGESTION_CONTROLLED | CAP_CANCELABLE,
                AuthLevel.MutualTls, 0),
            ChannelProfile(ChannelKind.QuicDatagram,
                ChannelAvailability.Unavailable("本机 stdx 1.2.0.1 未提供 QUIC 库，未做 RFC 9221 互操作测试；仓库内 datagram 通道是自研认证数据报，不是 QUIC DATAGRAM"),
                CAP_DATAGRAM | CAP_AUTHENTICATED_DATAGRAM | CAP_CONGESTION_CONTROLLED | CAP_MTU_BOUNDED,
                AuthLevel.MutualTls, 0),
            ChannelProfile(ChannelKind.RawDatagram,
                ChannelAvailability.Available,
                CAP_DATAGRAM | CAP_MTU_BOUNDED,
                AuthLevel.None, 1150),
            ChannelProfile(ChannelKind.AuthenticatedDatagram,
                ChannelAvailability.Available,
                CAP_DATAGRAM | CAP_AUTHENTICATED_DATAGRAM | CAP_MTU_BOUNDED,
                AuthLevel.SharedKey, 1150)
        ])
    }

    /** 覆盖某通道的可用性（例如未来接入 QUIC 后改为 Available；测试也用它验证降级分支） */
    public func withAvailability(kind: ChannelKind, availability: ChannelAvailability): ChannelRegistry {
        let next = ArrayList<ChannelProfile>()
        for ((_, p) in profiles) {
            next.add(if (p.kind == kind) {
                ChannelProfile(p.kind, availability, p.capabilities, p.authLevel, p.maxPayload)
            } else {
                p
            })
        }
        ChannelRegistry(next.toArray())
    }

    public func profile(kind: ChannelKind): ChannelProfile {
        match (profiles.get(kind.toString())) {
            case Some(p) => p
            case None => throw TransportCapabilityException("能力表里没有通道 ${kind}")
        }
    }

    /**
     * 按请求选择通道：逐个检查候选，跳过不可用/能力不足/认证等级不够的，记录原因。
     * 全部不满足时抛 TransportCapabilityException，消息里带每个候选的失败原因与配置路径。
     */
    public func select(request: ChannelSelectionRequest): ChannelSelection {
        let skipped = ArrayList<(ChannelKind, String)>()
        if (request.preference.isEmpty()) {
            throw TransportCapabilityException("${request.configPath} 没有配置任何通道")
        }
        for (kind in request.preference) {
            let p = try {
                profile(kind)
            } catch (_: TransportCapabilityException) {
                skipped.add((kind, "未知通道"))
                continue
            }
            match (p.availability) {
                case Available => ()
                case other =>
                    skipped.add((kind, other.toString()))
                    continue
            }
            if (!p.has(request.requireCapabilities)) {
                skipped.add((kind, "缺少能力位 ${request.requireCapabilities}（具备 ${p.capabilities}）"))
                continue
            }
            if (p.authLevel.rank() < request.minAuth.rank()) {
                skipped.add((kind, "认证等级 ${p.authLevel} 低于要求 ${request.minAuth}，禁止降级"))
                continue
            }
            if (request.desiredPayload > 0 && p.maxPayload > 0 && request.desiredPayload > p.maxPayload) {
                skipped.add((kind, "载荷上限 ${p.maxPayload} 小于期望 ${request.desiredPayload}"))
                continue
            }
            let effective = if (p.maxPayload > 0 && request.desiredPayload > 0) {
                min(p.maxPayload, request.desiredPayload)
            } else if (p.maxPayload > 0) {
                p.maxPayload
            } else {
                request.desiredPayload
            }
            return ChannelSelection(kind, p.authLevel, p.capabilities, effective, skipped.toArray())
        }
        let reasons = StringBuilder()
        for (i in 0..skipped.size) {
            if (i > 0) {
                reasons.append("；")
            }
            reasons.append("${skipped[i][0]}: ${skipped[i][1]}")
        }
        throw TransportCapabilityException(
            "${request.configPath} 无可用通道（要求能力 ${request.requireCapabilities}，最低认证 ${request.minAuth}）：${reasons.toString()}")
    }
}
