/*
 * CActor Overlay - 覆盖层基础类型（PeerId、端点、对等记录）
 *
 * 计划 §7.3：使用确定性的 PeerId 排序与会话 nonce 消除同时拨号重复连接；
 * §6.1：`PeerId` 来自长期身份，`incarnation` 区分重启，`Endpoint` 只表示当前路径。
 *
 * 诚实说明：这里的 PeerId 是**应用层长期身份**（由调用方注入的密钥材料派生），
 * 不是 libp2p 的 multihash PeerId，也不做加密证明；`incarnation` 由调用方分配。
 */
package cactor_overlay

import std.collection.*
import std.sync.*
import std.time.*
import cactor_foundation.network.{NetworkAddress}
import cactor_foundation.hashing.{sha256, toHex}

/** 长期身份：16 字节摘要的十六进制表示 */
public struct PeerId <: ToString & Equatable<PeerId> {
    public let bytes: Array<UInt8>

    public init(bytes: Array<UInt8>) {
        if (bytes.size != 16) {
            throw IllegalArgumentException("PeerId 必须是 16 字节，收到 ${bytes.size} 字节")
        }
        this.bytes = bytes
    }

    /** 由长期身份材料派生（口令/公钥字节均可）：只做摘要，不做签名 */
    public static func derive(material: Array<UInt8>): PeerId {
        let digest = sha256(material)
        PeerId(digest[0..16])
    }

    /** 由种子文本派生（测试与演示用；生产必须用真实身份材料） */
    public static func fromSeed(seed: String): PeerId {
        derive(seed.toArray())
    }

    public func toString(): String {
        toHex(bytes)
    }

    public operator func ==(other: PeerId): Bool {
        bytes == other.bytes
    }

    public operator func !=(other: PeerId): Bool {
        !(this == other)
    }
}

/** 一个对端端点：地址 + 启动代数（区分重启） */
public class PeerEndpoint {
    public let peerId: PeerId
    public let address: NetworkAddress
    /** 启动代数：同一 PeerId 重启后必须变化，否则旧连接信用会被误继承 */
    public let incarnation: Int64

    public init(peerId: PeerId, address: NetworkAddress, incarnation: Int64) {
        this.peerId = peerId
        this.address = address
        this.incarnation = incarnation
    }

    public func toString(): String {
        "${peerId.toString()}@${incarnation}/${address.toString()}"
    }
}

/** 对等质量：用于邻居选择的评分，**不能当作授权依据**（计划 §7.3） */
public class PeerQuality {
    /** 成功交互计数 */
    public let successes: Int64
    /** 失败交互计数 */
    public let failures: Int64
    /** 最近一次成功的时间 */
    public let lastSuccess: MonoTime
    /** 故障域标识：邻居选择要保持故障域多样性 */
    public let failureDomain: String

    public init(successes: Int64, failures: Int64, lastSuccess: MonoTime, failureDomain: String) {
        this.successes = successes
        this.failures = failures
        this.lastSuccess = lastSuccess
        this.failureDomain = failureDomain
    }

    /** 质量分：成功减失败，下限 0；仅用于排序 */
    public func score(): Int64 {
        let raw = successes - failures
        if (raw < 0) { 0 } else { raw }
    }

    public static func initial(failureDomain: String): PeerQuality {
        PeerQuality(0, 0, MonoTime.now(), failureDomain)
    }
}

/** 覆盖层节点的自描述 */
public class OverlayIdentity {
    public let peerId: PeerId
    public let incarnation: Int64
    /** 故障域标识（用于邻居多样性） */
    public let failureDomain: String
    /** 本节点监听的端点 */
    public let endpoints: Array<NetworkAddress>

    public init(peerId: PeerId, incarnation: Int64, failureDomain: String, endpoints: Array<NetworkAddress>) {
        this.peerId = peerId
        this.incarnation = incarnation
        this.failureDomain = failureDomain
        this.endpoints = endpoints
    }

    /** 对端标识：地址 + 启动标识，语义与远程层一致 */
    public func peerKey(): String {
        "${peerId.toString()}#${incarnation}"
    }
}

/** 会话 nonce：同时拨号时用不同的 nonce 区分，避免双方把两次拨号当成同一条会话 */
public class SessionNonce {
    private let counter = AtomicInt64(0)
    private let prefix: Array<UInt8>

    public init(peerId: PeerId, incarnation: Int64) {
        // 前缀由身份 + 代数派生：不同代数的节点不会用同一个 nonce 空间
        this.prefix = sha256("${peerId.toString()}#${incarnation}".toArray())
    }

    /** 取下一个 nonce（同一前缀下单调递增） */
    public func next(): Array<UInt8> {
        let n = counter.fetchAdd(1) + 1
        let out = Array<UInt8>(24, repeat: 0)
        for (i in 0..16) {
            out[i] = prefix[i]
        }
        for (i in 0..8) {
            out[16 + i] = UInt8((n >> (8 * (7 - i))) & 0xFF)
        }
        out
    }
}

/** 端点的确定性排序键：先按地址，再按 PeerId，保证双方选主路径结果一致 */
public func endpointOrderKey(e: PeerEndpoint): String {
    "${e.address.toString()}|${e.peerId.toString()}"
}
