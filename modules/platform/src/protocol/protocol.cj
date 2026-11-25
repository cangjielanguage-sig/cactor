/*
 * CActor Platform.Protocol - 版本化 socket 协议的平台门面（F5）
 *
 * F5 的线格式实现落在 `cactor_core.message.WireProtocol`（能力位）、
 * `cactor_remote`（握手协商 / GoAway）与 `cactor_foundation.coordination`（租约到期）。
 * 本包不复制编解码逻辑，只把平台使用方（Edge / MCP / 自定义接入层）需要的类型
 * 收进一个稳定的命名空间，并提供 `ProtocolCapabilities` 这一只读视图：
 * 从 `PeerWireProfile` 读出"对端到底支持什么"，避免调用方自己拼能力位。
 */
package cactor_platform.protocol

/** 重导出：能力位常量与判定（本版本 / 最低版本 / 各能力位） */
public import cactor_core.message.{WireProtocol}
/** 重导出：握手协商得到的对端画像 */
public import cactor_remote.{PeerWireProfile}
/** 重导出：连接级告别（带 FrameTooLarge / MalformedFrame 原因） */
public import cactor_remote.{GoAwayReason, GoAwayInfo}
/** 重导出：租约到期 / 被撤销 / 后端不可达（与 fencing 的 StaleFencingToken 可区分） */
public import cactor_foundation.coordination.{LeaseLostReason, LeaseLostException}
/** 重导出：背压结果带容量（`Backpressured(inFlight, limit)`，F5 第三支柱） */
public import cactor_patterns.backpressure.{AskBackpressuredException, OfferResult}

/**
 * 对端能力快照（只读）。
 *
 * 旧对端（握手未带能力扩展）的 `negotiated=false`，所有可选能力按 false 处理，
 * `maxFrameBytes=0` 表示"未知，按本节点上限编码"——与 remote 层的保守策略一致。
 */
public struct ProtocolCapabilities <: ToString {
    /** 对端协议版本；旧节点为 `WireProtocol.LEGACY_VERSION` */
    public let protocolVersion: Int64
    /** 是否在握手里宣告了能力（false = 旧节点） */
    public let negotiated: Bool
    /** 对端宣告的原始能力位；保留未知位，便于排查更高版本的对端 */
    public let rawCapabilities: UInt64
    /** 能读短类型 id 帧（B2） */
    public let shortTypeIds: Bool
    /** 能解压压缩帧（B3） */
    public let compression: Bool
    /** 能接收分片大消息（B3） */
    public let chunking: Bool
    /** 协商的单帧上限；0 表示未协商/未知 */
    public let maxFrameBytes: Int64
    /** 支持带原因的 GoAway 帧（F5） */
    public let goAwayWithReason: Bool
    /** 背压错误携带容量信息（F5） */
    public let backpressureMetadata: Bool

    public init(profile: PeerWireProfile) {
        this.protocolVersion = profile.protocolVersion
        this.negotiated = profile.negotiated
        this.rawCapabilities = profile.capabilities
        let caps = profile.capabilities
        let known = profile.negotiated
        this.shortTypeIds = known && WireProtocol.supports(caps, WireProtocol.CAP_SHORT_TYPE_ID)
        this.compression = known && WireProtocol.supports(caps, WireProtocol.CAP_COMPRESSION)
        this.chunking = known && WireProtocol.supports(caps, WireProtocol.CAP_CHUNKING)
        this.goAwayWithReason = known && WireProtocol.supports(caps, WireProtocol.CAP_GOAWAY)
        this.backpressureMetadata = known && WireProtocol.supports(caps, WireProtocol.CAP_BACKPRESSURE_METADATA)
        this.maxFrameBytes = if (known && WireProtocol.supports(caps, WireProtocol.CAP_MAX_FRAME)) {
            profile.maxFrameBytes
        } else {
            0
        }
    }

    /** 一行可读摘要，用于日志/管理端点 */
    public func summary(): String {
        let maxFrame = if (maxFrameBytes > 0) { " maxFrame=${maxFrameBytes}" } else { "" }
        // 用原始能力位描述：对端版本更高时未知位显示为 bitN，不被静默丢弃
        let caps = if (negotiated) { rawCapabilities } else { WireProtocol.CAP_NONE }
        "${if (negotiated) { "" } else { "legacy " }}protocol=${protocolVersion}" +
            " caps=${WireProtocol.describe(caps)}${maxFrame}"
    }

    public func toString(): String {
        summary()
    }
}
