/*
 * CActor Remote - 远程 ask、远程 watch、跨节点回复与可靠投递
 *
 * 发送方：远程消息中的发送方编码为 "remote://host:port/name"。对端 Actor 用 context.reply 回复时，
 * 回复经网络送回该名称（本地 Actor 作为发送方时会自动注册一个回复入口）。
 *
 * 远程 ask：回复入口带节点启动标识与序号，所有终态及停机后注销。
 *
 * 远程 watch（对标 Akka 远程死亡监视）：
 * - 节点级：监视方定期向被监视节点发送 PING，对方回 PONG；用 Phi Accrual 检测器判断节点是否可达。
 *   节点不可达时，向所有监视该节点上 Actor 的本地 Actor 投递 Terminated。
 * - Actor 级：被监视节点用一个本地监视 Actor（enableRemoteWatch 创建）监视已暴露的 Actor，
 *   它停止后向订阅的节点发送 DEATH，监视方投递 Terminated。
 *
 * 可靠投递（对标 Akka Reliable Delivery，至少一次 + 去重 = 恰好一次、按序）：
 * - 发送端为每个 (目标节点, 目标名称) 维护一个通道：消息带序号，保存到确认为止，超时重发。
 * - 接收端按通道记录期望序号：重复的丢弃，乱序的缓存（有上限），按序投递；累计确认定期发回。
 * - 通道 ID = 发送端地址/目标/发送端启动标识#代数。代数每新建一个通道加一，因此发送端重启、
 *   通道重置或放弃后重建，都是接收端从未见过的新通道；接收端见到新一代通道就回收同一发送端的旧通道。
 * - 对端重启（E41）：确认（ACK）带接收端的启动标识。标识变了说明对端是新实例、序号状态已丢失，
 *   发送端把未确认的消息改用新通道从 1 重新编号重发——跨重启是"至少一次"（旧实例收到但没来得及确认的会再投一次），
 *   与 Akka 的 ProducerController 在消费端重启后重发未确认消息相同。
 * - 上限与放弃（对标 Akka system-message-buffer-size / give-up-system-message-after）：
 *   每个通道最多 maxUnacked 条未确认消息，满了丢弃新消息并计数；最老的未确认消息超过 giveUpAfter
 *   仍未确认，就放弃该节点的全部通道，并向监视该节点上 Actor 的本地 Actor 投递 Terminated。
 *
 * 控制消息通过名称 "$sys" 以 StringMessage 发送，格式为 "命令|参数..."，因此暴露的名称不能包含 '|'。
 * WATCH / UNWATCH / DEATH 走可靠通道（丢一条就会让监视永远收不到 Terminated）；
 * PING / PONG / ACK 是周期性、幂等的，丢了下一轮会补，走普通发送。
 * PONG 带被监视节点的启动标识：标识变了说明节点重启过（哪怕没超过心跳容忍时间），
 * 旧实例上的 Actor 都已不在，立即投递 Terminated。
 */
package cactor_remote

import std.collection.*
import std.random.*
import std.sync.*
import std.time.*
import std.convert.*
import std.math.*
import std.sort.*
import cactor_core.actor.*
import cactor_core.message.*
import cactor_core.typed.{TypedPromise, TypedAskTimeoutException, PromiseActorRef}
import cactor_core.dsl.{AskInbox}
import cactor_foundation.network.{NetworkAddress, NetworkTransport, TransportHandshake, TransportSecurity, TcpTransport}
import cactor_foundation.hashing.{hmacSha256, toHex, fromHex, constantTimeEquals}
import cactor_foundation.detector.{PhiAccrualFailureDetector, monotonicMillis}
import cactor_foundation.logging.{Logger, Logging, LogRateLimiter}

let log_remoting: Logger = Logging.logger("cactor_remote.remoting")
// 可靠通道溢出可能成批出现：每 5 分钟逐条记前 10 条
let overflowLog: LogRateLimiter = LogRateLimiter(10, Duration.minute * 5)
// 编码失败通常是某个类型漏注册编解码器，同一类型会反复出现：同样每 5 分钟逐条记前 10 条
let encodeFailureLog: LogRateLimiter = LogRateLimiter(10, Duration.minute * 5)

/**
 * 把对端提供的不可信文本压成单行，防止通过换行 / 制表符伪造日志行（P1-16）。
 * 只做控制字符替换，不改动可见内容，日志可读性不受影响。
 */
func sanitizeLogText(text: String): String {
    text.replace("\r", " ").replace("\n", " ").replace("\t", " ")
}

const SYS_NAME: String = "$sys"
const REMOTE_PREFIX: String = "remote://"

/** 把 (地址, 名称) 编码为发送方字符串 */
public func encodeRemoteSender(address: NetworkAddress, name: String): String {
    "${REMOTE_PREFIX}${address.toString()}/${name}"
}

/** 解析 "remote://host:port/name"；不是远程发送方时返回 None */
public func parseRemoteSender(text: String): Option<(NetworkAddress, String)> {
    if (!text.startsWith(REMOTE_PREFIX)) {
        return None<(NetworkAddress, String)>
    }
    let rest = text[REMOTE_PREFIX.size..]
    match (rest.indexOf("/")) {
        case Some(i) =>
            try {
                Some((NetworkAddress.parse(rest[0..i]), rest[(i + 1)..]))
            } catch (_: Exception) {
                None<(NetworkAddress, String)>
            }
        case None => None<(NetworkAddress, String)>
    }
}

// 默认值同 Akka：system-message-buffer-size = 20000，give-up-system-message-after = 6 h
let DEFAULT_MAX_UNACKED: Int64 = 20000
let DEFAULT_GIVE_UP_AFTER: Duration = Duration.hour * 6
// 全节点未确认消息上限：每通道 20000 × 通道数不可接受，节点总量必须另有上限
let DEFAULT_MAX_TOTAL_UNACKED: Int64 = 200000
// 全节点入站乱序缓冲上限
let DEFAULT_MAX_INBOUND_BUFFERED: Int64 = 200000

/** 远程 ask 容量已满：请求尚未发送，调用方可据此决定退避或拒绝业务请求。 */
public class RemoteAskCapacityException <: Exception {
    public let limit: Int64
    public init(limit: Int64) {
        super("远程 ask 已达并发上限 ${limit}")
        this.limit = limit
    }
}

/** 对端状态满额时明确失败，不删除身份历史来腾出空间。 */
public class RemotePeerCapacityException <: Exception {
    public init(limit: Int64) { super("远程对端状态已达容量上限 ${limit}") }
}

/** 远程层参数 */
public struct RemotingSettings {
    /** 节点心跳间隔 */
    public let heartbeatInterval: Duration
    /** Phi Accrual 阈值 */
    public let phiThreshold: Float64
    /** 可以容忍的心跳停顿 */
    public let acceptableHeartbeatPause: Duration
    /** 可靠投递：未确认消息的重发间隔 */
    public let resendInterval: Duration
    /** 可靠投递：确认的发送间隔（累计确认） */
    public let ackInterval: Duration
    /** 可靠投递：每个通道最多保存的未确认消息数（接收端乱序缓冲同样以此为上限）；满了丢弃新消息并计数 */
    public let maxUnacked: Int64
    /** 通道序号/去重状态按管理器生命周期保留，满额拒绝新通道。 */
    public let maxOutboundReliableChannels: Int64
    public let maxInboundReliableChannels: Int64
    /** 身份、握手挑战和隔离表各自最多保留的条目数。 */
    public let maxKnownPeers: Int64
    /** 全节点未确认消息上限（所有出站通道合计）。每通道的上限不能替代它：通道数多时总量仍会失控。 */
    public let maxTotalUnacked: Int64
    /** 全节点入站乱序缓冲上限（所有入站通道合计）。 */
    public let maxInboundBuffered: Int64
    /** 本管理器经典及类型化远程 ask 共用的并发上限 */
    public let maxPendingAsks: Int64
    /** 可靠投递：最老的未确认消息超过这个时长仍未确认，放弃该节点的全部通道并投递 Terminated */
    public let giveUpAfter: Duration
    /**
     * 共享密钥（E7′）：设置后连接握手带 HMAC-SHA256，双向校验，不知道密钥的节点连不上；
     * 不设置时握手只交换身份（地址 + 启动标识），不鉴权
     */
    public let secureCookie: Option<String>
    /**
     * 传输加密（E65）：设置后每条连接先完成加密握手（如 RemoteTls 的 TLS 1.3 双向认证），明文连接被拒绝；
     * 与共享密钥可以叠加（TLS 认证"持有本集群 CA 签发的证书"，密钥再认证"知道本集群的密钥"）
     */
    public let transportSecurity: Option<TransportSecurity>
    /**
     * 心跳判定不可达后隔离该实例多久（P1-1）。None（默认）= 永久隔离，同 Akka：误判的对端须重启才能重新通信。
     * 设为时长后，**仅由心跳超时引起**的隔离到期后允许同一启动标识重新握手——GC 停顿、短时网络抖动不再等于永久下线。
     * 对端重启（换 uid）、可靠消息放弃、集群移除成员、手动 quarantine 引起的隔离始终永久，不受此项影响。
     * 到期前监视者已收到 Terminated、发往它的未确认可靠消息已丢弃；恢复后需要重新 watchRemote
     */
    public let heartbeatQuarantineFor: Option<Duration>
    /**
     * 要求每条连接都出示证书主体（mTLS）。开启后，未加密或单向认证的连接在握手阶段被拒绝，
     * 共享密钥不再能替代节点身份；可配合 requirePeerSubject(address, subject) 绑定具体地址
     */
    public let requirePeerSubject: Bool

    public init(heartbeatInterval: Duration, phiThreshold: Float64, acceptableHeartbeatPause: Duration,
        resendInterval: Duration, ackInterval: Duration) {
        this(heartbeatInterval, phiThreshold, acceptableHeartbeatPause, resendInterval, ackInterval,
            DEFAULT_MAX_UNACKED, DEFAULT_GIVE_UP_AFTER)
    }

    public init(heartbeatInterval: Duration, phiThreshold: Float64, acceptableHeartbeatPause: Duration,
        resendInterval: Duration, ackInterval: Duration, maxUnacked: Int64, giveUpAfter: Duration) {
        this(heartbeatInterval, phiThreshold, acceptableHeartbeatPause, resendInterval, ackInterval, maxUnacked,
            giveUpAfter, None<String>)
    }

    public init(heartbeatInterval: Duration, phiThreshold: Float64, acceptableHeartbeatPause: Duration,
        resendInterval: Duration, ackInterval: Duration, maxUnacked: Int64, giveUpAfter: Duration,
        secureCookie: Option<String>) {
        this(heartbeatInterval, phiThreshold, acceptableHeartbeatPause, resendInterval, ackInterval, maxUnacked,
            giveUpAfter, secureCookie, None<TransportSecurity>)
    }

    public init(heartbeatInterval: Duration, phiThreshold: Float64, acceptableHeartbeatPause: Duration,
        resendInterval: Duration, ackInterval: Duration, maxUnacked: Int64, giveUpAfter: Duration,
        secureCookie: Option<String>, transportSecurity: Option<TransportSecurity>, maxPendingAsks!: Int64 = 1024,
        maxOutboundReliableChannels!: Int64 = 4096, maxInboundReliableChannels!: Int64 = 4096,
        maxKnownPeers!: Int64 = 4096, maxTotalUnacked!: Int64 = DEFAULT_MAX_TOTAL_UNACKED,
        maxInboundBuffered!: Int64 = DEFAULT_MAX_INBOUND_BUFFERED,
        heartbeatQuarantineFor!: Option<Duration> = None<Duration>, requirePeerSubject!: Bool = false) {
        if (let Some(d) <- heartbeatQuarantineFor) {
            if (d <= Duration.Zero) {
                throw IllegalArgumentException("heartbeatQuarantineFor 必须为正数时长: ${d}")
            }
        }
        this.heartbeatQuarantineFor = heartbeatQuarantineFor
        if (requirePeerSubject && transportSecurity.isNone()) {
            throw IllegalArgumentException("要求证书主体时必须同时配置传输加密（mTLS）")
        }
        this.requirePeerSubject = requirePeerSubject
        if (maxKnownPeers <= 0) {
            throw IllegalArgumentException("已知对端数量上限必须为正数")
        }
        this.maxKnownPeers = maxKnownPeers
        if (maxTotalUnacked <= 0 || maxInboundBuffered <= 0) {
            throw IllegalArgumentException("全节点消息预算必须为正数")
        }
        this.maxTotalUnacked = maxTotalUnacked
        this.maxInboundBuffered = maxInboundBuffered
        if (maxOutboundReliableChannels <= 0 || maxInboundReliableChannels <= 0) {
            throw IllegalArgumentException("可靠通道数量上限必须为正数")
        }
        this.maxOutboundReliableChannels = maxOutboundReliableChannels
        this.maxInboundReliableChannels = maxInboundReliableChannels
        if (maxPendingAsks <= 0) {
            throw IllegalArgumentException("maxPendingAsks 必须为正数: ${maxPendingAsks}")
        }
        this.maxPendingAsks = maxPendingAsks
        if (maxUnacked <= 0) {
            throw IllegalArgumentException("maxUnacked 必须为正数: ${maxUnacked}")
        }
        this.heartbeatInterval = heartbeatInterval
        this.phiThreshold = phiThreshold
        this.acceptableHeartbeatPause = acceptableHeartbeatPause
        this.resendInterval = resendInterval
        this.ackInterval = ackInterval
        this.maxUnacked = maxUnacked
        this.giveUpAfter = giveUpAfter
        if (let Some(c) <- secureCookie) {
            if (c.isEmpty()) {
                throw IllegalArgumentException("secureCookie 不能为空字符串")
            }
        }
        this.secureCookie = secureCookie
        this.transportSecurity = transportSecurity
    }

    /**
     * 默认值：心跳 1 s、φ 阈值 10、容忍停顿 10 s（同 Akka watch-failure-detector），重发 200 ms，确认 10 ms，
     * 未确认上限 20000 条，6 小时后放弃（同 Akka）。
     * 心跳判定不可达默认隔离对端且不可撤回（E7′），所以容忍停顿取得宽：此前 1 s，一次 GC 停顿就可能误判；
     * 需要抖动后自动恢复时用 withHeartbeatQuarantine
     */
    public static func defaults(): RemotingSettings {
        RemotingSettings(Duration.second, 10.0, Duration.second * 10, Duration.millisecond * 200,
            Duration.millisecond * 10)
    }

    /** 换掉可靠投递的上限与放弃时长，其余不变 */
    public func withLimits(maxUnacked: Int64, giveUpAfter: Duration): RemotingSettings {
        RemotingSettings(heartbeatInterval, phiThreshold, acceptableHeartbeatPause, resendInterval, ackInterval,
            maxUnacked, giveUpAfter, secureCookie, transportSecurity, maxPendingAsks: maxPendingAsks,
            maxOutboundReliableChannels: maxOutboundReliableChannels, maxInboundReliableChannels: maxInboundReliableChannels,
            maxKnownPeers: maxKnownPeers, maxTotalUnacked: maxTotalUnacked, maxInboundBuffered: maxInboundBuffered,
            heartbeatQuarantineFor: heartbeatQuarantineFor, requirePeerSubject: requirePeerSubject)
    }

    /** 设置经典及类型化远程 ask 共用的并发上限，满额不发送 */
    public func withAskLimit(limit: Int64): RemotingSettings {
        RemotingSettings(heartbeatInterval, phiThreshold, acceptableHeartbeatPause, resendInterval, ackInterval,
            maxUnacked, giveUpAfter, secureCookie, transportSecurity, maxPendingAsks: limit,
            maxOutboundReliableChannels: maxOutboundReliableChannels, maxInboundReliableChannels: maxInboundReliableChannels,
            maxKnownPeers: maxKnownPeers, maxTotalUnacked: maxTotalUnacked, maxInboundBuffered: maxInboundBuffered,
            heartbeatQuarantineFor: heartbeatQuarantineFor, requirePeerSubject: requirePeerSubject)
    }

    /** 设置共享密钥，其余不变（集群内所有节点须相同） */
    public func withSecureCookie(cookie: String): RemotingSettings {
        RemotingSettings(heartbeatInterval, phiThreshold, acceptableHeartbeatPause, resendInterval, ackInterval,
            maxUnacked, giveUpAfter, Some(cookie), transportSecurity, maxPendingAsks: maxPendingAsks,
            maxOutboundReliableChannels: maxOutboundReliableChannels, maxInboundReliableChannels: maxInboundReliableChannels,
            maxKnownPeers: maxKnownPeers, maxTotalUnacked: maxTotalUnacked, maxInboundBuffered: maxInboundBuffered,
            heartbeatQuarantineFor: heartbeatQuarantineFor, requirePeerSubject: requirePeerSubject)
    }

    /** 设置传输加密，其余不变（集群内所有节点须一致：加密节点拒绝明文连接） */
    public func withTransportSecurity(security: TransportSecurity): RemotingSettings {
        RemotingSettings(heartbeatInterval, phiThreshold, acceptableHeartbeatPause, resendInterval, ackInterval,
            maxUnacked, giveUpAfter, secureCookie, Some(security), maxPendingAsks: maxPendingAsks,
            maxOutboundReliableChannels: maxOutboundReliableChannels, maxInboundReliableChannels: maxInboundReliableChannels,
            maxKnownPeers: maxKnownPeers, maxTotalUnacked: maxTotalUnacked, maxInboundBuffered: maxInboundBuffered,
            heartbeatQuarantineFor: heartbeatQuarantineFor, requirePeerSubject: requirePeerSubject)
    }

    /** 不回收去重状态；满额拒绝新通道，已有通道不受影响。 */
    public func withChannelLimits(outbound: Int64, inbound: Int64): RemotingSettings {
        RemotingSettings(heartbeatInterval, phiThreshold, acceptableHeartbeatPause, resendInterval, ackInterval,
            maxUnacked, giveUpAfter, secureCookie, transportSecurity, maxPendingAsks: maxPendingAsks,
            maxOutboundReliableChannels: outbound, maxInboundReliableChannels: inbound, maxKnownPeers: maxKnownPeers,
            maxTotalUnacked: maxTotalUnacked, maxInboundBuffered: maxInboundBuffered,
            heartbeatQuarantineFor: heartbeatQuarantineFor, requirePeerSubject: requirePeerSubject)
    }

    /** 限制身份、出站握手挑战与隔离表；满额不驱逐历史。 */
    public func withPeerLimit(limit: Int64): RemotingSettings {
        RemotingSettings(heartbeatInterval, phiThreshold, acceptableHeartbeatPause, resendInterval, ackInterval,
            maxUnacked, giveUpAfter, secureCookie, transportSecurity, maxPendingAsks: maxPendingAsks,
            maxOutboundReliableChannels: maxOutboundReliableChannels, maxInboundReliableChannels: maxInboundReliableChannels,
            maxKnownPeers: limit, maxTotalUnacked: maxTotalUnacked, maxInboundBuffered: maxInboundBuffered,
            heartbeatQuarantineFor: heartbeatQuarantineFor, requirePeerSubject: requirePeerSubject)
    }

    /**
     * 设置全节点消息预算：所有出站通道的未确认消息合计、所有入站通道的乱序缓冲合计。
     * 每通道的上限只约束单通道；通道数多时总量仍会失控，必须另有节点级上限
     */
    public func withNodeBudget(totalUnacked: Int64, inboundBuffered: Int64): RemotingSettings {
        RemotingSettings(heartbeatInterval, phiThreshold, acceptableHeartbeatPause, resendInterval, ackInterval,
            maxUnacked, giveUpAfter, secureCookie, transportSecurity, maxPendingAsks: maxPendingAsks,
            maxOutboundReliableChannels: maxOutboundReliableChannels, maxInboundReliableChannels: maxInboundReliableChannels,
            maxKnownPeers: maxKnownPeers, maxTotalUnacked: totalUnacked, maxInboundBuffered: inboundBuffered,
            heartbeatQuarantineFor: heartbeatQuarantineFor, requirePeerSubject: requirePeerSubject)
    }

    /**
     * 心跳超时引起的隔离改为有期限（P1-1）：到期后同一启动标识可以重新握手。其余隔离原因仍永久，
     * 见 heartbeatQuarantineFor。时长必须为正
     */
    public func withHeartbeatQuarantine(duration: Duration): RemotingSettings {
        RemotingSettings(heartbeatInterval, phiThreshold, acceptableHeartbeatPause, resendInterval, ackInterval,
            maxUnacked, giveUpAfter, secureCookie, transportSecurity, maxPendingAsks: maxPendingAsks,
            maxOutboundReliableChannels: maxOutboundReliableChannels, maxInboundReliableChannels: maxInboundReliableChannels,
            maxKnownPeers: maxKnownPeers, maxTotalUnacked: maxTotalUnacked, maxInboundBuffered: maxInboundBuffered,
            heartbeatQuarantineFor: Some(duration), requirePeerSubject: requirePeerSubject)
    }

    /**
     * 要求每连接出示证书主体（mTLS）：共享密钥不能替代节点身份。可与 requirePeerSubject 地址绑定叠加
     */
    public func withPeerSubjectRequired(): RemotingSettings {
        RemotingSettings(heartbeatInterval, phiThreshold, acceptableHeartbeatPause, resendInterval, ackInterval,
            maxUnacked, giveUpAfter, secureCookie, transportSecurity, maxPendingAsks: maxPendingAsks,
            maxOutboundReliableChannels: maxOutboundReliableChannels, maxInboundReliableChannels: maxInboundReliableChannels,
            maxKnownPeers: maxKnownPeers, maxTotalUnacked: maxTotalUnacked, maxInboundBuffered: maxInboundBuffered,
            heartbeatQuarantineFor: heartbeatQuarantineFor, requirePeerSubject: true)
    }

    /** 启用 TLS（E65），等同 withTransportSecurity(tls) */
    public func withTls(tls: RemoteTls): RemotingSettings {
        withTransportSecurity(tls)
    }
}

/** 可靠通道槽与拒绝次数；拒绝按信封/发送尝试累计，不代表唯一消息数。 */
public struct ReliableChannelStats {
    public let outboundChannels: Int64
    public let inboundChannels: Int64
    public let outboundRejected: Int64
    public let inboundRejected: Int64

    public init(outboundChannels: Int64, inboundChannels: Int64, outboundRejected: Int64, inboundRejected: Int64) {
        this.outboundChannels = outboundChannels
        this.inboundChannels = inboundChannels
        this.outboundRejected = outboundRejected
        this.inboundRejected = inboundRejected
    }
}

/** 可靠投递统计（单调递增的计数，unacked 除外） */
public struct ReliableDeliveryStats {
    /** 超时重发的次数 */
    public let resent: Int64
    /** 接收端丢弃的重复消息数 */
    public let duplicatesDropped: Int64
    /** 当前未确认的消息数 */
    public let unacked: Int64
    /** 通道已满而丢弃的新消息数 */
    public let overflowDropped: Int64
    /** 超过 giveUpAfter 而放弃的未确认消息数 */
    public let gaveUp: Int64
    /** 发现对端重启（启动标识变化）的次数，含 ACK 与 PONG 两条途径 */
    public let peerRestarts: Int64
    /** 节点级预算满额而丢弃的消息数（所有出站通道的未确认消息合计达到上限） */
    public let nodeBudgetDropped: Int64
    /** 因启动标识不匹配（对端已换代）而拒绝的旧代信封数 */
    public let staleGenerationRejected: Int64

    /** 所有入站通道当前保留的乱序缓冲条数 */
    public let inboundBuffered: Int64
    /**
     * 编码失败而放弃的消息数（载荷没注册编解码器、编解码器抛异常、对端缺少所需线协议能力）。
     * 重试不会让编码成功，所以这些消息不重发、不计入 gaveUp、也不隔离对端
     */
    public let serializationFailed: Int64

    public init(resent: Int64, duplicatesDropped: Int64, unacked: Int64, overflowDropped: Int64, gaveUp: Int64,
        peerRestarts: Int64, nodeBudgetDropped!: Int64 = 0, staleGenerationRejected!: Int64 = 0,
        inboundBuffered!: Int64 = 0, serializationFailed!: Int64 = 0) {
        this.resent = resent
        this.duplicatesDropped = duplicatesDropped
        this.unacked = unacked
        this.overflowDropped = overflowDropped
        this.gaveUp = gaveUp
        this.peerRestarts = peerRestarts
        this.nodeBudgetDropped = nodeBudgetDropped
        this.staleGenerationRejected = staleGenerationRejected
        this.inboundBuffered = inboundBuffered
        this.serializationFailed = serializationFailed
    }
}

/**
 * 可靠投递的准入结果（tryTellReliable）。
 *
 * 只有 Accepted 的消息进了可靠通道，"按序、恰好一次（跨对端重启为至少一次）"的承诺只对它们成立；
 * 其余结果表示这条消息已被放弃、不会重发，调用方可以退避、改道或向上报错。
 * 不复用 cactor_patterns 的 OfferResult：remote 层级低于 patterns，不能反向依赖
 */
public enum ReliableSendResult {
    /** 已进入可靠通道（已发出或因连接问题等待重发） */
    | Accepted
    /** 新通道数量达到 maxOutboundReliableChannels（参数为上限） */
    | ChannelLimitReached(Int64)
    /** 该通道未确认消息达到 maxUnacked（参数为上限） */
    | ChannelFull(Int64)
    /** 全节点未确认消息达到 maxTotalUnacked（参数为上限） */
    | NodeBudgetExhausted(Int64)
    /** 编码失败：没注册编解码器、编解码器抛异常或对端缺少所需线协议能力（参数为原因） */
    | SerializationFailed(String)
}

extend ReliableSendResult <: ToString {
    public func isAccepted(): Bool {
        match (this) {
            case Accepted => true
            case _ => false
        }
    }

    public func toString(): String {
        match (this) {
            case Accepted => "Accepted"
            case ChannelLimitReached(n) => "ChannelLimitReached(通道数上限 ${n})"
            case ChannelFull(n) => "ChannelFull(每通道未确认上限 ${n})"
            case NodeBudgetExhausted(n) => "NodeBudgetExhausted(节点级未确认上限 ${n})"
            case SerializationFailed(r) => "SerializationFailed(${r})"
        }
    }
}

/**
 * 全节点可靠消息预算的占用：准入用的节点级计数与各通道实际保留量。
 * 两者应始终相等；不等说明某条删除路径漏还预算（计数漂移），诊断与测试用
 */
public struct ReliableBudgetUsage {
    /** 节点级未确认计数（准入依据） */
    public let unacked: Int64
    /** 各出站通道实际保留的未确认消息合计 */
    public let retainedUnacked: Int64
    /** 节点级入站乱序缓冲计数（准入依据） */
    public let inboundBuffered: Int64
    /** 各入站通道实际保留的乱序缓冲合计 */
    public let retainedInboundBuffered: Int64
    public let maxTotalUnacked: Int64
    public let maxInboundBuffered: Int64

    public init(unacked: Int64, retainedUnacked: Int64, inboundBuffered: Int64, retainedInboundBuffered: Int64,
        maxTotalUnacked: Int64, maxInboundBuffered: Int64) {
        this.unacked = unacked
        this.retainedUnacked = retainedUnacked
        this.inboundBuffered = inboundBuffered
        this.retainedInboundBuffered = retainedInboundBuffered
        this.maxTotalUnacked = maxTotalUnacked
        this.maxInboundBuffered = maxInboundBuffered
    }
}

extend SimpleRemoteManager {
    /** start 前配置；加密设置在启动后抛 IllegalStateException，通道预算低于已有槽数抛 IllegalArgumentException。 */
    public func configure(settings: RemotingSettings): Unit {
        if (settings.transportSecurity.isSome() && isStarted()) {
            throw IllegalStateException("传输加密须在 start 之前配置")
        }
        core.configure(settings)
    }

    /** 经传输加密建立的连接数（出站 + 入站）；未启用加密或不是 TCP 传输时为 0 */
    public func securedConnections(): Int64 {
        // 走接口而不是向下转型：传输被包装（黑洞注入等）时仍要拿到真实计数
        transportInternal().securedConnectionCount()
    }

    /** 传输层拒绝的入站连接数：加密握手失败（明文连接、证书不通过）与远程层握手被拒之和 */
    public func rejectedConnections(): Int64 {
        transportInternal().rejectedConnectionCount()
    }

    /** 向远程 Actor 发起请求，等待其 context.reply 的回复 */
    public func ask(target: RemoteActorRef, message: Message, timeout: Duration): TypedPromise<Message> {
        core.ask(target, message, timeout)
    }

    /** 允许其他节点监视本节点暴露的 Actor；spawn 用于创建一个本地系统 Actor */
    public func enableRemoteWatch(spawnWatcher: (() -> Actor) -> ActorRef): Unit {
        core.enableRemoteWatch(spawnWatcher)
    }

    /** 监视远程 Actor：它停止或其节点不可达时，watcher 收到 Terminated(target) */
    public func watchRemote(target: RemoteActorRef, watcher: ActorRef): Unit {
        core.watchRemote(target, watcher)
    }

    public func unwatchRemote(target: RemoteActorRef, watcher: ActorRef): Unit {
        core.unwatchRemote(target, watcher)
    }

    /**
     * 可靠投递：按序、恰好一次（丢包或断连后自动重发，接收端去重；接收端重启后未确认的消息在新通道重发，
     * 跨重启为至少一次）。
     *
     * 这些承诺只对**被接受**的消息成立。通道数、每通道未确认数或节点级预算满额时新消息被丢弃，
     * 载荷编码失败（没注册编解码器等）时这一条被放弃（不重试、不隔离对端）——此时本方法不抛异常，
     * 只计数（reliableDeliveryStats 的 overflowDropped / nodeBudgetDropped / serializationFailed）并限速告警。
     * 需要感知拒绝时用 tryTellReliable。对端缺少所需线协议能力时仍抛 WireIncompatibleException（入队前拒绝）
     */
    public func tellReliable(target: RemoteActorRef, message: Message): Unit {
        core.sendReliable(target, message, "")
    }

    public func tellReliable(target: RemoteActorRef, message: Message, sender: ActorRef): Unit {
        core.sendReliable(target, message, core.senderInfoFor(sender))
    }

    /**
     * 同 tellReliable，但返回准入结果而不是静默丢弃（P0-4）：Accepted 才表示消息进了可靠通道、
     * 投递承诺成立；其余结果说明消息已被放弃，调用方可以据此退避或报错。不抛异常
     * （线协议能力不足也以 SerializationFailed 返回）
     */
    public func tryTellReliable(target: RemoteActorRef, message: Message): ReliableSendResult {
        core.offerReliable(target, message, "")
    }

    public func tryTellReliable(target: RemoteActorRef, message: Message, sender: ActorRef): ReliableSendResult {
        core.offerReliable(target, message, core.senderInfoFor(sender))
    }

    /** 可靠投递统计：重发次数、接收端丢弃的重复消息数、未确认消息数 */
    public func reliableStats(): (Int64, Int64, Int64) {
        (core.resent.load(), core.duplicatesDropped.load(), core.unackedCount())
    }

    /**
     * 隔离远程节点的当前实例（对标 Akka quarantine）：它再也连不进来、已有连接断开，发往它的未确认可靠消息丢弃，
     * 监视它上面 Actor 的本地 Actor 收到 Terminated。对端须重启（换新的启动标识）才能重新通信
     */
    public func quarantine(address: NetworkAddress, reason: String): Unit {
        core.quarantineAddress(address.toString(), reason)
    }

    /** 隔离指定实例（"地址#uid"）：地址上已换成新实例时不影响新实例（见 RemotingCore.quarantineInstance） */
    public func quarantine(address: NetworkAddress, uid: UInt64, reason: String): Unit {
        core.quarantineInstance(address.toString(), uid, reason)
    }

    /** 类型化远程 ask 在途数量；与经典 ask 共用 maxPendingAsks。 */
    public func pendingTypedAskCount(): Int64 {
        core.pendingTypedAskCount()
    }

    /** 经典远程 ask 的在途数量；不包含 TypedAsk 的 replyEntryCount */
    public func pendingAskCount(): Int64 {
        core.pendingAskCount()
    }

    /**
     * 当前登记的回复入口数（本地 Actor 作为远程消息发送方时登记，Actor 终止后每秒清扫注销）。
     * 诊断用：稳定负载下应保持在"仍存活且发过远程消息的 Actor 数"附近，不随请求数增长
     */
    public func replyEntryCount(): Int64 {
        core.replyEntryCount()
    }

    /** 该地址当前已知的实例是否已被隔离 */
    public func isQuarantined(address: NetworkAddress): Bool {
        core.isQuarantined(address.toString())
    }

    /** 被拒绝的握手数（鉴权失败、格式非法、来自被隔离的实例） */
    public func rejectedHandshakes(): Int64 {
        core.handshakesRejected.load()
    }

    /** 已隔离的实例数 */
    /** 隔离表溢出后的保护状态；扩容与 stop/start 不会清除此状态。 */
    public func isPeerAdmissionClosed(): Bool {
        core.isPeerAdmissionClosed()
    }

    public func quarantinedCount(): Int64 {
        core.quarantinedCount()
    }

    /** 已到期解除的心跳超时隔离数（只在配置了 RemotingSettings.withHeartbeatQuarantine 时增长） */
    public func liftedQuarantineCount(): Int64 {
        core.quarantinesLifted.load()
    }

    /** 通道槽与容量拒绝诊断，拒绝次数包含重发。 */
    public func reliableChannelStats(): ReliableChannelStats {
        core.channelStats()
    }

    /** 可靠投递的完整统计（含溢出丢弃、放弃、对端重启次数） */
    public func reliableDeliveryStats(): ReliableDeliveryStats {
        ReliableDeliveryStats(core.resent.load(), core.duplicatesDropped.load(), core.unackedCount(),
            core.overflowDropped.load(), core.gaveUp.load(), core.peerRestarts.load(),
            nodeBudgetDropped: core.nodeBudgetDropped.load(),
            staleGenerationRejected: core.staleGenerationRejected.load(),
            inboundBuffered: core.budgetUsage().retainedInboundBuffered,
            serializationFailed: core.serializationFailed.load())
    }

    /** 全节点可靠消息预算占用：节点级计数与通道实际保留量，两者应相等 */
    public func reliableBudgetUsage(): ReliableBudgetUsage {
        core.budgetUsage()
    }

    /** 接收端幂等收件箱：已受理条目数与累计重复投递数（W05 processed 语义的观测口） */
    public func processedInboxStats(): (Int64, Int64) {
        (core.inbox.size(), core.inbox.duplicateCount())
    }

    // ---------------- F5 / B3 线协议诊断 ----------------

    /** 最近一次收到的 GoAway（带原因）；未收到时为 None */
    public func lastGoAway(): Option<GoAwayInfo> {
        core.lastGoAwayValue
    }

    /** 本节点发出的 GoAway 数（入站超限） */
    public func goAwaySentCount(): Int64 {
        core.goAwaySent.load() + transportInternal().goAwaySentCount()
    }

    /** 本节点收到的 GoAway 数 */
    public func goAwayReceivedCount(): Int64 {
        core.goAwayReceived.load()
    }

    /** 入站超限帧数（接收器侧；TCP 上限在传输层就被拦下的不计入） */
    public func oversizeFrameCount(): Int64 {
        getReceiver().getOversizeFrameCount()
    }

    /** 解压过的入站帧数 */
    public func compressedFrameCount(): Int64 {
        getReceiver().getCompressedFrameCount()
    }

    /** 重组完成的大消息数 */
    public func reassembledFrameCount(): Int64 {
        getReceiver().getReassembledFrameCount()
    }

    /**
     * 订阅"可靠消息被放弃"（G1-13）：载荷编码失败、或因通道 / 预算满额准入被拒的消息。
     * 典型用法：转发到系统死信 `remote.onDropped({ ev => system.publishDeadLetter(ev.message, ev.target) })`。
     * 可登记多个监听（按登记顺序通知）；连接失败进入重发队列、最终可能 giveUp 的消息不在此列。
     * Cluster 构造时已默认接到所在系统的死信，业务侧一般无需再登记。
     */
    public func onDropped(listener: (DroppedMessageEvent) -> Unit): Unit {
        core.addDroppedListener(listener)
    }
}
