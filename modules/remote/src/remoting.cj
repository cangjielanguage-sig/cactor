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
        heartbeatQuarantineFor!: Option<Duration> = None<Duration>) {
        if (let Some(d) <- heartbeatQuarantineFor) {
            if (d <= Duration.Zero) {
                throw IllegalArgumentException("heartbeatQuarantineFor 必须为正数时长: ${d}")
            }
        }
        this.heartbeatQuarantineFor = heartbeatQuarantineFor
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
            heartbeatQuarantineFor: heartbeatQuarantineFor)
    }

    /** 设置经典及类型化远程 ask 共用的并发上限，满额不发送 */
    public func withAskLimit(limit: Int64): RemotingSettings {
        RemotingSettings(heartbeatInterval, phiThreshold, acceptableHeartbeatPause, resendInterval, ackInterval,
            maxUnacked, giveUpAfter, secureCookie, transportSecurity, maxPendingAsks: limit,
            maxOutboundReliableChannels: maxOutboundReliableChannels, maxInboundReliableChannels: maxInboundReliableChannels,
            maxKnownPeers: maxKnownPeers, maxTotalUnacked: maxTotalUnacked, maxInboundBuffered: maxInboundBuffered,
            heartbeatQuarantineFor: heartbeatQuarantineFor)
    }

    /** 设置共享密钥，其余不变（集群内所有节点须相同） */
    public func withSecureCookie(cookie: String): RemotingSettings {
        RemotingSettings(heartbeatInterval, phiThreshold, acceptableHeartbeatPause, resendInterval, ackInterval,
            maxUnacked, giveUpAfter, Some(cookie), transportSecurity, maxPendingAsks: maxPendingAsks,
            maxOutboundReliableChannels: maxOutboundReliableChannels, maxInboundReliableChannels: maxInboundReliableChannels,
            maxKnownPeers: maxKnownPeers, maxTotalUnacked: maxTotalUnacked, maxInboundBuffered: maxInboundBuffered,
            heartbeatQuarantineFor: heartbeatQuarantineFor)
    }

    /** 设置传输加密，其余不变（集群内所有节点须一致：加密节点拒绝明文连接） */
    public func withTransportSecurity(security: TransportSecurity): RemotingSettings {
        RemotingSettings(heartbeatInterval, phiThreshold, acceptableHeartbeatPause, resendInterval, ackInterval,
            maxUnacked, giveUpAfter, secureCookie, Some(security), maxPendingAsks: maxPendingAsks,
            maxOutboundReliableChannels: maxOutboundReliableChannels, maxInboundReliableChannels: maxInboundReliableChannels,
            maxKnownPeers: maxKnownPeers, maxTotalUnacked: maxTotalUnacked, maxInboundBuffered: maxInboundBuffered,
            heartbeatQuarantineFor: heartbeatQuarantineFor)
    }

    /** 不回收去重状态；满额拒绝新通道，已有通道不受影响。 */
    public func withChannelLimits(outbound: Int64, inbound: Int64): RemotingSettings {
        RemotingSettings(heartbeatInterval, phiThreshold, acceptableHeartbeatPause, resendInterval, ackInterval,
            maxUnacked, giveUpAfter, secureCookie, transportSecurity, maxPendingAsks: maxPendingAsks,
            maxOutboundReliableChannels: outbound, maxInboundReliableChannels: inbound, maxKnownPeers: maxKnownPeers,
            maxTotalUnacked: maxTotalUnacked, maxInboundBuffered: maxInboundBuffered,
            heartbeatQuarantineFor: heartbeatQuarantineFor)
    }

    /** 限制身份、出站握手挑战与隔离表；满额不驱逐历史。 */
    public func withPeerLimit(limit: Int64): RemotingSettings {
        RemotingSettings(heartbeatInterval, phiThreshold, acceptableHeartbeatPause, resendInterval, ackInterval,
            maxUnacked, giveUpAfter, secureCookie, transportSecurity, maxPendingAsks: maxPendingAsks,
            maxOutboundReliableChannels: maxOutboundReliableChannels, maxInboundReliableChannels: maxInboundReliableChannels,
            maxKnownPeers: limit, maxTotalUnacked: maxTotalUnacked, maxInboundBuffered: maxInboundBuffered,
            heartbeatQuarantineFor: heartbeatQuarantineFor)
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
            heartbeatQuarantineFor: heartbeatQuarantineFor)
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
            heartbeatQuarantineFor: Some(duration))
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

// ======================= 可靠投递信封 =======================

/** 可靠投递的信封：通道 ID、序号、确认回送地址、原发送方、载荷 */
public class ReliableEnvelope <: Message {
    public let channelId: String
    public let seq: Int64
    public let replyAddress: String
    public let senderInfo: String
    public let payload: Message

    public init(channelId: String, seq: Int64, replyAddress: String, senderInfo: String, payload: Message) {
        this.channelId = channelId
        this.seq = seq
        this.replyAddress = replyAddress
        this.senderInfo = senderInfo
        this.payload = payload
    }

    public func messageType(): String {
        "cactor.ReliableEnvelope"
    }
}

/**
 * 可靠消息被放弃的事件（G1-13）。只在"这条消息确定不会送达"时产生：
 * - 载荷编码失败（没注册编解码器、编解码器抛异常）；
 * - 通道数、每通道未确认数或节点级预算满额，准入被拒。
 *
 * 集成层用 `SimpleRemoteManager.onDropped` 订阅，转发到系统死信：
 * `remote.onDropped({ ev => system.publishDeadLetter(ev.message, ev.target) })`。
 * 连接失败（进入重发队列、最终可能 giveUp）不在此列，那是"暂时失败"。
 */
public struct DroppedMessageEvent <: ToString {
    /** 被放弃的原消息（没有经过线编码） */
    public let message: Message
    /** 原目标描述，形如 `地址/actor 名` */
    public let target: String
    /** 放弃原因（编码失败 / 通道满 / 节点预算满 / 通道数上限） */
    public let reason: String

    public init(message: Message, target: String, reason: String) {
        this.message = message
        this.target = target
        this.reason = reason
    }

    public func toString(): String {
        "DroppedMessageEvent(${target}: ${reason})"
    }
}

class ReliableEnvelopeCodec <: MessageCodec {
    private let inner = MessageSerializer()

    public func encode(message: Message): Array<UInt8> {
        let e = (message as ReliableEnvelope).getOrThrow()
        let out = ArrayList<UInt8>()
        writeText(out, e.channelId)
        writeLong(out, e.seq)
        writeText(out, e.replyAddress)
        writeText(out, e.senderInfo)
        let body = inner.serialize(e.payload)
        writeLong(out, body.size)
        out.add(all: body)
        out.toArray()
    }

    public func decode(payload: Array<UInt8>): Message {
        let r = ByteReader(payload)
        let channelId = r.text()
        let seq = r.long()
        let replyAddress = r.text()
        let senderInfo = r.text()
        let n = r.long()
        let body = r.bytes(n)
        ReliableEnvelope(channelId, seq, replyAddress, senderInfo, inner.deserialize(body))
    }

    private func writeText(out: ArrayList<UInt8>, s: String): Unit {
        let b = s.toArray()
        writeLong(out, b.size)
        out.add(all: b)
    }

    private func writeLong(out: ArrayList<UInt8>, v: Int64): Unit {
        var i = 56
        while (i >= 0) {
            out.add(UInt8((v >> i) & 0xFF))
            i -= 8
        }
    }
}

class ByteReader {
    private let data: Array<UInt8>
    private var pos: Int64 = 0

    init(data: Array<UInt8>) {
        this.data = data
    }

    func long(): Int64 {
        if (pos + 8 > data.size) {
            throw DeserializationException("可靠投递信封数据不完整")
        }
        var v: Int64 = 0
        for (_ in 0..8) {
            v = (v << 8) | Int64(data[pos])
            pos++
        }
        v
    }

    func bytes(n: Int64): Array<UInt8> {
        if (n < 0 || pos + n > data.size) {
            throw DeserializationException("可靠投递信封数据不完整")
        }
        let b = data[pos..(pos + n)].clone()
        pos += n
        b
    }

    func text(): String {
        String.fromUtf8(bytes(long()))
    }
}

/** 无法判断终止的回复入口（AskInbox 等）空闲多久后注销 */
public let REPLY_ENTRY_IDLE_TTL_MS: Int64 = 10 * 60 * 1000
/** 回复入口的清扫间隔 */
let REPLY_SWEEP_INTERVAL: Duration = Duration.second

/**
 * 回复入口（N7、v1 B6）：本地 Actor 作为远程消息的发送方时登记，对端 reply 按名称送回。
 * 名称带节点启动标识与实例序号（"$ref<路径>#uid-n"）：隔离同址重启后的旧回复；
 * 同一路径上重建的 Actor 是新实例、换新名称，
 * 发给旧实例的迟到回复找不到入口、计为不可投递，而不是投给已死的旧 Cell 或串到新实例。
 */
class ReplyEntry {
    let ref: ActorRef
    let name: String
    // 路径索引的键（含系统名，同进程多个系统共用一个远程管理器时不冲突）
    let key: String
    // 能否判断终止：AskInbox 这类收件箱没有生命周期，只能按空闲时长回收
    let observable: Bool
    let lastUsed: AtomicInt64

    init(ref: ActorRef, name: String, key: String, observable: Bool, now: Int64) {
        this.ref = ref
        this.name = name
        this.key = key
        this.observable = observable
        this.lastUsed = AtomicInt64(now)
    }

    func expired(now: Int64): Bool {
        if (observable) {
            ref.isTerminated()
        } else {
            now - lastUsed.load() > REPLY_ENTRY_IDLE_TTL_MS
        }
    }
}

/** 本地 Cell、Promise 引用等都能报告终止；AskInbox 没有生命周期（用户随时可能再 get） */
func hasObservableLifecycle(ref: ActorRef): Bool {
    match (ref) {
        case _: AskInbox => false
        case _ => true
    }
}

/** 发送端通道中尚未确认的消息 */
class PendingMessage {
    // 对端重启后在新通道里重新编号
    var seq: Int64
    let message: Message
    let senderInfo: String
    var lastSent: MonoTime
    // 入队时刻：判断是否超过 giveUpAfter（重新编号不重置）
    let enqueued: MonoTime
    // 是否可能已有帧写上网络（发送成功或写出阶段失败）。从未写出过的队尾消息编码失败时可以收回序号，
    // 写出过的不行：接收端可能已按这个序号收下，复用序号会让下一条被当成重复丢掉
    let mayBeOnWire = AtomicBool(false)

    init(seq: Int64, message: Message, senderInfo: String, lastSent: MonoTime) {
        this.seq = seq
        this.message = message
        this.senderInfo = senderInfo
        this.lastSent = lastSent
        this.enqueued = lastSent
    }
}

class OutChannel {
    // 对端重启后换成新一代 ID
    var id: String
    let address: NetworkAddress
    let target: String
    var nextSeq: Int64 = 1
    let unacked = ArrayList<PendingMessage>()
    // 最近一次 ACK 中对端的启动标识
    var peerUid: Option<UInt64> = None<UInt64>

    init(id: String, address: NetworkAddress, target: String) {
        this.id = id
        this.address = address
        this.target = target
    }
}

/** 把通道 ID 拆成 (发送端前缀, 代数)；不是 "前缀#代数" 形式时返回 None */
func splitChannelId(id: String): Option<(String, Int64)> {
    match (id.lastIndexOf("#")) {
        case Some(i) =>
            match (Int64.tryParse(id[(i + 1)..])) {
                case Some(g) => Some((id[0..i], g))
                case None => None<(String, Int64)>
            }
        case None => None<(String, Int64)>
    }
}

/**
 * 从通道前缀解析出 (发送端地址, 发送端启动标识)。
 * 前缀形如 "地址/目标/启动标识"：地址段不含 '/', 启动标识是最后一段。
 * 不是这个形式（例如测试替身用的 "source"）时返回 None
 */
func parseChannelPrefix(prefix: String): Option<(String, UInt64)> {
    let parts = prefix.split("/")
    if (parts.size < 3) {
        return None<(String, UInt64)>
    }
    let uid = match (UInt64.tryParse(parts[parts.size - 1])) {
        case Some(u) => u
        case None => return None<(String, UInt64)>
    }
    Some((parts[0], uid))
}

class InChannel {
    var expected: Int64 = 1
    let buffer = HashMap<Int64, ReliableEnvelope>()
    var duplicates: Int64 = 0
}

/** 被监视节点的状态 */
class WatchedNode {
    let address: NetworkAddress
    let detector: PhiAccrualFailureDetector

    init(address: NetworkAddress, detector: PhiAccrualFailureDetector) {
        this.address = address
        this.detector = detector
    }
}

/** 监视已暴露 Actor 的本地 Actor（远程 watch 的目标端） */
class WatchExposed <: Message {
    let ref: ActorRef

    init(ref: ActorRef) {
        this.ref = ref
    }

    public func messageType(): String {
        "WatchExposed"
    }
}

class RemoteDeathWatcher <: Actor {
    private let core: RemotingCore

    init(core: RemotingCore) {
        this.core = core
    }

    public prop name: String {
        get() { "remote-death-watcher" }
    }

    public prop description: String {
        get() { "远程死亡监视（目标端）" }
    }

    public func receive(message: Message, context: ActorContext): MessageResult {
        match (message) {
            case w: WatchExposed =>
                context.watch(w.ref)
                MessageResult.Handled
            case t: Terminated =>
                core.onExposedActorTerminated(t.actor)
                MessageResult.Handled
            case _ => MessageResult.Unhandled
        }
    }
}

/** 握手允许的时钟偏差（配置了共享密钥时校验时间戳，限制截获的握手被重放的窗口） */
let HANDSHAKE_CLOCK_SKEW_MILLIS: Int64 = 5 * 60 * 1000
const HELLO_KIND: String = "HELLO"
const HELLO_ACK_KIND: String = "HELLO-ACK"
const HANDSHAKE_VERSION: String = "1"

func wallMillis(): Int64 {
    DateTime.now().toUnixTimeStamp().toMilliseconds()
}

/**
 * 远程层的连接握手（E7′，对标 Akka Artery 的 handshake + 早期 remoting 的 secure-cookie）：
 *   连接方 → HELLO|1|自己的地址|uid|时间戳|目标地址|mac
 *   接受方 ← HELLO-ACK|1|自己的地址|uid|时间戳|HELLO 的 mac|mac
 * mac = HMAC-SHA256(共享密钥, 之前的全部字段)；没有密钥时为 "-"、不校验。
 * ACK 回显 HELLO 的 mac，把应答绑定到本次握手（旧的 ACK 不能重放）。
 * 双方据此得知对端的启动标识：同一地址出现新 uid 即对端重启，旧 uid 被隔离。
 * 已知局限：没有 TLS，能截获流量的攻击者可在时间窗内重放 HELLO（TLS 归 E65）
 */
class RemoteHandshake <: TransportHandshake {
    private let core: RemotingCore

    init(core: RemotingCore) {
        this.core = core
    }

    public func hello(peer: NetworkAddress): Array<UInt8> {
        // 能力扩展追加在目标地址字段末尾（DA6，格式与兼容性见 wire_negotiation.cj）
        let body = "${HELLO_KIND}|${HANDSHAKE_VERSION}|${core.selfAddressText()}|${core.selfUid()}|${wallMillis()}|${peer.toString()}${core.wireHandshakeExtension()}"
        let mac = core.macOf(body)
        core.rememberHello(peer.toString(), mac)
        "${body}|${mac}".toArray()
    }

    public func accept(hello: Array<UInt8>): Option<(Array<UInt8>, String)> {
        let parts = String.fromUtf8(hello).split("|")
        if (parts.size != 7 || parts[0] != HELLO_KIND || parts[1] != HANDSHAKE_VERSION) {
            return core.rejectHandshake("非法的握手帧")
        }
        let (addr, uidText, tsText, mac) = (parts[2], parts[3], parts[4], parts[6])
        let uid = match (UInt64.tryParse(uidText)) {
            case Some(u) => u
            case None => return core.rejectHandshake("握手中的启动标识非法")
        }
        let body = "${parts[0]}|${parts[1]}|${addr}|${uidText}|${tsText}|${parts[5]}"
        if (!core.verifyMac(body, mac, tsText)) {
            return core.rejectHandshake("来自 ${addr} 的握手鉴权失败")
        }
        // 鉴权之后再看协议版本：未鉴权的帧不值得记录版本拒绝原因
        let wire = core.parseWireField(parts[5])
        if (let Some(reason) <- core.wireRejection(addr, wire)) {
            return core.rejectHandshake(reason)
        }
        if (!core.admitPeer(addr, uid, inbound: true)) {
            return core.rejectHandshake("${addr}#${uid} 已被隔离或对端状态容量已满")
        }
        core.recordPeerWire(addr, uid, wire)
        // 只对宣告了能力的连接方回带扩展的 ACK：旧连接方在有密钥时逐字比较回显的 mac
        let echoed = if (wire.advertised.isSome()) { "${mac}${core.wireHandshakeExtension()}" } else { mac }
        let reply = "${HELLO_ACK_KIND}|${HANDSHAKE_VERSION}|${core.selfAddressText()}|${core.selfUid()}|${wallMillis()}|${echoed}"
        Some(("${reply}|${core.macOf(reply)}".toArray(), quarantineKey(addr, uid)))
    }

    public func confirm(peer: NetworkAddress, reply: Array<UInt8>): Bool {
        let parts = String.fromUtf8(reply).split("|")
        if (parts.size != 7 || parts[0] != HELLO_ACK_KIND || parts[1] != HANDSHAKE_VERSION) {
            core.rejectHandshake("${peer.toString()} 的握手应答非法") |> ignoreRejected
            return false
        }
        let uid = match (UInt64.tryParse(parts[3])) {
            case Some(u) => u
            case None => return false
        }
        let body = "${parts[0]}|${parts[1]}|${parts[2]}|${parts[3]}|${parts[4]}|${parts[5]}"
        let wire = core.parseWireField(parts[5])
        if (!core.verifyMac(body, parts[6], parts[4]) || !core.helloMatches(peer.toString(), wire.base)) {
            core.rejectHandshake("${peer.toString()} 的握手应答鉴权失败") |> ignoreRejected
            return false
        }
        if (let Some(reason) <- core.wireRejection(peer.toString(), wire)) {
            core.rejectHandshake(reason) |> ignoreRejected
            return false
        }
        if (!core.admitPeer(peer.toString(), uid)) {
            core.rejectHandshake("${peer.toString()}#${uid} 已被隔离或对端状态容量已满") |> ignoreRejected
            return false
        }
        core.recordPeerWire(peer.toString(), uid, wire)
        true
    }
}

func ignoreRejected(_: Option<(Array<UInt8>, String)>): Unit {}

func ignoreCount(_: Int64): Unit {}

func ignoreBool(_: Bool): Unit {}

func ignoreReason(_: Option<String>): Unit {}

func ignoreSendResult(_: ReliableSendResult): Unit {}

func quarantineKey(addr: String, uid: UInt64): String {
    "${addr}#${uid}"
}

/**
 * 远程层的状态与后台任务（每个 SimpleRemoteManager 一个）
 */
public class RemotingCore {
    let sender: SimpleRemoteSender
    let receiver: SimpleRemoteReceiver
    private var managerValue: Option<SimpleRemoteManager> = None<SimpleRemoteManager>
    private var settings: RemotingSettings = RemotingSettings.defaults()
    private let lock = Mutex()
    private let running = AtomicBool(false)
    private let incarnation: UInt64
    private let askSeq = AtomicInt64(0)
    private let pendingAsks = HashMap<String, TypedPromise<Message>>()
    private let pendingTypedAsks = HashMap<String, PromiseActorRef>()

    // 已暴露的 Actor：名称 -> 引用
    private let exposed = HashMap<String, ActorRef>()
    // 作为发送方登记的本地回复入口（E12′）：路径 -> 当前实例的入口；入口名称 -> 入口
    private let replyByKey = HashMap<String, ReplyEntry>()
    private let replyByName = HashMap<String, ReplyEntry>()
    private let replySeq = AtomicInt64(0)
    let replyEntriesReleased = AtomicInt64(0)

    // 远程 watch（监视方）："地址|名称" -> 本地监视者
    private let remoteWatchers = HashMap<String, ArrayList<ActorRef>>()
    private let watchedNodes = HashMap<String, WatchedNode>()
    // 远程 watch（目标端）：名称 -> 订阅的节点地址
    private let subscribers = HashMap<String, HashSet<String>>()
    private var deathWatcher: Option<ActorRef> = None<ActorRef>

    // 可靠投递
    private let outChannels = HashMap<String, OutChannel>()
    private let inChannels = HashMap<String, InChannel>()
    // 接收端：发送端前缀 -> (最新代数, 通道 ID)，用于回收旧一代通道
    private let inLatestGen = HashMap<String, (Int64, String)>()
    private let pendingAcks = HashMap<String, (String, Int64)>()
    private let channelGen = AtomicInt64(0)
    // 全节点消息量：所有出站通道的未确认消息合计、所有入站通道的乱序缓冲合计。
    // 每通道上限只约束单通道；通道数多时总量仍会失控，必须另有节点级计数
    private let totalUnacked = AtomicInt64(0)
    private let totalInboundBuffered = AtomicInt64(0)

    // 统计
    let resent = AtomicInt64(0)
    let duplicatesDropped = AtomicInt64(0)
    let unreachableEvents = AtomicInt64(0)
    let outboundChannelRejected = AtomicInt64(0)
    let inboundChannelRejected = AtomicInt64(0)
    let overflowDropped = AtomicInt64(0)
    let gaveUp = AtomicInt64(0)
    let peerRestarts = AtomicInt64(0)
    let handshakesRejected = AtomicInt64(0)
    // 节点级预算满额而丢弃的消息数
    let nodeBudgetDropped = AtomicInt64(0)
    // 因对端启动标识已被隔离而拒绝的旧代信封数
    let staleGenerationRejected = AtomicInt64(0)
    // 编码失败而放弃的可靠消息数（P0-3）
    let serializationFailed = AtomicInt64(0)

    // 身份与隔离（E7′）：地址 -> 最近一次握手 / 心跳 / ACK 得知的启动标识；被隔离的 "地址#uid"
    private let peerUids = HashMap<String, UInt64>()
    private let quarantined = HashSet<String>()
    // 有期限的隔离（P1-1）："地址#uid" -> 到期时刻。只有仅因心跳超时而隔离的实例在这里；
    // 任何其他原因再次隔离同一实例时移出（转为永久）。到期在下次查询时惰性解除
    private let timedQuarantine = HashMap<String, MonoTime>()
    let quarantinesLifted = AtomicInt64(0)
    // 隔离记录满额时无法安全遗忘任何 UID，关闭后续身份准入直到替换管理器实例。
    private var peerAdmissionClosed: Bool = false
    // 连接方：目标地址 -> 最近一次 HELLO 的 mac（校验 ACK 的回显）
    private let lastHelloMac = HashMap<String, String>()

    // 线协议能力协商（DA6，逻辑见 wire_negotiation.cj）：地址 -> 握手得知的对端画像（带 uid）。
    // 只在 admitPeer 成功后登记，键集合是 peerUids 的子集，受同一个 maxKnownPeers 约束
    var wireSettings: WireProtocolSettings = WireProtocolSettings.defaults()
    let peerWire = HashMap<String, PeerWireProfile>()
    let wireLock = Mutex()
    let wireIncompatibleSent = AtomicInt64(0)
    let wireProtocolRejected = AtomicInt64(0)
    var wireListener: Option<(WireIncompatibleEvent) -> Unit> = None<(WireIncompatibleEvent) -> Unit>
    // 可靠消息放弃监听（G1-13）：编码失败、通道/预算满额被拒的消息经此交给集成层（默认无监听，转发到系统死信）
    private let droppedListeners = ArrayList<(DroppedMessageEvent) -> Unit>()
    // P1-17：未注册监听时至少让丢失可见（限速 WARN）。独立使用远程模块不再只能靠计数器发现丢消息
    private let droppedWarn = LogRateLimiter(10, Duration.minute)
    // F5：GoAway 收发与超限帧计数；lastGoAway 供诊断与测试断言原因
    let goAwaySent = AtomicInt64(0)
    let goAwayReceived = AtomicInt64(0)
    var lastGoAwayValue: Option<GoAwayInfo> = None<GoAwayInfo>

    init(sender: SimpleRemoteSender, receiver: SimpleRemoteReceiver) {
        this.sender = sender
        this.receiver = receiver
        this.incarnation = Random().nextUInt64()
        MessageCodecRegistry.register("cactor.ReliableEnvelope", ReliableEnvelopeCodec())
        registerWireCodecs()
    }

    func attach(manager: SimpleRemoteManager): Unit {
        managerValue = Some(manager)
        let me = this
        receiver.setInterceptor({ nm => me.intercept(nm) })
        receiver.setOversizeHandler({ size, source => me.onOversizeFrame(size, source) })
        receiver.setMaxInboundFrame(wireSettings.maxFrameBytes)
        sender.setWireGate(WireGate({ a => me.wireCapabilitiesOf(a) }, { a => me.wireTypeTableOf(a) },
            { a => me.wireMaxFrameOf(a) }, { a, t, m, e => me.onWireIncompatible(a, t, m, e) }))
        receiver.registerHandler(SYS_NAME, { m: Message, _: Option<String> => me.onSystemMessage(m) })
    }

    private func manager(): SimpleRemoteManager {
        managerValue.getOrThrow()
    }

    func currentSettings(): RemotingSettings {
        settings
    }

    func configure(s: RemotingSettings): Unit {
        synchronized(lock) {
            // 缩容不能靠删除序号/去重状态完成，必须在覆盖旧设置前拒绝。
            if (outChannels.size > s.maxOutboundReliableChannels || inChannels.size > s.maxInboundReliableChannels) {
                throw IllegalArgumentException("可靠通道预算不能低于已保留的通道数量")
            }
            if (peerUids.size > s.maxKnownPeers || lastHelloMac.size > s.maxKnownPeers ||
                quarantined.size > s.maxKnownPeers) {
                throw IllegalArgumentException("对端预算不能低于已保留的身份或握手挑战数量")
            }
            settings = s
        }
    }

    private func localAddress(): NetworkAddress {
        sender.getLocalAddress()
    }

    // ---------------- 身份、鉴权与隔离（E7′） ----------------

    func handshake(): TransportHandshake {
        RemoteHandshake(this)
    }

    func selfAddressText(): String {
        localAddress().toString()
    }

    func selfUid(): UInt64 {
        incarnation
    }

    /** 共享密钥的 HMAC（十六进制）；没有密钥时为 "-" */
    func macOf(body: String): String {
        match (settings.secureCookie) {
            case Some(c) => toHex(hmacSha256(c.toArray(), body.toArray()))
            case None => "-"
        }
    }

    /** 没有密钥时一律通过；有密钥时校验 mac（常量时间比较）与时间戳窗口 */
    func verifyMac(body: String, mac: String, tsText: String): Bool {
        match (settings.secureCookie) {
            case None => true
            case Some(c) =>
                let expected = hmacSha256(c.toArray(), body.toArray())
                let macOk = match (fromHex(mac)) {
                    case Some(m) => constantTimeEquals(m, expected)
                    case None => false
                }
                let tsOk = match (Int64.tryParse(tsText)) {
                    case Some(ts) => abs(wallMillis() - ts) <= HANDSHAKE_CLOCK_SKEW_MILLIS
                    case None => false
                }
                macOk && tsOk
        }
    }

    func rememberHello(peer: String, mac: String): Unit {
        synchronized(lock) {
            if (!lastHelloMac.contains(peer) && lastHelloMac.size >= settings.maxKnownPeers) {
                throw RemotePeerCapacityException(settings.maxKnownPeers)
            }
            lastHelloMac[peer] = mac
        }
    }

    func helloMatches(peer: String, echoed: String): Bool {
        if (settings.secureCookie.isNone()) {
            return true
        }
        synchronized(lock) {
            match (lastHelloMac.get(peer)) {
                // 常量时间比较：避免按字节提前返回泄露 MAC 前缀（P1-15，与 :1001 的签名比较一致）
                case Some(m) => constantTimeEquals(m.toArray(), echoed.toArray())
                case None => false
            }
        }
    }

    func rejectHandshake(reason: String): Option<(Array<UInt8>, String)> {
        handshakesRejected.fetchAdd(1)
        overflowLog.tryLog({ text => log_remoting.warn(text) }, { => "拒绝握手：${sanitizeLogText(reason)}" })
        None<(Array<UInt8>, String)>
    }

    /**
     * 握手 / 心跳 / ACK 得知对端身份：被隔离的 uid 拒绝；同一地址出现新 uid 说明对端重启——
     * 隔离旧 uid、断开它残留的入站连接、向监视者投递 Terminated（旧实例上的 Actor 都已不在）。
     *
     * inbound：新实例是从入站握手得知的。此时本节点发往该地址的出站关联还属于旧实例，
     * 旧进程退出后它多半正处于重连退避（最长 5 s），新实例的应答（例如集群 JOIN 的回复）要等退避结束才发得出去；
     * 这里重建出站关联，让发往新实例的消息立即重连（同 Akka：新实例出现时旧关联被隔离、换新关联）。
     * 出站握手（confirm）得知时不重建：那条关联本身就刚连上新实例
     */
    func admitPeer(addr: String, uid: UInt64): Bool {
        admitPeer(addr, uid, inbound: false)
    }

    func admitPeer(addr: String, uid: UInt64, inbound!: Bool): Bool {
        let (admitted, previous) = synchronized(lock) {
            if (peerAdmissionClosed || quarantinedNowLocked(quarantineKey(addr, uid))) {
                (false, None<UInt64>)
            } else {
                match (peerUids.get(addr)) {
                    case Some(old) where old != uid =>
                        if (!quarantined.contains(quarantineKey(addr, old)) && quarantined.size >= settings.maxKnownPeers) {
                            (false, None<UInt64>)
                        } else {
                            // 对端重启：旧实例永远不会回来，即使此前是有期限的隔离也转为永久
                            quarantined.add(quarantineKey(addr, old))
                            timedQuarantine.remove(quarantineKey(addr, old))
                            peerUids[addr] = uid
                            (true, Some(old))
                        }
                    case Some(_) => (true, None<UInt64>)
                    case None =>
                        if (peerUids.size >= settings.maxKnownPeers) {
                            (false, None<UInt64>)
                        } else {
                            peerUids[addr] = uid
                            (true, None<UInt64>)
                        }
                }
            }
        }
        if (let Some(old) <- previous) {
            peerRestarts.fetchAdd(1)
            log_remoting.warn("远程节点 ${addr} 已重启（启动标识 ${old} → ${uid}），隔离旧实例并向监视者投递 Terminated")
            let t = manager().transportInternal()
            t.closeInboundFrom(quarantineKey(addr, old)) |> ignoreCount
            if (inbound) {
                try {
                    t.resetOutbound(NetworkAddress.parse(addr))
                } catch (_: Exception) {
                    ()
                }
            }
            // 旧实例的入站通道与乱序缓冲可以安全回收：旧启动标识已隔离、当前标识已知，
            // 旧实例的在途信封会被拒，不会再被投一次。隔离记录本身保留
            reclaimInboundOf(addr) |> ignoreCount
            terminateWatchersOf(addr)
        }
        admitted
    }

    /**
     * 隔离对端的当前实例（对标 Akka quarantine）：该 uid 连不进来、已有入站连接断开、
     * 出站连接重建时握手被拒；发往它的未确认可靠消息丢弃；监视者收到 Terminated。
     *
     * liftAfter 为 None（默认）时不可撤回：被隔离的节点必须重启（换新 uid）才能重新通信。
     * 只有心跳超时会传入时长（RemotingSettings.heartbeatQuarantineFor），到期后同一 uid 可以重新握手；
     * 已是永久隔离的实例不会被降级为有期限
     */
    func quarantineAddress(addrText: String, reason: String): Unit {
        quarantineAddress(addrText, reason, None<Duration>)
    }

    func quarantineAddress(addrText: String, reason: String, liftAfter: Option<Duration>): Unit {
        let uid = synchronized(lock) {
            let u = peerUids.get(addrText)
            if (let Some(x) <- u) {
                match (liftAfter) {
                    case Some(d) => quarantineTimedLocked(quarantineKey(addrText, x), d)
                    case None => quarantineLocked(quarantineKey(addrText, x))
                }
            }
            u
        }
        let dropped = dropChannelsTo(addrText)
        let span = match (liftAfter) {
            case Some(d) => "，${d} 后允许同一实例重新握手"
            case None => ""
        }
        log_remoting.warn("隔离远程节点 ${addrText}${match (uid) { case Some(u) => "#${u}" case None => "（启动标识未知）" }}：${sanitizeLogText(reason)}；丢弃 ${dropped} 条未确认消息${span}")
        let t = manager().transportInternal()
        if (let Some(u) <- uid) {
            t.closeInboundFrom(quarantineKey(addrText, u)) |> ignoreCount
        }
        try {
            t.resetOutbound(NetworkAddress.parse(addrText))
        } catch (_: Exception) {
            ()
        }
        terminateWatchersOf(addrText)
    }

    /**
     * 隔离指定实例（"地址#uid"，E12′：集群移除被 down 的成员时调用，对标 Akka 隔离被移除成员的 UID）。
     * 该地址当前已知的就是这个实例时做完整隔离（断开连接、丢弃通道、通知监视者）；
     * 地址上已换成新实例时只记下旧实例，不影响新实例。重复调用不重复处理
     */
    func quarantineInstance(addrText: String, uid: UInt64, reason: String): Unit {
        let (already, current) = synchronized(lock) {
            let k = quarantineKey(addrText, uid)
            let a = quarantined.contains(k)
            quarantineLocked(k)
            (a, peerUids.get(addrText))
        }
        if (already) {
            return
        }
        match (current) {
            case Some(u) where u == uid => quarantineAddress(addrText, reason)
            case _ => log_remoting.info("隔离 ${quarantineKey(addrText, uid)}（${sanitizeLogText(reason)}）：该地址当前不是这个实例，只阻止它再连入")
        }
    }

    func isQuarantined(addrText: String): Bool {
        synchronized(lock) {
            match (peerUids.get(addrText)) {
                case Some(u) => quarantinedNowLocked(quarantineKey(addrText, u))
                case None => false
            }
        }
    }

    /** 仅在持有 lock 时调用；满额后整体拒绝身份准入，不能遗忘旧隔离换取容量。 */
    private func quarantineLocked(k: String): Unit {
        // 任何非心跳原因的隔离都是永久的：已有的期限一并取消
        timedQuarantine.remove(k)
        if (quarantined.contains(k)) {
            return
        }
        if (quarantined.size >= settings.maxKnownPeers) {
            peerAdmissionClosed = true
        } else {
            quarantined.add(k)
        }
    }

    /** 仅在持有 lock 时调用：有期限的隔离。已是永久隔离的不降级；已是有期限的刷新到期时刻 */
    private func quarantineTimedLocked(k: String, d: Duration): Unit {
        if (quarantined.contains(k)) {
            if (timedQuarantine.contains(k)) {
                timedQuarantine[k] = MonoTime.now() + d
            }
            return
        }
        if (quarantined.size >= settings.maxKnownPeers) {
            peerAdmissionClosed = true
        } else {
            quarantined.add(k)
            timedQuarantine[k] = MonoTime.now() + d
        }
    }

    /**
     * 仅在持有 lock 时调用：该实例此刻是否处于隔离中。有期限的隔离到期时在这里解除（惰性，无后台任务）：
     * 解除只删隔离记录，入站去重水位保留，旧连接上的迟到信封仍按序号去重
     */
    private func quarantinedNowLocked(k: String): Bool {
        if (!quarantined.contains(k)) {
            return false
        }
        match (timedQuarantine.get(k)) {
            case Some(until) where MonoTime.now() >= until =>
                timedQuarantine.remove(k)
                quarantined.remove(k)
                quarantinesLifted.fetchAdd(1)
                log_remoting.info("心跳超时引起的隔离 ${k} 已到期，允许该实例重新握手")
                false
            case _ => true
        }
    }

    func currentPeerUid(addrText: String): Option<UInt64> {
        synchronized(lock) { peerUids.get(addrText) }
    }

    func isPeerAdmissionClosed(): Bool {
        synchronized(lock) { peerAdmissionClosed }
    }

    func quarantinedCount(): Int64 {
        synchronized(lock) { quarantined.size }
    }

    /** 丢弃发往该地址的全部可靠通道，返回丢弃的未确认消息数 */
    private func dropChannelsTo(addrText: String): Int64 {
        synchronized(lock) {
            var n: Int64 = 0
            let keys = ArrayList<String>()
            for ((k, c) in outChannels) {
                if (c.address.toString() == addrText) {
                    n += c.unacked.size
                    keys.add(k)
                }
            }
            for (k in keys) {
                outChannels.remove(k)
            }
            // 通道连同未确认消息一起丢弃：节点级预算同步归还
            if (n > 0) {
                totalUnacked.fetchSub(n)
            }
            n
        }
    }

    // ---------------- 生命周期 ----------------

    func start(): Unit {
        if (!running.compareAndSwap(false, true)) {
            return
        }
        // P1-12：节点间认证默认关闭，且此前没有任何启动告警。这里显式提示，避免"以为开了认证"。
        if (settings.secureCookie.isNone() && settings.transportSecurity.isNone()) {
            log_remoting.warn("远程节点认证未配置（无共享密钥 secureCookie、无 TransportSecurity/TLS）：" +
                "任何能连上本端口的客户端都可完成 \$sys 握手并向已暴露的 Actor 投递消息。生产环境务必配置其一。")
        }
        spawn {
            reliableLoop()
        }
        spawn {
            heartbeatLoop()
        }
    }

    func stop(): Unit {
        let pending = ArrayList<TypedPromise<Message>>()
        let typed = ArrayList<PromiseActorRef>()
        synchronized(lock) {
            running.store(false)
            for ((name, promise) in pendingAsks) {
                receiver.unregisterHandler(name)
                pending.add(promise)
            }
            for ((name, reply) in pendingTypedAsks) {
                receiver.unregisterHandler(name)
                typed.add(reply)
            }
            pendingAsks.clear()
            pendingTypedAsks.clear()
        }
        // 完成 Promise 会调用应用回调，必须在锁外，且所有入口先释放。
        for (promise in pending) {
            promise.tryFailure(IllegalStateException("远程管理器已停止"))
        }
        for (reply in typed) {
            reply.fail(IllegalStateException("远程管理器已停止"))
        }
    }

    // ---------------- 暴露与发送方 ----------------

    func expose(name: String, ref: ActorRef): Unit {
        if (name.contains("|")) {
            throw IllegalArgumentException("暴露的名称不能包含 '|': ${name}")
        }
        synchronized(lock) {
            exposed[name] = ref
        }
        let me = this
        receiver.registerHandler(name, { m: Message, from: Option<String> => me.deliverLocal(ref, m, from) })
    }

    func unexpose(name: String): Unit {
        synchronized(lock) {
            exposed.remove(name)
        }
        receiver.unregisterHandler(name)
    }

    /** 投递给本地 Actor：远程发送方转换为 RemoteActorRef，使 reply 经网络送回 */
    func deliverLocal(ref: ActorRef, message: Message, from: Option<String>): Unit {
        // 帧里带了 traceparent 就随消息一起进邮箱，ActorCell 会在 receive 期间建立 MDC 作用域
        let delivered = match (RECEIVED_TRACE.get()) {
            case Some(tp) => TracedMessage(message, tp)
            case None => message
        }
        match (from) {
            case Some(f) =>
                match (parseRemoteSender(f)) {
                    case Some((addr, name)) => ref.tell(delivered, RemoteActorRef(manager(), addr, name))
                    case None => ref.tell(delivered, from)
                }
            case None => ref.tell(delivered)
        }
    }

    /**
     * 发送方的远程表示；本地 Actor 登记一个回复入口（E12′：按 Actor 生命周期注册与注销）。
     * - 同一路径已有入口且其 Actor 仍存活：沿用（刷新空闲时间）；
     * - 入口的 Actor 已终止（例如分片实体钝化后在同一路径重建）：换新实例的入口并注销旧入口——
     *   此前入口永远绑定第一次登记的引用，重建后的回复全投给已死的旧 Cell（N7）；
     * - 已终止 Actor 的入口由可靠投递线程每秒清扫注销（此前永不删除，v1 B6）。
     * 处理器的登记与注销在同一把锁内完成：另一个线程拿到名称时处理器一定已就位
     */
    public func senderInfoFor(ref: ActorRef): String {
        match (ref) {
            case r: RemoteActorRef => encodeRemoteSender(r.getTargetAddress(), r.getActorName())
            case _ =>
                let key = ref.path.toString()
                let now = monotonicMillis()
                let me = this
                let name = synchronized(lock) {
                    match (replyByKey.get(key)) {
                        case Some(e) where !e.ref.isTerminated() =>
                            e.lastUsed.store(now)
                            e.name
                        case old =>
                            let e = ReplyEntry(ref, "$ref${ref.path.getPath()}#${incarnation}-${replySeq.fetchAdd(1) + 1}", key,
                                hasObservableLifecycle(ref), now)
                            if (let Some(o) <- old) {
                                replyByName.remove(o.name)
                                receiver.unregisterHandler(o.name)
                                replyEntriesReleased.fetchAdd(1)
                            }
                            replyByKey[key] = e
                            replyByName[e.name] = e
                            receiver.registerHandler(e.name, { m: Message, from: Option<String> => me.deliverReply(e, m, from) })
                            e.name
                    }
                }
                encodeRemoteSender(localAddress(), name)
        }
    }

    private func deliverReply(e: ReplyEntry, m: Message, from: Option<String>): Unit {
        e.lastUsed.store(monotonicMillis())
        deliverLocal(e.ref, m, from)
    }

    /** 注销已终止 Actor（或空闲超时的收件箱）的回复入口，返回注销数 */
    func sweepReplyEntries(): Int64 {
        let now = monotonicMillis()
        let n = synchronized(lock) {
            let dead = ArrayList<ReplyEntry>()
            for ((_, e) in replyByName) {
                if (e.expired(now)) {
                    dead.add(e)
                }
            }
            for (e in dead) {
                replyByName.remove(e.name)
                receiver.unregisterHandler(e.name)
                // 路径索引仍指向这一条时才删除（可能已被新实例的入口替换）
                if (let Some(cur) <- replyByKey.get(e.key)) {
                    if (refEq(cur, e)) {
                        replyByKey.remove(e.key)
                    }
                }
            }
            dead.size
        }
        replyEntriesReleased.fetchAdd(n)
        n
    }

    func replyEntryCount(): Int64 {
        synchronized(lock) {
            replyByName.size + pendingTypedAsks.size
        }
    }

    // ---------------- 远程 ask ----------------

    /** 经典远程 ask 的在途数量，不含 TypedAsk 的发送方回复入口 */
    func pendingAskCount(): Int64 {
        synchronized(lock) { pendingAsks.size }
    }

    func pendingTypedAskCount(): Int64 {
        synchronized(lock) { pendingTypedAsks.size }
    }

    /** 类型化 ask 的专用临时入口；终态即时注销，不等待周期清扫。 */
    func sendTypedAsk(target: RemoteActorRef, message: Message, reply: PromiseActorRef): Unit {
        let name = "$typedask-${incarnation}-${askSeq.fetchAdd(1) + 1}"
        synchronized(lock) {
            if (reply.isTerminated()) { return }
            if (!running.load()) { throw IllegalStateException("远程管理器未运行") }
            if (pendingAsks.size + pendingTypedAsks.size >= settings.maxPendingAsks) {
                throw RemoteAskCapacityException(settings.maxPendingAsks)
            }
            pendingTypedAsks[name] = reply
            receiver.registerHandler(name, { m: Message, _: Option<String> => reply.tell(m) })
        }
        reply.onComplete({ =>
            synchronized(lock) {
                pendingTypedAsks.remove(name)
                receiver.unregisterHandler(name)
            }
        })
        // 取消/停止可能先于回调登记；立即回收之后不再发送。
        if (!reply.isTerminated()) {
            try {
                sender.sendMessage(target.getTargetAddress(), target.getActorName(), message,
                    Some(encodeRemoteSender(localAddress(), name)))
            } catch (e: Exception) {
                reply.fail(e)
            }
        }
    }

    /** 向远程 Actor 发送请求；所有终态统一回收入口，停机立即失败 */
    public func ask(target: RemoteActorRef, message: Message, timeout: Duration): TypedPromise<Message> {
        if (timeout <= Duration.Zero) {
            throw IllegalArgumentException("远程 ask timeout 必须为正数")
        }
        let promise = TypedPromise<Message>()
        let name = "$ask-${incarnation}-${askSeq.fetchAdd(1) + 1}"
        let rcv = receiver
        let rejection: Option<Exception> = synchronized(lock) {
            if (!running.load()) {
                Some<Exception>(IllegalStateException("远程管理器未运行"))
            } else if (pendingAsks.size + pendingTypedAsks.size >= settings.maxPendingAsks) {
                Some<Exception>(RemoteAskCapacityException(settings.maxPendingAsks))
            } else {
                pendingAsks[name] = promise
                rcv.registerHandler(name, { m: Message, _: Option<String> =>
                    promise.trySuccess(m)
                    ()
                })
                None<Exception>
            }
        }
        if (let Some(e) <- rejection) {
            promise.tryFailure(e)
            return promise
        }
        promise.onComplete({ _ =>
            synchronized(lock) {
                pendingAsks.remove(name)
                rcv.unregisterHandler(name)
            }
        })
        if (promise.isCompleted()) { return promise }
        let targetText = "${target.getTargetAddress().toString()}/${target.getActorName()}"
        try {
            let timer = Timer.once(timeout, { =>
                promise.tryFailure(TypedAskTimeoutException("远程 ask ${targetText} 在 ${timeout} 内没有回复"))
                ()
            })
            // 即使 stop/回复先于回调登记完成，onComplete 也会立即取消计时器。
            promise.onComplete({ _ => timer.cancel() })
            if (!promise.isCompleted()) {
                sender.sendMessage(target.getTargetAddress(), target.getActorName(), message,
                    Some(encodeRemoteSender(localAddress(), name)))
            }
        } catch (e: Exception) {
            promise.tryFailure(e)
        }
        promise
    }

    // ---------------- 远程 watch ----------------

    /** 目标端：允许其他节点监视本节点暴露的 Actor（spawn 用于创建本地监视 Actor） */
    func enableRemoteWatch(spawnWatcher: (() -> Actor) -> ActorRef): Unit {
        let me = this
        let w = spawnWatcher({ => RemoteDeathWatcher(me) })
        synchronized(lock) {
            deathWatcher = Some(w)
        }
    }

    private static func key(address: String, name: String): String {
        "${address}|${name}"
    }

    /** 监视方：target 停止或其节点不可达时，watcher 收到 Terminated(target) */
    func watchRemote(target: RemoteActorRef, watcher: ActorRef): Unit {
        let addr = target.getTargetAddress()
        let k = key(addr.toString(), target.getActorName())
        let first = synchronized(lock) {
            let list = match (remoteWatchers.get(k)) {
                case Some(l) => l
                case None =>
                    let l = ArrayList<ActorRef>()
                    remoteWatchers[k] = l
                    l
            }
            let isFirst = list.isEmpty()
            list.add(watcher)
            if (!watchedNodes.contains(addr.toString())) {
                let d = PhiAccrualFailureDetector(settings.phiThreshold, 1000, Duration.millisecond * 50,
                    settings.acceptableHeartbeatPause, settings.heartbeatInterval, monotonicMillis)
                // 从开始监视时计时：一直收不到 PONG 也会判定不可达
                d.heartbeat()
                watchedNodes[addr.toString()] = WatchedNode(addr, d)
            }
            isFirst
        }
        if (first) {
            sendSysReliable(addr, "WATCH|${target.getActorName()}|${localAddress().toString()}")
        }
    }

    func unwatchRemote(target: RemoteActorRef, watcher: ActorRef): Unit {
        let addr = target.getTargetAddress()
        let k = key(addr.toString(), target.getActorName())
        let last = synchronized(lock) {
            match (remoteWatchers.get(k)) {
                case Some(list) =>
                    list.removeIf({ w => w.path.getPath() == watcher.path.getPath() })
                    if (list.isEmpty()) {
                        remoteWatchers.remove(k)
                        dropNodeIfUnused(addr.toString())
                        true
                    } else {
                        false
                    }
                case None => false
            }
        }
        if (last) {
            sendSysReliable(addr, "UNWATCH|${target.getActorName()}|${localAddress().toString()}")
        }
    }

    /** 调用方持有锁 */
    private func dropNodeIfUnused(addr: String): Unit {
        let prefix = addr + "|"
        for ((k, _) in remoteWatchers) {
            if (k.startsWith(prefix)) {
                return
            }
        }
        watchedNodes.remove(addr)
    }

    /** 目标端：暴露的 Actor 停止，通知订阅的节点 */
    func onExposedActorTerminated(ref: ActorRef): Unit {
        let path = ref.path.getPath()
        let notices = synchronized(lock) {
            let result = ArrayList<(String, String)>()
            let names = ArrayList<String>()
            for ((name, r) in exposed) {
                if (r.path.getPath() == path) {
                    names.add(name)
                }
            }
            for (name in names) {
                exposed.remove(name)
                if (let Some(subs) <- subscribers.remove(name)) {
                    for (s in subs) {
                        result.add((s, name))
                    }
                }
            }
            (names.toArray(), result.toArray())
        }
        for (name in notices[0]) {
            receiver.unregisterHandler(name)
        }
        for ((addr, name) in notices[1]) {
            sendSysReliableTo(addr, "DEATH|${name}|${localAddress().toString()}")
        }
    }

    /** 监视方：投递 Terminated 并清理 */
    private func deliverTerminated(addrText: String, name: String): Unit {
        let k = key(addrText, name)
        let ws = synchronized(lock) {
            let list = remoteWatchers.remove(k)
            dropNodeIfUnused(addrText)
            list
        }
        if (let Some(list) <- ws) {
            let ref = RemoteActorRef(manager(), NetworkAddress.parse(addrText), name)
            for (w in list) {
                w.tell(Terminated(ref))
            }
        }
    }

    // ---------------- 可靠投递 ----------------

    /** 调用方持有锁 */
    private func channelAddress(channelId: String): Option<String> {
        for ((_, c) in outChannels) {
            if (c.id == channelId) {
                return Some(c.address.toString())
            }
        }
        None<String>
    }

    /** 新一代通道 ID：代数在本节点内单调递增，接收端据此区分新旧通道 */
    private func newChannelId(target: String): String {
        "${localAddress().toString()}/${target}/${incarnation}#${channelGen.fetchAdd(1) + 1}"
    }

    /**
     * 可靠地发送到远程 Actor（按序、恰好一次；对端重启后未确认的消息在新通道重发，跨重启为至少一次）。
     * 新通道数量、通道未确认消息或节点级未确认总量达到上限时丢弃并计数；ACK 不清除序号状态。
     * 对端缺少所需线协议能力时抛 WireIncompatibleException（入队前拒绝，旧行为）；
     * 其余拒绝不抛异常，只计数并限速告警。需要感知拒绝的调用方用 offerReliable
     */
    func sendReliable(target: RemoteActorRef, message: Message, senderInfo: String): Unit {
        offerReliable(target, message, senderInfo, throwOnWireIncompatible: true) |> ignoreSendResult
    }

    /**
     * 可靠投递的准入与首发（P0-3 / P0-4）。返回 Accepted 才表示消息进了可靠通道、
     * "至少一次 / 恰好一次"的承诺从此成立；其余结果说明消息已被放弃，调用方可以退避、改道或报错。
     *
     * 编码失败（没注册编解码器、编解码器抛异常）与连接失败分开处理：
     * 连接失败留在未确认队列里由重发任务重试；编码失败重试也不会成功，立即放弃这一条，不占预算、不隔离对端
     */
    func offerReliable(target: RemoteActorRef, message: Message, senderInfo: String,
        throwOnWireIncompatible!: Bool = false): ReliableSendResult {
        let addr = target.getTargetAddress()
        // 对端读不了的消息不入队（DA6）：入队后只会被重发到放弃，期间看起来像"在途"
        try {
            sender.checkWire(addr, target.getActorName(), message)
        } catch (e: WireIncompatibleException) {
            if (throwOnWireIncompatible) {
                throw e
            }
            return ReliableSendResult.SerializationFailed(e.message)
        }
        let k = key(addr.toString(), target.getActorName())
        let limit = settings.maxUnacked
        let none = None<(OutChannel, PendingMessage, ReliableEnvelope)>
        let (queued, verdict) = synchronized(lock) {
            if (!outChannels.contains(k) && outChannels.size >= settings.maxOutboundReliableChannels) {
                outboundChannelRejected.fetchAdd(1)
                (none, ReliableSendResult.ChannelLimitReached(settings.maxOutboundReliableChannels))
            } else if (totalUnacked.load() >= settings.maxTotalUnacked) {
                // 节点级上限：通道数多时每通道上限挡不住总量
                nodeBudgetDropped.fetchAdd(1)
                (none, ReliableSendResult.NodeBudgetExhausted(settings.maxTotalUnacked))
            } else {
                let ch = match (outChannels.get(k)) {
                    case Some(c) => c
                    case None =>
                        let c = OutChannel(newChannelId(target.getActorName()), addr, target.getActorName())
                        outChannels[k] = c
                        c
                }
                if (ch.unacked.size >= limit) {
                    (none, ReliableSendResult.ChannelFull(limit))
                } else {
                    let seq = ch.nextSeq
                    ch.nextSeq++
                    let p = PendingMessage(seq, message, senderInfo, MonoTime.now())
                    ch.unacked.add(p)
                    totalUnacked.fetchAdd(1)
                    (Some((ch, p, envelopeOf(ch, p))), ReliableSendResult.Accepted)
                }
            }
        }
        match (queued) {
            case Some((ch, p, e)) =>
                match (transmit(ch, p, e)) {
                    case Some(reason) => ReliableSendResult.SerializationFailed(reason)
                    case None => ReliableSendResult.Accepted
                }
            case None =>
                overflowDropped.fetchAdd(1)
                // G1-13：准入被拒，这条可靠消息不会送达，交给放弃监听（集成层转发到死信）
                notifyDropped(message, "${addr.toString()}/${target.getActorName()}", "可靠通道准入被拒：${verdict}")
                overflowLog.tryLog({ text => log_remoting.warn(text) }, { =>
                    "可靠通道 ${k} 准入失败（${verdict}），丢弃新消息 ${message.messageType()}"
                })
                verdict
        }
    }

    /**
     * 在锁内生成信封：通道 ID 与序号必须取自同一时刻。对端重启时二者会一起换掉（新一代 ID、重新编号），
     * 锁外分别读取可能拼出"新 ID + 旧序号"，接收端会把它当成另一位置的消息缓存，顶掉真正的那条
     */
    private func envelopeOf(ch: OutChannel, p: PendingMessage): ReliableEnvelope {
        ReliableEnvelope(ch.id, p.seq, localAddress().toString(), p.senderInfo, p.message)
    }

    /**
     * 发送一个信封。连接失败（含帧超限、发送器未启动）留给重发任务；
     * 编码失败放弃这一条并返回原因（见 onEncodeFailure）
     */
    private func transmit(ch: OutChannel, p: PendingMessage, e: ReliableEnvelope): Option<String> {
        // 发往 $sys 的系统消息（WATCH / DEATH 等）走优先通道
        match (sender.trySend(ch.address, ch.target, e, ch.target == SYS_NAME)) {
            case SendOutcome.Sent =>
                p.mayBeOnWire.store(true)
                None<String>
            case SendOutcome.TransportFailed(_) =>
                // 连接失败：由重发任务稍后重试（写出阶段失败时帧可能已部分写出）
                p.mayBeOnWire.store(true)
                None<String>
            case SendOutcome.EncodeFailed(ex) =>
                let reason = "${ex.message}"
                onEncodeFailure(ch, p, e, reason)
                Some(reason)
        }
    }

    /** 登记可靠消息放弃监听（G1-13）：可多次登记，事件按登记顺序通知；默认无监听 */
    func addDroppedListener(l: (DroppedMessageEvent) -> Unit): Unit {
        synchronized(lock) {
            droppedListeners.add(l)
        }
    }

    /**
     * 通知可靠消息放弃监听。在锁外调用（监听方可能回调任意代码，甚至再进远程层）：
     * 先在锁内拷贝一份监听表，再逐个在锁外回调，单个监听抛异常不影响其他监听与投递路径。
     */
    private func notifyDropped(message: Message, target: String, reason: String): Unit {
        let listeners = synchronized(lock) {
            ArrayList<(DroppedMessageEvent) -> Unit>(droppedListeners)
        }
        if (listeners.isEmpty()) {
            // P1-17：没有显式 onDropped 时，优先交给 runtime 注册的进程级死信 sink
            // （经 core.ProcessDeadLetterSink 桥接，remote 与 runtime 同层无需互相依赖）
            if (ProcessDeadLetterSink.publish(message, target)) {
                return
            }
            // 也没有 sink（例如未启动 ActorSystem 的纯 remote 部署）：不再完全静默，
            // 限速告警一次，让部署能发现丢消息
            droppedWarn.tryLog({ text => log_remoting.warn(text) },
                { => "可靠消息被放弃且无死信订阅者（${sanitizeLogText(target)}）：${sanitizeLogText(reason)}；如需转发到系统死信请用 remote.onDropped" })
            return
        }
        let ev = DroppedMessageEvent(message, target, reason)
        for (l in listeners) {
            try {
                l(ev)
            } catch (e: Exception) {
                log_remoting.error("可靠消息放弃监听失败: ${e.message}")
            }
        }
    }

    /**
     * 编码失败（P0-3）：重试不会让编码成功，放弃这一条——移出未确认队列、归还节点预算、计数、限速告警；
     * 不重发、不等 giveUp、不隔离对端（对端没有任何问题）。
     *
     * 序号不能留缺口：接收端按序投递，缺一个序号后面的消息会被永远缓存。
     * - 从未写上网络的队尾消息（常见情形：首发即失败）：收回序号，通道不受影响；
     * - 其余情形：其余未确认消息改用新一代通道从 1 重新编号重发（与对端重启时相同），
     *   旧通道里已投递但未确认的消息可能再投一次——这类故障下退化为至少一次
     */
    private func onEncodeFailure(ch: OutChannel, p: PendingMessage, e: ReliableEnvelope, reason: String): Unit {
        let now = MonoTime.now()
        let resend = synchronized(lock) {
            let out = ArrayList<(OutChannel, PendingMessage, ReliableEnvelope)>()
            // 通道已换代（并发的换代已重新编号）或这条已被确认 / 放弃：由当前状态负责，这里不动
            if (ch.id != e.channelId || p.seq != e.seq) {
                return
            }
            let before = ch.unacked.size
            ch.unacked.removeIf({ q => refEq(q, p) })
            if (ch.unacked.size == before) {
                return
            }
            totalUnacked.fetchSub(1)
            serializationFailed.fetchAdd(1)
            if (p.seq == ch.nextSeq - 1 && !p.mayBeOnWire.load()) {
                ch.nextSeq--
            } else {
                ch.id = newChannelId(ch.target)
                var seq: Int64 = 1
                for (q in ch.unacked) {
                    q.seq = seq
                    q.lastSent = now
                    seq++
                    out.add((ch, q, envelopeOf(ch, q)))
                }
                ch.nextSeq = seq
            }
            out
        }
        // G1-13：这条可靠消息确定不会送达，交给放弃监听（集成层转发到死信）。只在真正移除成功时通知
        notifyDropped(p.message, "${ch.address.toString()}/${ch.target}", "编码失败，已放弃：${reason}")
        let tail = if (resend.isEmpty()) { "" } else { "；其余 ${resend.size} 条未确认消息改用新一代通道重发" }
        encodeFailureLog.tryLog({ text => log_remoting.warn(text) }, { =>
            "可靠消息 ${p.message.messageType()} 发往 ${ch.address.toString()}/${ch.target} 编码失败，放弃这一条（不重试）：${reason}${tail}"
        })
        for ((c, q, env) in resend) {
            transmit(c, q, env) |> ignoreReason
        }
    }

    func channelStats(): ReliableChannelStats {
        synchronized(lock) {
            ReliableChannelStats(outChannels.size, inChannels.size,
                outboundChannelRejected.load(), inboundChannelRejected.load())
        }
    }

    /** 节点级计数与通道实际保留量（同一把锁内取，互相可比） */
    func budgetUsage(): ReliableBudgetUsage {
        synchronized(lock) {
            var unacked: Int64 = 0
            for ((_, c) in outChannels) {
                unacked += c.unacked.size
            }
            var buffered: Int64 = 0
            for ((_, c) in inChannels) {
                buffered += c.buffer.size
            }
            ReliableBudgetUsage(totalUnacked.load(), unacked, totalInboundBuffered.load(), buffered,
                settings.maxTotalUnacked, settings.maxInboundBuffered)
        }
    }

    /** 尚未确认的消息数 */
    public func unackedCount(): Int64 {
        synchronized(lock) {
            var n: Int64 = 0
            for ((_, c) in outChannels) {
                n += c.unacked.size
            }
            n
        }
    }

    /**
     * 累计确认。peerUid 是接收端的启动标识：与上次不同说明对端重启过，它的序号状态已经丢失
     * （新实例会把本通道当作从 1 开始，后面的消息全部缓存、永远不投递，N2）。
     * 先按确认移除新实例确实已投递的消息，剩下的换新一代通道、从 1 重新编号，立即重发
     */
    private func onAck(channelId: String, upTo: Int64, peerUid: Option<UInt64>): Unit {
        // 统一登记对端身份（重启时隔离旧实例、通知监视者）；通道层面的重置在下面按通道处理
        if (let Some(u) <- peerUid) {
            if (let Some(addr) <- synchronized(lock) { channelAddress(channelId) }) {
                admitPeer(addr, u) |> ignoreBool
            }
        }
        let now = MonoTime.now()
        let resend = synchronized(lock) {
            let out = ArrayList<(OutChannel, PendingMessage, ReliableEnvelope)>()
            for ((_, c) in outChannels) {
                if (c.id == channelId) {
                    let before = c.unacked.size
                    c.unacked.removeIf({ p => p.seq <= upTo })
                    // 已确认的消息不再占用节点级未确认预算
                    if (c.unacked.size < before) {
                        totalUnacked.fetchSub(before - c.unacked.size)
                    }
                    match ((c.peerUid, peerUid)) {
                        case (Some(old), Some(u)) where old != u =>
                            peerRestarts.fetchAdd(1)
                            log_remoting.info("对端 ${c.address.toString()} 已重启，通道 ${c.target} 的 ${c.unacked.size} 条未确认消息改用新通道重发")
                            c.id = newChannelId(c.target)
                            c.peerUid = peerUid
                            var seq: Int64 = 1
                            for (p in c.unacked) {
                                p.seq = seq
                                p.lastSent = now
                                seq++
                                out.add((c, p, envelopeOf(c, p)))
                            }
                            c.nextSeq = seq
                        case (None, Some(_)) => c.peerUid = peerUid
                        case _ => ()
                    }
                }
            }
            out
        }
        for ((c, p, e) in resend) {
            transmit(c, p, e) |> ignoreReason
        }
    }

    /** 接收端：同一发送端出现新一代通道时回收旧通道；返回 false 表示信封来自已被取代的旧通道 */
    private func admitGeneration(channelId: String): Bool {
        match (splitChannelId(channelId)) {
            case Some((prefix, gen)) =>
                match (inLatestGen.get(prefix)) {
                    case Some((latest, _)) where latest > gen => false
                    case Some((latest, oldId)) where latest < gen =>
                        // 换代：旧通道的乱序缓冲不再需要，但去重水位要留下，
                        // 否则旧代迟到��封会被当成新消息再投一次
                        reclaimInChannel(oldId)
                        inLatestGen[prefix] = (gen, channelId)
                        true
                    case Some(_) => true
                    case None =>
                        inLatestGen[prefix] = (gen, channelId)
                        true
                }
            case None => true
        }
    }

    /** 回收一个入站通道的乱序缓冲（换代或对端换代时用），返回回收的条数 */
    private func reclaimInChannel(channelId: String): Int64 {
        match (inChannels.remove(channelId)) {
            case Some(ch) =>
                let n = ch.buffer.size
                if (n > 0) {
                    totalInboundBuffered.fetchSub(n)
                }
                pendingAcks.remove(channelId)
                n
            case None => 0
        }
    }

    /**
     * 回收某个对端地址的旧实例入站通道（对端重启后用）。
     *
     * 安全回收的前提：该通道所属的启动标识已经被隔离、并且本节点已经知道该地址的当前启动标识。
     * 只有两者都成立时才删去重状态——否则旧实例的在途信封会以"新通道"的身份被再投一次。
     * 仅"不同于当前标识"不够：从未握手也未隔离的标识（通道前缀由对端填写）发来的信封不会被拒，
     * 删掉它的去重水位，重放就会被再投一次。
     * 隔离记录本身不删：它是不可撤回的安全状态，删了就等于放行被隔离的实例。
     */
    private func reclaimInboundOf(addr: String): Int64 {
        synchronized(lock) {
            // 不知道当前启动标识时不能安全回收：无法区分旧实例的在途信封
            let currentUid = match (peerUids.get(addr)) {
                case Some(u) => u
                case None => return 0
            }
            var reclaimed: Int64 = 0
            let prefixes = ArrayList<String>()
            for ((prefix, _) in inLatestGen) {
                if (let Some((pa, uid)) <- parseChannelPrefix(prefix)) {
                    // 只回收已隔离的旧实例通道：当前实例的通道还在用，未隔离的标识不能证明会被拒
                    if (pa == addr && uid != currentUid && quarantined.contains(quarantineKey(addr, uid))) {
                        prefixes.add(prefix)
                    }
                }
            }
            for (prefix in prefixes) {
                match (inLatestGen.get(prefix)) {
                    case Some((_, channelId)) =>
                        reclaimed += reclaimInChannel(channelId)
                        inLatestGen.remove(prefix)
                    case None => ()
                }
            }
            reclaimed
        }
    }

    private func onEnvelope(targetActor: String, e: ReliableEnvelope): Unit {
        let deliverable = ArrayList<ReliableEnvelope>()
        let bufferLimit = settings.maxUnacked
        synchronized(lock) {
            // 被隔离的启动标识（对端重启后的旧实例、旧实例的在途信封）一律拒绝：
            // 隔离记录是不可撤回的安全状态，回收通道时不能把它一并删掉
            if (let Some((prefix, _)) <- splitChannelId(e.channelId)) {
                if (let Some((addr, uid)) <- parseChannelPrefix(prefix)) {
                    if (quarantinedNowLocked(quarantineKey(addr, uid))) {
                        staleGenerationRejected.fetchAdd(1)
                        return
                    }
                }
            }
            // 先准入再登记代数，拒绝不能污染 inLatestGen 或删除已有去重状态。
            var replacing = false
            if (let Some((prefix, gen)) <- splitChannelId(e.channelId)) {
                if (let Some((latest, oldId)) <- inLatestGen.get(prefix)) {
                    if (gen < latest) {
                        duplicatesDropped.fetchAdd(1)
                        return
                    }
                    replacing = gen > latest && inChannels.contains(oldId)
                }
            }
            if (!inChannels.contains(e.channelId) && !replacing &&
                inChannels.size >= settings.maxInboundReliableChannels) {
                inboundChannelRejected.fetchAdd(1)
                return
            }
            if (!admitGeneration(e.channelId)) {
                // 旧一代通道在途的信封：发送端已经在新通道重发，丢弃即可
                duplicatesDropped.fetchAdd(1)
            } else {
                let ch = match (inChannels.get(e.channelId)) {
                    case Some(c) => c
                    case None =>
                        let c = InChannel()
                        inChannels[e.channelId] = c
                        c
                }
                if (e.seq < ch.expected || ch.buffer.contains(e.seq)) {
                    duplicatesDropped.fetchAdd(1)
                } else if (e.seq == ch.expected) {
                    deliverable.add(e)
                    ch.expected++
                    while (let Some(next) <- ch.buffer.remove(ch.expected)) {
                        totalInboundBuffered.fetchSub(1)
                        deliverable.add(next)
                        ch.expected++
                    }
                } else if (ch.buffer.size < bufferLimit &&
                    totalInboundBuffered.load() < settings.maxInboundBuffered) {
                    // 节点级乱序缓冲上限：通道数多时每通道上限挡不住总量
                    ch.buffer[e.seq] = e
                    totalInboundBuffered.fetchAdd(1)
                }
                // 乱序缓冲已满时不缓存：发送端会重发，缺口补上后再按序收下
                // 无论是否重复都确认，使发送端停止重发
                pendingAcks[e.channelId] = (e.replyAddress, ch.expected - 1)
            }
        }
        for (d in deliverable) {
            let from = if (d.senderInfo.isEmpty()) { None<String> } else { Some(d.senderInfo) }
            receiver.dispatch(targetActor, d.payload, from)
        }
    }

    private func reliableLoop(): Unit {
        var lastResend = MonoTime.now()
        var lastSweep = MonoTime.now()
        while (running.load()) {
            sleep(settings.ackInterval)
            if (MonoTime.now() - lastSweep >= REPLY_SWEEP_INTERVAL) {
                lastSweep = MonoTime.now()
                sweepReplyEntries() |> ignoreCount
            }
            // 发送累计确认
            let acks = synchronized(lock) {
                let a = ArrayList<(String, String, Int64)>()
                for ((id, (addr, upTo)) in pendingAcks) {
                    a.add((id, addr, upTo))
                }
                pendingAcks.clear()
                a
            }
            for ((id, addr, upTo) in acks) {
                sendSysTo(addr, "ACK|${id}|${upTo}|${incarnation}")
            }
            // 重发超时未确认的消息
            let now = MonoTime.now()
            if (now - lastResend >= settings.resendInterval) {
                lastResend = now
                let due = synchronized(lock) {
                    let d = ArrayList<(OutChannel, PendingMessage, ReliableEnvelope)>()
                    for ((_, c) in outChannels) {
                        for (p in c.unacked) {
                            if (now - p.lastSent >= settings.resendInterval) {
                                p.lastSent = now
                                d.add((c, p, envelopeOf(c, p)))
                            }
                        }
                    }
                    d
                }
                for ((c, p, e) in due) {
                    resent.fetchAdd(1)
                    transmit(c, p, e) |> ignoreReason
                }
                for (addr in expiredNodes(now)) {
                    giveUp(addr)
                }
            }
        }
    }

    /** 最老的未确认消息已超过 giveUpAfter 的节点 */
    private func expiredNodes(now: MonoTime): Array<String> {
        let limit = settings.giveUpAfter
        synchronized(lock) {
            let addrs = HashSet<String>()
            for ((_, c) in outChannels) {
                if (!c.unacked.isEmpty() && now - c.unacked[0].enqueued >= limit) {
                    addrs.add(c.address.toString())
                }
            }
            addrs.toArray()
        }
    }

    /**
     * 放弃一个节点：丢弃发往它的全部未确认消息（含 WATCH 等系统消息），
     * 监视它上面 Actor 的本地 Actor 收到 Terminated（对标 Akka 系统消息超时后隔离对端）。
     * 之后再发往该节点的消息会建新一代通道
     */
    private func giveUp(addrText: String): Unit {
        let dropped = dropChannelsTo(addrText)
        gaveUp.fetchAdd(dropped)
        log_remoting.warn("节点 ${addrText} 超过 ${settings.giveUpAfter} 仍未确认，放弃 ${dropped} 条未确认消息")
        // 系统消息送不到，对端的状态已不可知：与 Akka 相同，隔离它
        quarantineAddress(addrText, "可靠消息超过 ${settings.giveUpAfter} 未确认")
    }

    // ---------------- 节点心跳 ----------------

    private func heartbeatLoop(): Unit {
        while (running.load()) {
            sleep(settings.heartbeatInterval)
            let nodes = synchronized(lock) { watchedNodes.values().toArray() }
            let me = localAddress().toString()
            for (n in nodes) {
                if (n.detector.isAvailable()) {
                    sendSys(n.address, "PING|${me}")
                } else {
                    unreachableEvents.fetchAdd(1)
                    log_remoting.warn("远程节点 ${n.address.toString()} 不可达（φ=${n.detector.phi()}）")
                    onNodeUnreachable(n.address.toString())
                }
            }
        }
    }

    /**
     * 心跳判定不可达：与 Akka 远程 watch 相同，隔离该节点并向监视者投递 Terminated。
     * 默认不可撤回（对端须重启）；配置了 heartbeatQuarantineFor 时隔离到期后允许同一实例重新握手（P1-1）
     */
    private func onNodeUnreachable(addrText: String): Unit {
        quarantineAddress(addrText, "心跳判定不可达", settings.heartbeatQuarantineFor)
    }

    /** 向监视该地址上 Actor 的本地 Actor 投递 Terminated，并停止对它的心跳 */
    private func terminateWatchersOf(addrText: String): Unit {
        let names = synchronized(lock) {
            let prefix = addrText + "|"
            let ns = ArrayList<String>()
            for ((k, _) in remoteWatchers) {
                if (k.startsWith(prefix)) {
                    ns.add(k[prefix.size..])
                }
            }
            watchedNodes.remove(addrText)
            ns.toArray()
        }
        for (name in names) {
            deliverTerminated(addrText, name)
        }
    }

    // ---------------- 控制消息 ----------------

    private func sendSys(address: NetworkAddress, text: String): Unit {
        try {
            sender.sendControl(address, SYS_NAME, StringMessage(text))
        } catch (_: Exception) {
            // 对端不可达由心跳检测处理
            ()
        }
    }

    private func sendSysTo(addrText: String, text: String): Unit {
        try {
            sendSys(NetworkAddress.parse(addrText), text)
        } catch (_: Exception) {
            ()
        }
    }

    /** 经可靠通道发送控制消息（目标为对端的 "$sys"） */
    private func sendSysReliable(address: NetworkAddress, text: String): Unit {
        sendReliable(RemoteActorRef(manager(), address, SYS_NAME), StringMessage(text), "")
    }

    private func sendSysReliableTo(addrText: String, text: String): Unit {
        let addr = try {
            NetworkAddress.parse(addrText)
        } catch (_: Exception) {
            log_remoting.debug("无法解析控制消息的回送地址: ${addrText}")
            return
        }
        sendSysReliable(addr, text)
    }

    /** 心跳回应：刷新故障检测器；启动标识变了说明节点重启过，旧实例上被监视的 Actor 都已不在 */
    private func onPong(addrText: String, uid: Option<UInt64>): Unit {
        let watched = synchronized(lock) {
            match (watchedNodes.get(addrText)) {
                case Some(n) =>
                    n.detector.heartbeat()
                    true
                case None => false
            }
        }
        // 启动标识变化（节点重启）由 admitPeer 统一处理；被隔离的实例发来的 PONG 不刷新检测器之外的状态
        if (watched) {
            if (let Some(u) <- uid) {
                admitPeer(addrText, u) |> ignoreBool
            }
        }
    }

    /** 返回 true 表示消息已被远程层处理 */
    func intercept(nm: NetworkMessage): Bool {
        match (nm.message) {
            case e: ReliableEnvelope =>
                onEnvelope(nm.targetActor, e)
                true
            case _ => false
        }
    }

    /**
     * 选择解析：把匹配到的暴露名称回给请求方的临时入口。
     * 只返回业务名称（`$` 开头的内部入口不可被选择），排序后一次性回包，避免逐条消息。
     */
    private func respondSelection(replyName: String, pattern: String, replyAddrText: String): Unit {
        let names = synchronized(lock) {
            let out = ArrayList<String>()
            for ((name, _) in exposed) {
                if (!name.startsWith("$") && selectionGlobMatch(pattern, name)) {
                    out.add(name)
                }
            }
            sort(out, by: { a: String, b: String => a.compare(b) })
            out.toArray()
        }
        let payload = StringBuilder()
        var first = true
        for (name in names) {
            if (!first) {
                payload.append("\n")
            }
            first = false
            payload.append(name)
        }
        try {
            sender.sendMessage(NetworkAddress.parse(replyAddrText), replyName,
                StringMessage("SELECT-REPLY|${names.size}|${payload.toString()}"))
        } catch (e: Exception) {
            log_remoting.debug("选择解析回复失败: ${e.message}")
        }
    }

    func onSystemMessage(m: Message): Unit {
        let text = match (m) {
            case s: StringMessage => s.getContent()
            case _ => return
        }
        let parts = text.split("|")
        match (parts[0]) {
            case "PING" where parts.size >= 2 => sendSysTo(parts[1], "PONG|${localAddress().toString()}|${incarnation}")
            case "PONG" where parts.size >= 2 => onPong(parts[1], if (parts.size >= 3) { UInt64.tryParse(parts[2]) } else { None<UInt64> })
            case "WATCH" where parts.size >= 3 =>
                let (name, from) = (parts[1], parts[2])
                let (target, w) = synchronized(lock) {
                    let t = exposed.get(name)
                    if (t.isSome()) {
                        let subs = match (subscribers.get(name)) {
                            case Some(s) => s
                            case None =>
                                let s = HashSet<String>()
                                subscribers[name] = s
                                s
                        }
                        subs.add(from)
                    }
                    (t, deathWatcher)
                }
                match ((target, w)) {
                    case (Some(t), Some(dw)) => dw.tell(WatchExposed(t))
                    case (Some(_), None) =>
                        log_remoting.warn("收到对 ${name} 的远程监视请求，但本节点没有调用 enableRemoteWatch，只能检测节点故障")
                    case (None, _) =>
                        // 与本地语义一致：监视不存在（已停止）的 Actor 立即收到 Terminated
                        sendSysReliableTo(from, "DEATH|${name}|${localAddress().toString()}")
                }
            case "UNWATCH" where parts.size >= 3 =>
                synchronized(lock) {
                    if (let Some(s) <- subscribers.get(parts[1])) {
                        s.remove(parts[2])
                    }
                }
            case "DEATH" where parts.size >= 3 => deliverTerminated(parts[2], parts[1])
            case "SELECT" where parts.size >= 4 => respondSelection(parts[1], parts[2], parts[3])
            case "ACK" where parts.size >= 3 =>
                if (let Some(n) <- Int64.tryParse(parts[2])) {
                    onAck(parts[1], n, if (parts.size >= 4) { UInt64.tryParse(parts[3]) } else { None<UInt64> })
                }
            case "GOAWAY" =>
                match (parseGoAway(text)) {
                    case Some(info) =>
                        goAwayReceived.fetchAdd(1)
                        lastGoAwayValue = Some(info)
                        log_remoting.warn("收到对端 GoAway：${sanitizeLogText("${info}")}")
                    case None => log_remoting.debug("非法的 GoAway 控制消息: ${sanitizeLogText(text)}")
                }
            case _ => log_remoting.debug("未知的远程控制消息: ${sanitizeLogText(text)}")
        }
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
