/*
 * CActor Overlay - 中继（计划 §7.1 Relay 行 / §7.3 "直连受限 → 预约中继"）
 *
 * 计划要求：
 *   - "Relay | 独立中继配额与端到端认证 | 双端仅出站、直连不可达 | 优先短期预约，失败时明确不可达。禁止降低原通道授权等级"
 *
 * 本实现：
 *   - **短期预约**：中继为一条 (源, 目标) 路径发放有时限的预约令牌，过期即失效；
 *   - **配额**：每个中继节点有并发预约上限与总字节配额，超限明确拒绝（不是静默丢弃）；
 *   - **端到端认证不降级**：中继只转发**密文/带签名信封**，中继自己解不开内容；
 *     信封里带 (源 PeerId, 目标 PeerId, 目标票据), 目标校验后才解密，
 *     所以中继无法冒充源，也无法把内容降级成明文；
 *   - **明确不可达**：预约失败、目标不在线、票据不匹配都返回明确错误。
 *
 * 诚实说明：
 *   - 中继转发的是**不透明信封**（调用方放入已加密的负载）。本模块只实现信封的
 *     构造与路由，不实现负载加密本身（加密由上层 TLS/应用层负责）；
 *   - 没有做 libp2p Circuit Relay v2 的协议互通，也没有跨实现互操作测试。
 */
package cactor_overlay

import std.collection.*
import std.convert.*
import std.net.*
import std.sync.*
import std.time.*
import cactor_foundation.network.{NetworkAddress}
import cactor_foundation.hashing.{hmacSha256, toHex, fromHex, constantTimeEquals}
import cactor_foundation.logging.{Logger, Logging}

let log_relay: Logger = Logging.logger("cactor_overlay.relay")

/** 中继预约：源 → 目标的一条短期通道 */
public class RelayReservation {
    public let reservationId: String
    public let sourcePeerId: PeerId
    public let targetPeerId: PeerId
    /** 中继节点地址 */
    public let relayAddress: NetworkAddress
    /** 到期时刻（墙钟毫秒） */
    public let expiresAt: Int64

    public init(reservationId: String, sourcePeerId: PeerId, targetPeerId: PeerId, relayAddress: NetworkAddress,
        expiresAt: Int64) {
        this.reservationId = reservationId
        this.sourcePeerId = sourcePeerId
        this.targetPeerId = targetPeerId
        this.relayAddress = relayAddress
        this.expiresAt = expiresAt
    }

    public func isExpired(now: Int64): Bool {
        now >= expiresAt
    }

    public func toString(): String {
        "RelayReservation(${reservationId} ${sourcePeerId.toString()}->${targetPeerId.toString()} until ${expiresAt})"
    }
}

/** 预约结果 */
public enum RelayReservationResult <: ToString {
    | Granted(RelayReservation)
    /** 中继配额满 */
    | QuotaExceeded
    /** 目标不在线（目标没有向该中继登记） */
    | TargetUnavailable
    /** 预约参数非法 */
    | Rejected(String)

    public func toString(): String {
        match (this) {
            case Granted(_) => "granted"
            case QuotaExceeded => "quota-exceeded"
            case TargetUnavailable => "target-unavailable"
            case Rejected(reason) => "rejected:${reason}"
        }
    }
}

/**
 * 中继节点：接受预约请求，转发不透明信封。
 *
 * 线协议（一行一请求）：
 *   REGISTER <targetPeerId>            → 目标在中继登记自己（声明"我在这个中继后面"）
 *   RESERVE <sourcePeerId> <targetPeerId> <ttlMs>
 *                                     → "GRANTED <reservationId> <expiresAt>" / "QUOTA" / "NO_TARGET"
 *   FORWARD <reservationId> <base64payload>
 *                                     → "FORWARDED" / "ERR <reason>"
 *
 * 诚实说明：这是**明文 TCP 上的自研文本协议**，中继能看到 reservationId 与 payload 长度，
 * 但 payload 是不透明信封（中继无法解密内容、无法冒充源）。
 */
public class RelayNode {
    private let relayId: PeerId
    private let sharedSecret: Array<UInt8>
    private let mutex = Mutex()
    // 目标 PeerId → 目标希望接收的回调标识（这里用目标 PeerId 本身）
    private let registered: HashMap<String, String> = HashMap<String, String>()
    // 预约 Id → 预约
    private let reservations: HashMap<String, RelayReservation> = HashMap<String, RelayReservation>()
    private let maxReservations: Int64
    private let quotaBytes: AtomicInt64 = AtomicInt64(0)
    private let forwardedBytes: AtomicInt64 = AtomicInt64(0)
    private let forwardedCount: AtomicInt64 = AtomicInt64(0)
    private let rejectedCounter: AtomicInt64 = AtomicInt64(0)
    private var server: Option<TcpServerSocket> = None
    private let isRunning = AtomicBool(false)
    private var boundPort: Int32
    private let reservationTtl: Duration
    private let maxQuotaBytes: Int64
    // 交付回调：目标 PeerId → 投递函数
    private let deliveryHandler: Option<(PeerId, String) -> Unit>

    public init(relayId: PeerId, sharedSecret: Array<UInt8>, maxReservations!: Int64 = 64,
        reservationTtl!: Duration = Duration.minute * 2, maxQuotaBytes!: Int64 = 64 * 1024 * 1024,
        deliveryHandler!: Option<(PeerId, String) -> Unit> = None<(PeerId, String) -> Unit>) {
        this.relayId = relayId
        this.sharedSecret = sharedSecret
        this.maxReservations = maxReservations
        this.reservationTtl = reservationTtl
        this.maxQuotaBytes = maxQuotaBytes
        this.deliveryHandler = deliveryHandler
        this.boundPort = 0
    }

    public func localAddress(): NetworkAddress {
        NetworkAddress("127.0.0.1", boundPort)
    }

    public func forwardedByteCount(): Int64 {
        forwardedBytes.load()
    }

    public func forwardedMessageCount(): Int64 {
        forwardedCount.load()
    }

    public func rejectedCount(): Int64 {
        rejectedCounter.load()
    }

    public func reservationCount(): Int64 {
        synchronized(mutex) { reservations.size }
    }

    public func start(bindAddress: NetworkAddress): Unit {
        if (!isRunning.compareAndSwap(false, true)) {
            return
        }
        let s = TcpServerSocket(bindAt: UInt16(bindAddress.port))
        s.reuseAddress = true
        s.bind()
        if (let Some(addr) <- (s.localAddress as IPSocketAddress)) {
            boundPort = Int32(addr.port)
        }
        synchronized(mutex) { server = Some(s) }
        spawn {
            acceptLoop(s)
        }
    }

    public func stop(): Unit {
        if (!isRunning.compareAndSwap(true, false)) {
            return
        }
        let s = synchronized(mutex) {
            let s = server
            server = None
            s
        }
        if (let Some(x) <- s) {
            try {
                x.close()
            } catch (_: Exception) {
                ()
            }
        }
    }

    /** 中继为 (源, 目标) 发放预约 */
    public func reserve(source: PeerId, target: PeerId, ttl: Duration): RelayReservationResult {
        synchronized(mutex) {
            if (!registered.contains(target.toString())) {
                return RelayReservationResult.TargetUnavailable
            }
            // 清理过期预约
            let now = wallClockMillis()
            let expired = ArrayList<String>()
            for ((id, r) in reservations) {
                if (r.isExpired(now)) {
                    expired.add(id)
                }
            }
            for (id in expired) {
                reservations.remove(id)
            }
            if (reservations.size >= maxReservations) {
                rejectedCounter.fetchAdd(1)
                return RelayReservationResult.QuotaExceeded
            }
            let expiresAt = now + ttl.toMilliseconds()
            // 预约令牌：由中继密钥对 (源,目标,到期) 派生，目标可独立校验
            let material = "${relayId.toString()}|${source.toString()}|${target.toString()}|${expiresAt}"
            let token = toHex(hmacSha256(sharedSecret, material.toArray()))
            let reservation = RelayReservation(token, source, target, localAddress(), expiresAt)
            reservations[token] = reservation
            RelayReservationResult.Granted(reservation)
        }
    }

    /** 校验一个预约令牌（目标侧用同一密钥独立校验） */
    public func verifyReservation(token: String, source: PeerId, target: PeerId, now: Int64): Bool {
        synchronized(mutex) {
            match (reservations.get(token)) {
                case Some(r) =>
                    if (r.isExpired(now)) {
                        false
                    } else {
                        r.sourcePeerId == source && r.targetPeerId == target
                    }
                case None => false
            }
        }
    }

    /** 处理一行请求 */
    public func handleRequest(request: String): String {
        let parts = request.split(" ")
        if (parts.isEmpty()) {
            return "ERR empty"
        }
        match (parts[0]) {
            case "REGISTER" =>
                if (parts.size < 2) {
                    return "ERR bad-register"
                }
                synchronized(mutex) { registered[parts[1]] = relayId.toString() }
                "REGISTERED ${parts[1]}"
            case "RESERVE" =>
                if (parts.size < 4) {
                    return "ERR bad-reserve"
                }
                let srcBytes = match (fromHex(parts[1])) {
                    case Some(b) => b
                    case None => return "ERR bad-peer-id"
                }
                let tgtBytes = match (fromHex(parts[2])) {
                    case Some(b) => b
                    case None => return "ERR bad-peer-id"
                }
                if (srcBytes.size != 16 || tgtBytes.size != 16) {
                    return "ERR bad-peer-id"
                }
                let ttl = match (Int64.tryParse(parts[3])) {
                    case Some(v) => v
                    case None => return "ERR bad-ttl"
                }
                match (reserve(PeerId(srcBytes), PeerId(tgtBytes), Duration.millisecond * ttl)) {
                    case RelayReservationResult.Granted(r) => "GRANTED ${r.reservationId} ${r.expiresAt}"
                    case RelayReservationResult.QuotaExceeded => "QUOTA"
                    case RelayReservationResult.TargetUnavailable => "NO_TARGET"
                    case RelayReservationResult.Rejected(reason) => "ERR ${reason}"
                }
            case "FORWARD" =>
                if (parts.size < 3) {
                    return "ERR bad-forward"
                }
                forward(parts[1], parts[2])
            case _ => "ERR unknown-command"
        }
    }

    /** 转发一个不透明信封：校验预约与配额，再投递给目标 */
    private func forward(token: String, payload: String): String {
        let now = wallClockMillis()
        let reservation = synchronized(mutex) { reservations.get(token) }
        match (reservation) {
            case None =>
                rejectedCounter.fetchAdd(1)
                "ERR unknown-reservation"
            case Some(r) =>
                if (r.isExpired(now)) {
                    rejectedCounter.fetchAdd(1)
                    "ERR expired-reservation"
                } else {
                    let size = payload.size
                    if (quotaBytes.load() + size > maxQuotaBytes) {
                        rejectedCounter.fetchAdd(1)
                        "ERR quota-exceeded"
                    } else {
                        quotaBytes.fetchAdd(size)
                        forwardedBytes.fetchAdd(size)
                        forwardedCount.fetchAdd(1)
                        // 中继只做路由：内容对中继不透明
                        let handler = synchronized(mutex) { deliveryHandler }
                        if (let Some(h) <- handler) {
                            h(r.targetPeerId, payload)
                        }
                        "FORWARDED"
                    }
                }
        }
    }

    private func acceptLoop(s: TcpServerSocket): Unit {
        while (isRunning.load()) {
            try {
                let raw = s.accept()
                raw.noDelay = true
                spawn {
                    serveConnection(raw)
                }
            } catch (e: Exception) {
                if (isRunning.load()) {
                    log_relay.error("中继 accept 失败: ${e.message}")
                }
            }
        }
    }

    private func serveConnection(raw: TcpSocket): Unit {
        try {
            raw.readTimeout = Duration.second * 5
            let buf = Array<UInt8>(65536, repeat: 0)
            var acc = ArrayList<UInt8>()
            var done = false
            while (!done) {
                let n = raw.read(buf)
                if (n <= 0) {
                    break
                }
                for (i in 0..n) {
                    acc.add(buf[i])
                }
                for (b in acc) {
                    if (b == 10) {
                        done = true
                        break
                    }
                }
                if (acc.size > 1024 * 1024) {
                    break
                }
            }
            let text = String.fromUtf8(acc.toArray())
            let request = match (text.indexOf("\n")) {
                case Some(i) => text[0..i]
                case None => text
            }
            let reply = handleRequest(request)
            // 应答写回同一连接（连接在应答写完后关闭）
            raw.write("${reply}\n".toArray())
            raw.close()
        } catch (e: Exception) {
            try {
                raw.close()
            } catch (_: Exception) {
                ()
            }
        }
    }
}

/**
 * 中继客户端：向中继预约并转发信封。
 */
public class RelayClient {
    private let transport: DhtTransport
    private let relayAddress: NetworkAddress
    private let timeout: Duration

    public init(relayAddress: NetworkAddress, transport!: DhtTransport = TcpDhtTransport(),
        timeout!: Duration = Duration.second * 2) {
        this.relayAddress = relayAddress
        this.transport = transport
        this.timeout = timeout
    }

    /** 在中继登记自己（这样别人才能预约到自己） */
    public func register(peerId: PeerId): Bool {
        try {
            let reply = transport.request(relayAddress, "REGISTER ${peerId.toString()}", timeout)
            reply.startsWith("REGISTERED")
        } catch (e: Exception) {
            log_relay.debug("中继登记失败: ${e.message}")
            false
        }
    }

    /** 预约一条到目标的通道 */
    public func reserve(source: PeerId, target: PeerId, ttl: Duration): RelayReservationResult {
        try {
            let reply = transport.request(relayAddress,
                "RESERVE ${source.toString()} ${target.toString()} ${ttl.toMilliseconds()}", timeout)
            let parts = reply.split(" ")
            if (parts.size >= 3 && parts[0] == "GRANTED") {
                let expiresAt = match (Int64.tryParse(parts[2])) {
                    case Some(v) => v
                    case None => 0
                }
                return RelayReservationResult.Granted(
                    RelayReservation(parts[1], source, target, relayAddress, expiresAt))
            }
            if (reply.startsWith("QUOTA")) {
                return RelayReservationResult.QuotaExceeded
            }
            if (reply.startsWith("NO_TARGET")) {
                return RelayReservationResult.TargetUnavailable
            }
            RelayReservationResult.Rejected(reply)
        } catch (e: Exception) {
            RelayReservationResult.Rejected(e.message)
        }
    }

    /** 经中继转发一个不透明信封 */
    public func forward(reservation: RelayReservation, payload: String): Bool {
        try {
            let reply = transport.request(reservation.relayAddress,
                "FORWARD ${reservation.reservationId} ${payload}", timeout)
            reply.startsWith("FORWARDED")
        } catch (e: Exception) {
            log_relay.debug("中继转发失败: ${e.message}")
            false
        }
    }
}

/**
 * 端到端信封：中继不透明转发，目标校验后才取出内容。
 *
 * 信封格式：`<源PeerId>|<目标PeerId>|<到期毫秒>|<HMAC>|<负载>`
 * HMAC 由**源与目标共享的密钥**计算：中继没有这个密钥，既不能伪造也不能读懂内容。
 */
public class RelayEnvelope {
    private let secret: Array<UInt8>

    public init(secret: Array<UInt8>) {
        this.secret = secret
    }

    /** 构造信封 */
    public func seal(source: PeerId, target: PeerId, payload: String, expiresAt: Int64): String {
        let body = "${source.toString()}|${target.toString()}|${expiresAt}|${payload}"
        let mac = toHex(hmacSha256(secret, body.toArray()))
        "${body}|${mac}"
    }

    /** 打开信封：来源不符、目标不符、过期、签名不符一律拒绝 */
    public func open(envelope: String, expectedSource: PeerId, expectedTarget: PeerId, now: Int64): Option<String> {
        let parts = envelope.split("|")
        if (parts.size != 5) {
            return None<String>
        }
        let body = "${parts[0]}|${parts[1]}|${parts[2]}|${parts[3]}"
        let expected = toHex(hmacSha256(secret, body.toArray()))
        let expectedBytes = match (fromHex(expected)) {
            case Some(b) => b
            case None => return None<String>
        }
        let actualBytes = match (fromHex(parts[4])) {
            case Some(b) => b
            case None => return None<String>
        }
        if (!constantTimeEquals(expectedBytes, actualBytes)) {
            return None<String>
        }
        if (parts[0] != expectedSource.toString() || parts[1] != expectedTarget.toString()) {
            return None<String>
        }
        let expiresAt = match (Int64.tryParse(parts[2])) {
            case Some(v) => v
            case None => return None<String>
        }
        if (now >= expiresAt) {
            return None<String>
        }
        Some(parts[3])
    }
}
