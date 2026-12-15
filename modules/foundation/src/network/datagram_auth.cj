/*
 * CActor Foundation.Network - 认证数据报通道（W09，计划 §7.1 DATAGRAM 行 / §7.2 第 4、5 条）
 *
 * 定位：在 UDP 之上提供"连接级认证的数据报"，只用于心跳、位置、可覆盖状态这类可丢弃信息：
 *   - 每条数据报带 (发送方标识, 类别, 序号, 时间戳, 载荷, HMAC)；
 *   - 接收方按发送方密钥验 HMAC，失败的数据报**丢弃且绝不交付**（未认证数据报不能成为成员、授予写权、
 *     接收业务消息——业务类别在这里直接拒绝，不依赖上层再检查）；
 *   - 不保证到达与顺序；重复（同一序号）丢弃；超过 TTL 丢弃；
 *   - 发送侧受 MTU 策略与双限发送窗口约束，超限返回可重试结果，不静默丢已确认数据。
 *
 * 诚实说明：这是自研的应用层语义，**不声称符合 RFC 9221（QUIC DATAGRAM）或 DTLS**，也未做跨实现互操作。
 * 认证用共享密钥 HMAC-SHA256（foundation.hashing，零外部依赖）。
 */
package cactor_foundation.network

import std.sync.*
import std.time.*
import std.convert.*
import std.collection.*
import cactor_foundation.hashing.{hmacSha256, toHex, fromHex}

/** 墙钟毫秒：数据报的时间戳跨主机比较，只能用墙钟（同持久化 wallClockMillis 口径） */
public func datagramWallClockMillis(): Int64 {
    DateTime.now().toUnixTimeStamp().toMilliseconds()
}

/** 数据报类别：只允许可丢弃的控制信息；Business 永远被拒 */
public enum DatagramClass <: ToString & Equatable<DatagramClass> {
    | Heartbeat
    | Position
    | CoalescibleState
    /** 业务消息：认证数据报不承载，必须走可靠流 */
    | Business

    public func toString(): String {
        match (this) {
            case Heartbeat => "heartbeat"
            case Position => "position"
            case CoalescibleState => "coalescible"
            case Business => "business"
        }
    }

    public operator func ==(other: DatagramClass): Bool {
        match ((this, other)) {
            case (Heartbeat, Heartbeat) => true
            case (Position, Position) => true
            case (CoalescibleState, CoalescibleState) => true
            case (Business, Business) => true
            case _ => false
        }
    }

    public operator func !=(other: DatagramClass): Bool {
        !(this == other)
    }

    public static func parse(s: String): DatagramClass {
        match (s) {
            case "heartbeat" => Heartbeat
            case "position" => Position
            case "coalescible" => CoalescibleState
            case "business" => Business
            case _ => throw IllegalArgumentException("未知数据报类别: ${s}")
        }
    }
}

/** 发送结果：Admitted 已交给底层；RetryAfter 窗口满（可重试）；TooLarge 超 MTU（应改走流）；Rejected 其它 */
public enum DatagramSendResult {
    | Admitted
    | RetryAfter(Int64)
    | TooLarge(Int64)
    | Rejected(String)

    public func isAdmitted(): Bool {
        match (this) {
            case Admitted => true
            case _ => false
        }
    }
}

/** 收到的认证数据报（已验签、未过期、非业务、非重复） */
public class AuthenticatedDatagram {
    public let sender: String
    public let cls: DatagramClass
    public let seq: Int64
    public let payload: Array<UInt8>
    public let received: MonoTime

    public init(sender: String, cls: DatagramClass, seq: Int64, payload: Array<UInt8>, received: MonoTime) {
        this.sender = sender
        this.cls = cls
        this.seq = seq
        this.payload = payload
        this.received = received
    }
}

/** 认证数据报通道的统计 */
public class DatagramChannelStats {
    public let accepted: Int64
    public let rejectedUnauthenticated: Int64
    public let rejectedBusiness: Int64
    public let rejectedExpired: Int64
    public let rejectedDuplicate: Int64
    public let rejectedTooLarge: Int64
    public let rejectedWindowFull: Int64

    public init(accepted: Int64, rejectedUnauthenticated: Int64, rejectedBusiness: Int64, rejectedExpired: Int64,
        rejectedDuplicate: Int64, rejectedTooLarge: Int64, rejectedWindowFull: Int64) {
        this.accepted = accepted
        this.rejectedUnauthenticated = rejectedUnauthenticated
        this.rejectedBusiness = rejectedBusiness
        this.rejectedExpired = rejectedExpired
        this.rejectedDuplicate = rejectedDuplicate
        this.rejectedTooLarge = rejectedTooLarge
        this.rejectedWindowFull = rejectedWindowFull
    }
}

/**
 * 认证数据报通道。复用 DatagramPort（真实 UDP），在其上做认证/分类/去重/MTU/窗口。
 * 每个发送方用独立共享密钥；接收方按报文里的 sender 找密钥，未知发送方直接丢弃。
 */
public class AuthenticatedDatagramChannel {
    private let port: DatagramPort
    private let localPeerId: String
    private let keys: HashMap<String, Array<UInt8>>
    private let mtu: MtuPolicy
    private let window: SendWindow
    private let ttl: Duration
    private let mutex = Mutex()
    private var seq: Int64 = 0
    private var handler: Option<(AuthenticatedDatagram) -> Unit> = None
    private let seen = HashMap<String, Int64>()
    // 去重窗口：记录每个发送方见过的最大序号，小于等于它的视为重复/迟到
    private var accepted: Int64 = 0
    private var unauthenticated: Int64 = 0
    private var business: Int64 = 0
    private var expired: Int64 = 0
    private var duplicate: Int64 = 0
    private var tooLarge: Int64 = 0
    private var windowFull: Int64 = 0

    public init(port: DatagramPort, localPeerId: String, keys: HashMap<String, Array<UInt8>>, mtu: MtuPolicy,
        window: SendWindow, ttl!: Duration = Duration.second * 5) {
        this.port = port
        this.localPeerId = localPeerId
        this.keys = keys
        this.mtu = mtu
        this.window = window
        this.ttl = ttl
    }

    /** 绑定底层端口的接收回调（会覆盖该端口现有的数据报回调） */
    public func setHandler(handler: (AuthenticatedDatagram) -> Unit): Unit {
        synchronized(mutex) { this.handler = Some(handler) }
    }

    public func start(): Unit {
        port.setDatagramHandler({ received => onDatagram(received) })
        port.start()
    }

    public func stop(): Unit {
        port.stop()
    }

    public func localEndpoint(): NetworkAddress {
        port.getLocalAddress()
    }

    private func encodeEnvelope(cls: DatagramClass, seq: Int64, payload: Array<UInt8>): Array<UInt8> {
        let key = match (keys.get(localPeerId)) {
            case Some(k) => k
            case None => throw IllegalStateException("没有本节点 ${localPeerId} 的密钥，无法发送认证数据报")
        }
        // 头部文本 + 载荷十六进制；MAC 覆盖除自身外的全部字节（含发送时间戳）
        let ts = datagramWallClockMillis()
        let body = "${localPeerId}|${cls}|${seq}|${ts}|${toHex(payload)}"
        let mac = toHex(hmacSha256(key, body.toArray()))
        "${body}|${mac}".toArray()
    }

    /**
     * 发送：先检查 MTU 与窗口，再做认证编码。Business 类别在本地就拒绝（与接收侧一致）。
     * tooLarge 时调用方应改走可靠流（计划 §7.1：超限拒绝或显式改走流，不依赖 IP 分片）。
     */
    public func send(peer: NetworkAddress, cls: DatagramClass, payload: Array<UInt8>): DatagramSendResult {
        if (cls == DatagramClass.Business) {
            synchronized(mutex) { business++ }
            return DatagramSendResult.Rejected("认证数据报不承载业务消息，请改走可靠流")
        }
        let allowed = mtu.effectivePayload()
        if (payload.size > allowed) {
            synchronized(mutex) { tooLarge++ }
            return DatagramSendResult.TooLarge(allowed)
        }
        let mySeq = synchronized(mutex) {
            seq++
            seq
        }
        // 编码后的字节也不能超过 MTU
        let bytes = encodeEnvelope(cls, mySeq, payload)
        if (bytes.size > allowed) {
            synchronized(mutex) { tooLarge++ }
            return DatagramSendResult.TooLarge(allowed)
        }
        match (window.tryAcquire(bytes.size)) {
            case WindowAdmission.Admitted(permit) =>
                try {
                    port.send(peer, bytes)
                    DatagramSendResult.Admitted
                } catch (e: Exception) {
                    DatagramSendResult.Rejected(e.message)
                } finally {
                    window.release(permit)
                }
            case WindowAdmission.RetryAfter(ms) =>
                synchronized(mutex) { windowFull++ }
                DatagramSendResult.RetryAfter(ms)
        }
    }

    /** 收到一条 UDP 数据报：解析 → 验签 → 分类/去重/过期 → 交付 */
    private func onDatagram(received: DatagramReceived): Unit {
        let text = try {
            String.fromUtf8(received.payload)
        } catch (_: Exception) {
            synchronized(mutex) { unauthenticated++ }
            return
        }
        let parts = text.split("|")
        if (parts.size != 6) {
            synchronized(mutex) { unauthenticated++ }
            return
        }
        let sender = parts[0]
        let mac = parts[5]
        let body = "${parts[0]}|${parts[1]}|${parts[2]}|${parts[3]}|${parts[4]}"
        let key = match (synchronized(mutex) { keys.get(sender) }) {
            case Some(k) => k
            case None =>
                synchronized(mutex) { unauthenticated++ }
                return
        }
        let expected = toHex(hmacSha256(key, body.toArray()))
        if (expected != mac) {
            synchronized(mutex) { unauthenticated++ }
            return
        }
        let cls = try {
            DatagramClass.parse(parts[1])
        } catch (_: Exception) {
            synchronized(mutex) { unauthenticated++ }
            return
        }
        if (cls == DatagramClass.Business) {
            // 认证通过也不交付业务：数据报不承载业务消息
            synchronized(mutex) { business++ }
            return
        }
        let seqValue = match (Int64.tryParse(parts[2])) {
            case Some(v) => v
            case None =>
                synchronized(mutex) { unauthenticated++ }
                return
        }
        let sentAt = match (Int64.tryParse(parts[3])) {
            case Some(v) => v
            case None =>
                synchronized(mutex) { unauthenticated++ }
                return
        }
        let payload = match (fromHex(parts[4])) {
            case Some(b) => b
            case None =>
                synchronized(mutex) { unauthenticated++ }
                return
        }
        if (payload.size > mtu.effectivePayload()) {
            synchronized(mutex) { tooLarge++ }
            return
        }
        // 去重与过期在同一临界区判定，避免并发接收交错。
        // 不用 `return`（仓颉在闭包里的 return 会返回外层函数），改用标志位。
        let now = datagramWallClockMillis()
        let ttlMs = ttl.toMilliseconds()
        var deliver = true
        synchronized(mutex) {
            let last = seen.get(sender) ?? 0
            if (seqValue <= last) {
                duplicate++
                deliver = false
            } else if (now - sentAt > ttlMs || sentAt - now > ttlMs) {
                // 过期：晚到超过 TTL；时间戳明显超前（超过一个 TTL）也按不可信丢弃
                expired++
                deliver = false
            } else {
                seen[sender] = seqValue
                accepted++
            }
        }
        if (!deliver) {
            return
        }
        let packet = AuthenticatedDatagram(sender, cls, seqValue, payload, received.receivedMono)
        let h = synchronized(mutex) { handler }
        if (let Some(cb) <- h) {
            try {
                cb(packet)
            } catch (_: Exception) {
                // 回调失败不影响通道
            }
        }
    }

    public func stats(): DatagramChannelStats {
        synchronized(mutex) {
            DatagramChannelStats(accepted, unauthenticated, business, expired, duplicate, tooLarge, windowFull)
        }
    }

    /** 模拟路径 MTU 变化（测试/探测反馈）：降低后超限数据报会被拒绝 */
    public func observePathMtu(bytes: Int64): Unit {
        mtu.observePathMtu(bytes)
    }
}
