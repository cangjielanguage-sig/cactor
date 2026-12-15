/*
 * CActor Foundation.Network - 多路流传输（W09，计划 §7.1 QUIC stream 行 / §7.3 建链状态机 / §7.4 交付语义）
 *
 * 定位：把"一条连接承载多条有序字节流"做成可用的传输能力，补齐仓库里"只有一条 TCP 字节流"的缺口。
 * 本机 stdx 1.2.0.1 没有 QUIC 库，因此本实现**不是 QUIC**，也不声称符合 RFC 9000/9001/9221，
 * 更不声称与任何 QUIC 实现互通；它是自研的流复用协议（帧格式见下），对外只暴露"多路有序流"的语义。
 *
 * 线协议（外层仍是仓库统一的 4 字节大端长度前缀；内层负载）：
 *   [0]      帧类型：1=OPEN 2=DATA 3=FIN 4=RESET 5=WINDOW_UPDATE
 *   [1..9]   流号（8 字节大端）：发起方用偶数、接受方用奇数，双方各自分配
 *   [9..]    类型相关数据：DATA 为载荷；RESET 为原因文本；WINDOW_UPDATE 为 8 字节大端信用增量
 *
 * 语义：
 *   - 多路复用：一条 TCP 连接承载多条流，流之间互不阻塞；单条流的 RESET 不影响其它流。
 *   - 流控：信用制。接收方消费数据后返还信用（WINDOW_UPDATE），发送方没有信用时**立即返回 NoCredit**，
 *     不阻塞、不排队（调用方决定等待或改走别的通道）；这与"发送窗口有界、不静默丢弃已确认数据"一致。
 *   - 拥塞：连接级 AIMD 拥塞窗口（见 congestion.cj），信用返还同时作为确认信号；超限返回 CongestionLimited。
 *   - 取消：RESET 只终止本流，本流在途操作被取消，其它流不受影响（"取消后不得再投递副作用"）。
 *   - 认证：可选 TransportSecurity（在会话建立时升级为加密流，握手与应用层握手都在加密流上）。
 *
 * 诚实边界：
 *   - 没有 0-RTT、没有多路径、没有流优先级、没有连接迁移；帧类型只有 5 种。
 *   - 信用返还粒度是"一次交付"，不是包级 ACK；拥塞控制不是 RFC 9002。
 *   - 写是同步的（调用线程直接写 socket，靠写锁保证帧不交错）；没有后台写线程与写队列。
 */
package cactor_foundation.network

import std.sync.*
import std.net.*
import std.time.*
import std.convert.*
import std.collection.*
import cactor_foundation.logging.{Logger, Logging}

let log_stream: Logger = Logging.logger("cactor_foundation.network.stream")

/** 建流帧 */
public let STREAM_FRAME_OPEN: UInt8 = 1
/** 数据帧 */
public let STREAM_FRAME_DATA: UInt8 = 2
/** 发送方结束（半关闭） */
public let STREAM_FRAME_FIN: UInt8 = 3
/** 重置（取消） */
public let STREAM_FRAME_RESET: UInt8 = 4
/** 流控信用返还 */
public let STREAM_FRAME_WINDOW: UInt8 = 5
/**
 * 数据报帧（不可靠、无流控、MTU 受限）：
 * 对应 QUIC DATAGRAM 的语义位置（"连接认证、不保证到达或顺序"），但**不是 RFC 9221 实现**。
 * 只承载可丢弃信息（心跳、位置、可覆盖状态），不承载业务消息。
 */
public let STREAM_FRAME_DATAGRAM: UInt8 = 6
/** 内层帧头长度：1 字节类型 + 8 字节流号 */
public let STREAM_HEADER_BYTES: Int64 = 9

/** 8 字节大端编码（只用于非负数：流号、信用、长度） */
func encodeBe64(value: Int64): Array<UInt8> {
    let out = Array<UInt8>(8, repeat: 0)
    var v = value
    for (i in 0..8) {
        out[7 - i] = UInt8(v % 256)
        v = v / 256
    }
    out
}

/** 8 字节大端解码 */
func decodeBe64(bytes: Array<UInt8>, offset: Int64): Int64 {
    var v: Int64 = 0
    for (i in 0..8) {
        v = v * 256 + Int64(bytes[offset + i])
    }
    v
}

/** 编码一条流帧 */
public func encodeStreamFrame(kind: UInt8, streamId: Int64, body: Array<UInt8>): Array<UInt8> {
    let out = Array<UInt8>(STREAM_HEADER_BYTES + body.size, repeat: 0)
    out[0] = kind
    encodeBe64(streamId).copyTo(out, 0, 1, 8)
    body.copyTo(out, 0, STREAM_HEADER_BYTES, body.size)
    out
}

/** 多路流传输参数 */
public struct StreamTransportOptions {
    public let connectTimeout: Duration
    /** 单流初始信用（字节）：对端建流后授予我们的发送额度 */
    public let initialStreamWindow: Int64
    /** 单帧负载上限 */
    public let maxFrameBytes: Int64
    /** 单会话最大流数 */
    public let maxStreamsPerSession: Int64
    public let initialCwnd: Int64
    public let minCwnd: Int64
    public let mss: Int64
    /** 单条数据报的载荷上限（超过即拒绝，不依赖 IP 分片） */
    public let datagramMaxPayload: Int64

    public init(connectTimeout!: Duration = Duration.second * 3,
        initialStreamWindow!: Int64 = 64 * 1024,
        maxFrameBytes!: Int64 = MAX_FRAME_SIZE,
        maxStreamsPerSession!: Int64 = 1024,
        initialCwnd!: Int64 = 256 * 1024,
        minCwnd!: Int64 = 16 * 1024,
        mss!: Int64 = 1460,
        datagramMaxPayload!: Int64 = 1150) {
        if (initialStreamWindow <= 0 || maxFrameBytes <= 0 || maxStreamsPerSession <= 0) {
            throw IllegalArgumentException("流传输参数必须为正")
        }
        if (initialStreamWindow > maxFrameBytes) {
            throw IllegalArgumentException("初始流窗口不能大于单帧上限")
        }
        this.connectTimeout = connectTimeout
        this.initialStreamWindow = initialStreamWindow
        this.maxFrameBytes = maxFrameBytes
        this.maxStreamsPerSession = maxStreamsPerSession
        if (datagramMaxPayload <= 0) {
            throw IllegalArgumentException("数据报载荷上限必须为正数")
        }
        this.initialCwnd = initialCwnd
        this.minCwnd = minCwnd
        this.mss = mss
        this.datagramMaxPayload = datagramMaxPayload
    }
}

/** 流事件类型 */
public enum StreamEventKind <: ToString & Equatable<StreamEventKind> {
    | Opened
    | Data
    | Fin
    | Reset

    public func toString(): String {
        match (this) {
            case Opened => "opened"
            case Data => "data"
            case Fin => "fin"
            case Reset => "reset"
        }
    }

    public operator func ==(other: StreamEventKind): Bool {
        toString() == other.toString()
    }

    public operator func !=(other: StreamEventKind): Bool {
        !(this == other)
    }
}

/** 投递到流处理器的事件 */
public class StreamEvent {
    public let streamId: Int64
    public let kind: StreamEventKind
    public let payload: Array<UInt8>
    /** RESET 的原因文本（其它事件为空串） */
    public let reason: String

    public init(streamId: Int64, kind: StreamEventKind, payload: Array<UInt8>, reason!: String = "") {
        this.streamId = streamId
        this.kind = kind
        this.payload = payload
        this.reason = reason
    }
}

/** 发送结果 */
public enum StreamSendResult <: ToString {
    | Admitted
    /** 流控：对方还没返还信用，调用方应等待或改走其它通道 */
    | NoCredit
    /** 拥塞窗口用尽 */
    | CongestionLimited
    /** 本端已关闭本流（FIN 之后不能再发） */
    | Closed
    /** 本流已被重置（取消），不得再投递副作用 */
    | Reset
    /** 连接写失败 */
    | Failed
    /** 超过单帧上限 */
    | TooLarge

    public func toString(): String {
        match (this) {
            case Admitted => "admitted"
            case NoCredit => "no-credit"
            case CongestionLimited => "congestion-limited"
            case Closed => "closed"
            case Reset => "reset"
            case Failed => "failed"
            case TooLarge => "too-large"
        }
    }

    public func isAdmitted(): Bool {
        match (this) {
            case Admitted => true
            case _ => false
        }
    }
}

/** 建链失败 */
public class StreamConnectException <: Exception {
    public init(message: String) {
        super(message)
    }
}

/**
 * 一条多路流。所有可变状态都在会话锁下保护；用户回调一律在锁外调用，
 * 避免回调里再发送造成自死锁（仓颉的 Mutex 不可重入）。
 */
public class StreamChannel {
    public let id: Int64
    public let peer: NetworkAddress
    private let session: StreamSession
    private var handler: Option<(StreamEvent) -> Unit> = None
    // 以下状态都在 session.lock 下访问
    private var creditValue: Int64 = 0
    private var closedForSend: Bool = false
    private var peerFinishedValue: Bool = false
    private var resetReasonValue: Option<String> = None
    private var sentBytes: Int64 = 0
    private var receivedBytes: Int64 = 0
    private let operations = CancellationRegistry()

    init(id: Int64, peer: NetworkAddress, session: StreamSession) {
        this.id = id
        this.peer = peer
        this.session = session
    }

    /** 注册事件处理器；同一流只有一个处理器（后注册覆盖先注册） */
    public func onEvent(handler: (StreamEvent) -> Unit): Unit {
        synchronized(session.lock) { this.handler = Some(handler) }
    }

    /** 发送数据：没有信用或拥塞窗口不足时**立即返回**，不阻塞、不排队 */
    public func send(data: Array<UInt8>): StreamSendResult {
        if (data.size > session.transport.maxFrameBytes()) {
            return StreamSendResult.TooLarge
        }
        synchronized(session.lock) {
            if (resetReasonValue.isSome()) {
                return StreamSendResult.Reset
            }
            if (closedForSend) {
                return StreamSendResult.Closed
            }
            if (session.closed) {
                return StreamSendResult.Failed
            }
            if (creditValue < data.size) {
                return StreamSendResult.NoCredit
            }
            if (session.cwnd.available() < data.size) {
                return StreamSendResult.CongestionLimited
            }
            creditValue -= data.size
            session.inFlight += data.size
            session.cwnd.onSend(data.size)
            sentBytes += data.size
        }
        let frame = encodeStreamFrame(STREAM_FRAME_DATA, id, data)
        if (!session.writeFrame(frame)) {
            // 写失败：把已占用的额度还回去（本流随之失效）
            synchronized(session.lock) {
                creditValue += data.size
                session.inFlight -= data.size
                session.cwnd.onAck(data.size)
            }
            return StreamSendResult.Failed
        }
        StreamSendResult.Admitted
    }

    /** 等待直到有可用信用或超时；返回是否拿到信用 */
    public func awaitCredit(timeout: Duration): Bool {
        let deadline = MonoTime.now() + timeout
        synchronized(session.lock) {
            while (creditValue <= 0 && resetReasonValue.isNone() && !session.closed) {
                let left = deadline - MonoTime.now()
                if (left <= Duration.Zero) {
                    return false
                }
                session.waitForChange(left)
            }
            creditValue > 0
        }
    }

    /** 半关闭：不再发送本流（对端仍可发） */
    public func close(): Unit {
        let shouldSend = synchronized(session.lock) {
            if (closedForSend || resetReasonValue.isSome() || session.closed) {
                false
            } else {
                closedForSend = true
                true
            }
        }
        if (shouldSend) {
            session.writeFrame(encodeStreamFrame(STREAM_FRAME_FIN, id, Array<UInt8>()))
        }
    }

    /** 重置本流（取消）：只影响本流，其它流不受影响 */
    public func reset(reason: String): Unit {
        let shouldSend = synchronized(session.lock) {
            if (resetReasonValue.isSome()) {
                false
            } else {
                resetReasonValue = Some(reason)
                true
            }
        }
        if (!shouldSend) {
            return
        }
        // 取消本流在途操作：迟到的副作用不得再投递
        operations.cancelAll()
        session.writeFrame(encodeStreamFrame(STREAM_FRAME_RESET, id, reason.toArray()))
    }

    /** 登记一个在途操作（可被 reset 取消） */
    public func beginOperation(key: String): OperationHandle {
        operations.begin(key)
    }

    /** 取消一个在途操作 */
    public func cancelOperation(key: String): Bool {
        operations.cancel(key)
    }

    /** 本流剩余可用信用（对端授予我们的发送额度） */
    public func credit(): Int64 {
        synchronized(session.lock) { creditValue }
    }

    public func isReset(): Bool {
        synchronized(session.lock) { resetReasonValue.isSome() }
    }

    public func resetReason(): Option<String> {
        synchronized(session.lock) { resetReasonValue }
    }

    /** 对端是否已结束发送 */
    public func peerFinished(): Bool {
        synchronized(session.lock) { peerFinishedValue }
    }

    public func isOpen(): Bool {
        synchronized(session.lock) { !session.closed && resetReasonValue.isNone() && !closedForSend }
    }

    public func bytesSent(): Int64 {
        synchronized(session.lock) { sentBytes }
    }

    public func bytesReceived(): Int64 {
        synchronized(session.lock) { receivedBytes }
    }

    /** 本流在途操作数（诊断） */
    public func pendingOperationCount(): Int64 {
        operations.size()
    }

    // ---- 会话内部使用 ----

    /**
     * 授予发送信用。
     * @param amount 授予的字节数
     * @param consumed true 表示这份额度对应"对端已消费的数据"（同时是拥塞确认）；
     *                 false 表示纯授信（如建流时的初始额度），不参与拥塞确认
     */
    func grantCredit(amount: Int64, consumed!: Bool = true): Unit {
        synchronized(session.lock) {
            creditValue += amount
            if (consumed) {
                session.inFlight -= amount
                if (session.inFlight < 0) {
                    session.inFlight = 0
                }
                session.cwnd.onAck(amount)
            }
        }
        session.notifyChange()
    }

    /** 对端已结束发送 */
    func markPeerFinished(): Unit {
        synchronized(session.lock) { peerFinishedValue = true }
    }

    /** 对端重置了本流：取消在途操作并通知处理器 */
    func markReset(reason: String): Unit {
        synchronized(session.lock) { resetReasonValue = Some(reason) }
        operations.cancelAll()
    }

    /** 取处理器（锁外调用） */
    func eventHandler(): Option<(StreamEvent) -> Unit> {
        synchronized(session.lock) { handler }
    }

    /** 累计接收字节 */
    func countReceived(n: Int64): Unit {
        synchronized(session.lock) { receivedBytes += n }
    }
}

/**
 * 一条会话：一个对端一条 TCP 连接，其上承载多条流。
 */
class StreamSession {
    let peer: NetworkAddress
    let transport: StreamTransport
    let socket: Channel
    let initiator: Bool
    let lock: Mutex = Mutex()
    private let cond: Condition
    private let writeLock: Mutex = Mutex()
    var streams: HashMap<Int64, StreamChannel> = HashMap<Int64, StreamChannel>()
    /** 本端默认（消息通道）流号：发起方 0、接受方 1；两端各自分配，互不冲突 */
    var defaultOutbound: Option<StreamChannel> = None
    /** 对端默认（消息通道）流号：对端发来的数据在这里交付给传输级回调 */
    let remoteDefaultStreamId: Int64
    var nextStreamId: Int64
    var closed: Bool = false
    var inFlight: Int64 = 0
    let cwnd: CongestionWindow

    init(peer: NetworkAddress, transport: StreamTransport, socket: Channel, initiator: Bool,
        cwnd: CongestionWindow) {
        this.peer = peer
        this.transport = transport
        this.socket = socket
        this.initiator = initiator
        this.cwnd = cwnd
        this.cond = synchronized(lock) { lock.condition() }
        // 发起方用偶数流号（0 是它的默认消息通道），接受方用奇数流号（1 是它的默认消息通道）
        this.nextStreamId = if (initiator) { 2 } else { 3 }
        // 对端的默认流号与本端相反：发起方 0 / 接受方 1
        this.remoteDefaultStreamId = if (initiator) { 1 } else { 0 }
    }

    func allocateStreamId(): Int64 {
        synchronized(lock) {
            let id = nextStreamId
            nextStreamId += 2
            id
        }
    }

    func register(channel: StreamChannel): Unit {
        synchronized(lock) { streams[channel.id] = channel }
    }

    /** 本端的默认消息通道流号 */
    func ownDefaultStreamId(): Int64 {
        if (initiator) { 0 } else { 1 }
    }

    /** 创建本端默认消息通道并登记（OPEN 帧由调用方写出） */
    func createDefaultOutbound(): StreamChannel {
        synchronized(lock) {
            match (defaultOutbound) {
                case Some(c) => return c
                case None => ()
            }
            let c = StreamChannel(ownDefaultStreamId(), peer, this)
            streams[c.id] = c
            defaultOutbound = Some(c)
            c
        }
    }

    /** 取本端默认消息通道（没有则创建） */
    func defaultChannel(): StreamChannel {
        synchronized(lock) {
            match (defaultOutbound) {
                case Some(c) => c
                case None =>
                    let c = StreamChannel(ownDefaultStreamId(), peer, this)
                    streams[c.id] = c
                    defaultOutbound = Some(c)
                    c
            }
        }
    }

    func lookup(id: Int64): Option<StreamChannel> {
        synchronized(lock) { streams.get(id) }
    }

    func streamCount(): Int64 {
        synchronized(lock) { streams.size }
    }

    func isClosed(): Bool {
        synchronized(lock) { closed }
    }

    func waitForChange(timeout: Duration): Unit {
        cond.wait(timeout: timeout)
    }

    func notifyChange(): Unit {
        synchronized(lock) { cond.notifyAll() }
    }

    /** 写一帧（帧内完整写出，靠写锁保证多流之间不交错） */
    func writeFrame(frame: Array<UInt8>): Bool {
        synchronized(writeLock) {
            if (synchronized(lock) { closed }) {
                return false
            }
            try {
                socket.write(encodeFrame(frame))
                true
            } catch (e: Exception) {
                log_stream.debug("写 ${peer.toString()} 失败: ${e.message}")
                false
            }
        }
    }

    /** 会话失败：所有流被重置，拥塞窗口记一次超时 */
    func fail(reason: String): Unit {
        let victims = synchronized(lock) {
            if (closed) {
                return
            }
            closed = true
            cond.notifyAll()
            let list = ArrayList<StreamChannel>()
            for ((_, s) in streams) {
                list.add(s)
            }
            list
        }
        cwnd.onTimeout()
        for (s in victims) {
            s.markReset(reason)
            if (let Some(h) <- s.eventHandler()) {
                try {
                    h(StreamEvent(s.id, StreamEventKind.Reset, Array<UInt8>(), reason: reason))
                } catch (e: Exception) {
                    log_stream.error("流处理器失败: ${e.message}")
                }
            }
        }
        closeQuietly({ => socket.close() })
    }

    /** 处理一帧；返回 false 表示会话应当结束 */
    func handleFrame(payload: Array<UInt8>): Bool {
        if (payload.size < STREAM_HEADER_BYTES) {
            log_stream.warn("收到过短的流帧（${payload.size} 字节），忽略")
            return true
        }
        let kind = payload[0]
        let streamId = decodeBe64(payload, 1)
        // 注意：这里用显式比较而不是 match —— 仓颉的 match 对 `let` 全局变量是**绑定模式**
        // 而不是常量模式，写成 `case STREAM_FRAME_OPEN =>` 会让所有帧都命中第一个分支。
        if (kind == STREAM_FRAME_OPEN) {
            handleOpen(streamId, payload[STREAM_HEADER_BYTES..])
        } else if (kind == STREAM_FRAME_DATA) {
            handleData(streamId, payload[STREAM_HEADER_BYTES..])
        } else if (kind == STREAM_FRAME_FIN) {
            handleFin(streamId)
        } else if (kind == STREAM_FRAME_RESET) {
            handleReset(streamId, payload[STREAM_HEADER_BYTES..])
        } else if (kind == STREAM_FRAME_WINDOW) {
            handleWindow(streamId, payload[STREAM_HEADER_BYTES..])
        } else if (kind == STREAM_FRAME_DATAGRAM) {
            handleDatagram(payload[STREAM_HEADER_BYTES..])
        } else {
            // 未知帧类型：跳过而不是断开（扩展帧的兼容处理）
            ()
        }
        true
    }

    /**
     * 对端建流：OPEN 的载荷是"我授予你的初始信用"。
     * 收到后：对端授予我们的信用即时生效，同时我们按同样额度回授一份，双方对称可用。
     */
    private func handleOpen(streamId: Int64, body: Array<UInt8>): Unit {
        let granted = if (body.size >= 8) { decodeBe64(body, 0) } else { 0 }
        var rejected = false
        let channel = synchronized(lock) {
            if (streams.size >= transport.maxStreamsPerSession()) {
                rejected = true
                None<StreamChannel>
            } else {
                match (streams.get(streamId)) {
                    case Some(existing) => Some(existing)
                    case None =>
                        let c = StreamChannel(streamId, peer, this)
                        streams[streamId] = c
                        Some(c)
                }
            }
        }
        if (rejected) {
            log_stream.warn("会话 ${peer.toString()} 的流数已达上限，拒绝新流 ${streamId}")
            return
        }
        match (channel) {
            case Some(c) =>
                // 对端授予我们的信用即时生效（纯授信，不是消费确认）
                if (granted > 0) {
                    c.grantCredit(granted, consumed: false)
                }
                // 双方对称：我们也回授同样额度
                writeFrame(encodeStreamFrame(STREAM_FRAME_WINDOW, streamId,
                    encodeBe64(transport.initialStreamWindow())))
                if (let Some(h) <- transport.acceptHandler()) {
                    try {
                        h(c)
                    } catch (e: Exception) {
                        log_stream.error("入站流处理器失败: ${e.message}")
                    }
                }
            case None => ()
        }
    }

    /** 数据帧：交付给处理器，消费后返还信用 */
    private func handleData(streamId: Int64, data: Array<UInt8>): Unit {
        let channel = lookup(streamId)
        match (channel) {
            case None => return
            case Some(c) =>
                c.countReceived(data.size)
                // 对端的默认消息通道：交给传输级回调；其它流交给流处理器
                if (streamId == remoteDefaultStreamId) {
                    transport.deliverMessage(data)
                }
                if (let Some(h) <- c.eventHandler()) {
                    try {
                        h(StreamEvent(streamId, StreamEventKind.Data, data))
                    } catch (e: Exception) {
                        log_stream.error("流数据处理器失败: ${e.message}")
                    }
                }
                // 消费后返还信用：既是流控也是拥塞信号
                writeFrame(encodeStreamFrame(STREAM_FRAME_WINDOW, streamId, encodeBe64(data.size)))
        }
    }

    private func handleFin(streamId: Int64): Unit {
        let channel = lookup(streamId)
        match (channel) {
            case None => return
            case Some(c) =>
                c.markPeerFinished()
                if (let Some(h) <- c.eventHandler()) {
                    try {
                        h(StreamEvent(streamId, StreamEventKind.Fin, Array<UInt8>()))
                    } catch (e: Exception) {
                        log_stream.error("流处理器失败: ${e.message}")
                    }
                }
        }
    }

    private func handleReset(streamId: Int64, body: Array<UInt8>): Unit {
        let reason = try {
            String.fromUtf8(body)
        } catch (_: Exception) {
            "reset"
        }
        let channel = lookup(streamId)
        match (channel) {
            case None => return
            case Some(c) =>
                c.markReset(reason)
                if (let Some(h) <- c.eventHandler()) {
                    try {
                        h(StreamEvent(streamId, StreamEventKind.Reset, Array<UInt8>(), reason: reason))
                    } catch (e: Exception) {
                        log_stream.error("流处理器失败: ${e.message}")
                    }
                }
        }
    }

    /** 数据报帧：不返还信用、不保证到达与顺序 */
    private func handleDatagram(body: Array<UInt8>): Unit {
        transport.deliverDatagram(body)
    }

    private func handleWindow(streamId: Int64, body: Array<UInt8>): Unit {
        if (body.size < 8) {
            return
        }
        let amount = decodeBe64(body, 0)
        let channel = lookup(streamId)
        match (channel) {
            case None => return
            case Some(c) => c.grantCredit(amount)
        }
    }
}

/**
 * 多路流传输：监听一个本地端口，出站按对端复用连接，入站接受连接并把新流交给处理器。
 */
public class StreamTransport <: TransportWithHealth {
    private let requestedAddress: NetworkAddress
    private var boundPort: Int32
    private let isRunning: AtomicBool
    private let mutex: Mutex = Mutex()
    private var server: Option<TcpServerSocket> = None
    private let outbound: HashMap<String, StreamSession> = HashMap<String, StreamSession>()
    private let inbound: HashMap<Int64, StreamSession> = HashMap<Int64, StreamSession>()
    private var handshake: Option<TransportHandshake> = None
    private var security: Option<TransportSecurity> = None
    private var acceptHandlerValue: Option<(StreamChannel) -> Unit> = None
    private var dataHandlerValue: Option<(Array<UInt8>) -> Unit> = None
    private var datagramHandlerValue: Option<(Array<UInt8>) -> Unit> = None
    private let options: StreamTransportOptions
    private let inboundSequence = AtomicInt64(1)
    private let sessionsOpened = AtomicInt64(0)
    private let streamsOpened = AtomicInt64(0)
    private let droppedMessages = AtomicInt64(0)
    private let datagramsSent = AtomicInt64(0)
    // 连续探测失败次数（成功清零）：回退路由据此判断主链路是否真的不通
    private let consecutiveProbeFailures = AtomicInt64(0)

    public init(localAddress: NetworkAddress, options!: StreamTransportOptions = StreamTransportOptions()) {
        this.requestedAddress = localAddress
        this.boundPort = localAddress.port
        this.isRunning = AtomicBool(false)
        this.options = options
    }

    public func maxFrameBytes(): Int64 {
        options.maxFrameBytes
    }

    public func initialStreamWindow(): Int64 {
        options.initialStreamWindow
    }

    public func maxStreamsPerSession(): Int64 {
        options.maxStreamsPerSession
    }

    public func acceptHandler(): Option<(StreamChannel) -> Unit> {
        synchronized(mutex) { acceptHandlerValue }
    }

    /** 设置入站流处理器（须在 start 之前） */
    /** 传输级消息回调：只收到默认消息通道（流 0/1）上的数据 */
    public func setDataHandler(handler: (Array<UInt8>) -> Unit): Unit {
        synchronized(mutex) { dataHandlerValue = Some(handler) }
    }

    /** 数据报回调：收到不可靠数据报（连接级认证已由传输层保证） */
    public func setDatagramHandler(handler: (Array<UInt8>) -> Unit): Unit {
        synchronized(mutex) { datagramHandlerValue = Some(handler) }
    }

    /** 交付数据报到传输级回调（锁外调用） */
    func deliverDatagram(payload: Array<UInt8>): Unit {
        let h = synchronized(mutex) { datagramHandlerValue }
        if (let Some(cb) <- h) {
            try {
                cb(payload)
            } catch (e: Exception) {
                log_stream.error("数据报回调失败: ${e.message}")
            }
        }
    }

    /**
     * 发送一条数据报：不可靠、不排队、**超 MTU 直接拒绝**（不依赖 IP 分片）。
     * 发送方必须已经建立会话（会话本身即连接级认证）。
     */
    public func sendDatagram(address: NetworkAddress, payload: Array<UInt8>): DatagramSendResult {
        if (payload.size > options.datagramMaxPayload) {
            return DatagramSendResult.TooLarge(options.datagramMaxPayload)
        }
        let session = getOrConnect(address)
        let frame = encodeStreamFrame(STREAM_FRAME_DATAGRAM, 0, payload)
        if (!session.writeFrame(frame)) {
            return DatagramSendResult.Rejected("连接写入失败")
        }
        datagramsSent.fetchAdd(1)
        DatagramSendResult.Admitted
    }

    /** 交付消息到传输级回调（锁外调用） */
    func deliverMessage(payload: Array<UInt8>): Unit {
        let h = synchronized(mutex) { dataHandlerValue }
        if (let Some(cb) <- h) {
            try {
                cb(payload)
            } catch (e: Exception) {
                log_stream.error("传输级消息回调失败: ${e.message}")
            }
        }
    }

    public func setStreamAcceptHandler(handler: (StreamChannel) -> Unit): Unit {
        synchronized(mutex) {
            if (isRunning.load()) {
                throw IllegalStateException("请在流传输启动前设置入站流处理器")
            }
            acceptHandlerValue = Some(handler)
        }
    }

    /** 设置应用层握手（须在 start 之前） */
    public func setHandshake(handshake: TransportHandshake): Unit {
        synchronized(mutex) {
            if (isRunning.load()) {
                throw IllegalStateException("请在流传输启动前设置握手")
            }
            this.handshake = Some(handshake)
        }
    }

    /** 设置传输加密（须在 start 之前）：会话建立时升级为加密流 */
    public func setSecurity(security: TransportSecurity): Unit {
        synchronized(mutex) {
            if (isRunning.load()) {
                throw IllegalStateException("请在流传输启动前设置加密")
            }
            this.security = Some(security)
        }
    }

    public func start(): Unit {
        if (!isRunning.compareAndSwap(false, true)) {
            return
        }
        let s = bindListener()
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
        let (srv, outs, ins) = synchronized(mutex) {
            let srv = server
            server = None
            let outs = ArrayList<StreamSession>()
            for ((_, s) in outbound) {
                outs.add(s)
            }
            outbound.clear()
            let ins = ArrayList<StreamSession>()
            for ((_, s) in inbound) {
                ins.add(s)
            }
            inbound.clear()
            (srv, outs, ins)
        }
        if (let Some(s) <- srv) {
            closeQuietly({ => s.close() })
        }
        for (s in outs) {
            s.fail("传输已停止")
        }
        for (s in ins) {
            s.fail("传输已停止")
        }
    }

    public func getLocalAddress(): NetworkAddress {
        NetworkAddress(requestedAddress.host, boundPort)
    }

    public func isActive(): Bool {
        isRunning.load()
    }

    /** 本传输自身的健康状态（不产生网络流量） */
    public func health(): TransportHealth {
        if (!isRunning.load()) {
            return TransportHealth(false, "传输未启动", 0)
        }
        let failures = consecutiveProbeFailures.load()
        if (failures > 0) {
            TransportHealth(false, "连续探测失败 ${failures} 次", failures)
        } else {
            TransportHealth(true, "", 0)
        }
    }

    /**
     * 主动探测对端是否可达：做一次真实 TCP 连接尝试（用完即弃）。
     * 只验证"对端监听端口在不在"，不代表多路流握手一定成功（握手仍由传输层自己做）。
     */
    public func probeHealth(peer: NetworkAddress, timeout: Duration): TransportHealth {
        try {
            let s = TcpSocket(peer.host, UInt16(peer.port))
            s.connect(timeout: timeout)
            s.close()
            consecutiveProbeFailures.store(0)
            TransportHealth(true, "", 0)
        } catch (e: Exception) {
            let n = consecutiveProbeFailures.fetchAdd(1) + 1
            TransportHealth(false, "连接 ${peer.toString()} 失败: ${e.message}", n)
        }
    }

    public func sessionCount(): Int64 {
        synchronized(mutex) {
            outbound.size + inbound.size
        }
    }

    public func streamsOpenedCount(): Int64 {
        streamsOpened.load()
    }

    public func sessionsOpenedCount(): Int64 {
        sessionsOpened.load()
    }

    /**
     * 发送一条消息：走该对端的默认消息通道（流 0/1）。
     * 与 TCP 的"只入队、不阻塞"不同，本实现是同步写：没有流控信用时最多等待 200 ms，
     * 仍无信用则丢弃并计数（不静默丢弃已确认提交由上层负责）。
     */
    public func send(address: NetworkAddress, data: Array<UInt8>): Unit {
        if (data.size > options.maxFrameBytes) {
            throw IllegalArgumentException("消息过大: ${data.size} 字节，超过上限 ${options.maxFrameBytes}")
        }
        let session = getOrConnect(address)
        let channel = session.defaultChannel()
        match (channel.send(data)) {
            case StreamSendResult.Admitted => ()
            case StreamSendResult.NoCredit =>
                // 对方还没返还信用：短暂等待后重试一次，仍无信用则丢弃并计数
                if (channel.awaitCredit(Duration.millisecond * 200)) {
                    if (!channel.send(data).isAdmitted()) {
                        droppedMessages.fetchAdd(1)
                    }
                } else {
                    droppedMessages.fetchAdd(1)
                }
            case _ => droppedMessages.fetchAdd(1)
        }
    }

    /** 优先通道：本实现没有独立的优先队列，默认消息通道的拥塞与流控语义相同 */
    public func sendPriority(address: NetworkAddress, data: Array<UInt8>): Unit {
        send(address, data)
    }

    /** 因流控/拥塞被丢弃的消息数 */
    public func droppedMessageCount(): Int64 {
        droppedMessages.load()
    }

    /** 已发出的数据报数 */
    public func datagramSentCount(): Int64 {
        datagramsSent.load()
    }

    /**
     * 打开一条出站流：复用（或建立）与该对端的会话。
     * 建连失败抛 StreamConnectException（调用方决定重试或改走其它通道）。
     */
    public func openStream(peer: NetworkAddress): StreamChannel {
        let session = getOrConnect(peer)
        let id = session.allocateStreamId()
        let channel = StreamChannel(id, peer, session)
        session.register(channel)
        streamsOpened.fetchAdd(1)
        // 建流帧：载荷带上"我们授予对方的初始信用"，对方据此立即给我们授信
        if (!session.writeFrame(encodeStreamFrame(STREAM_FRAME_OPEN, id,
            encodeBe64(options.initialStreamWindow)))) {
            throw StreamConnectException("向 ${peer.toString()} 发送建流帧失败")
        }
        channel
    }

    /** 主动断开与某对端的会话（其它流随之失效） */
    public func closeSession(peer: NetworkAddress): Unit {
        let removed = synchronized(mutex) { outbound.remove(peer.toString()) }
        if (let Some(s) <- removed) {
            s.fail("会话已关闭")
        }
    }

    private func bindListener(): TcpServerSocket {
        for (attempt in 0..7) {
            let s = TcpServerSocket(bindAt: UInt16(requestedAddress.port))
            s.reuseAddress = true
            try {
                s.bind()
                return s
            } catch (e: SocketException) {
                try {
                    s.close()
                } catch (_: Exception) {
                    ()
                }
                if (attempt == 6) {
                    isRunning.store(false)
                    throw e
                }
                sleep(Duration.millisecond * (10 * (attempt + 1)))
            }
        }
        throw IllegalStateException("绑定 ${requestedAddress.toString()} 失败")
    }

    /** 取或建立出站会话 */
    private func getOrConnect(peer: NetworkAddress): StreamSession {
        let key = peer.toString()
        let existing = synchronized(mutex) { outbound.get(key) }
        match (existing) {
            case Some(s) where !s.isClosed() => return s
            case _ => ()
        }
        let session = connect(peer)
        let winner = synchronized(mutex) {
            match (outbound.get(key)) {
                case Some(s) where !s.isClosed() =>
                    false
                case _ =>
                    outbound[key] = session
                    true
            }
        }
        if (!winner) {
            // 并发建连：别人先建好，关闭自己这条
            session.fail("会话已被其它连接取代")
            let other = synchronized(mutex) { outbound.get(key) }
            match (other) {
                case Some(s) => return s
                case None => throw StreamConnectException("与 ${peer.toString()} 建立会话失败")
            }
        }
        sessionsOpened.fetchAdd(1)
        session
    }

    /** 建立一条出站会话：连接 → 可选加密 → 可选握手 → 启动读协程 */
    private func connect(peer: NetworkAddress): StreamSession {
        let sock = try {
            let s = TcpSocket(peer.host, UInt16(peer.port))
            s.connect(timeout: options.connectTimeout)
            s.noDelay = true
            s
        } catch (e: Exception) {
            throw StreamConnectException("连接 ${peer.toString()} 失败: ${e.message}")
        }
        let channel = Channel(sock)
        let sec = synchronized(mutex) { security }
        if (let Some(sec) <- sec) {
            try {
                let secured = sec.secureOutbound(sock, peer, options.connectTimeout)
                channel.upgrade(secured)
            } catch (e: Exception) {
                channel.close()
                throw StreamConnectException("与 ${peer.toString()} 的加密握手失败: ${e.message}")
            }
        }
        let hs = synchronized(mutex) { handshake }
        if (let Some(h) <- hs) {
            try {
                channel.write(encodeFrame(h.hello(peer)))
                channel.setReadTimeout(options.connectTimeout)
                let reply = readFrameLimited(FrameReader(channel), MAX_HANDSHAKE_FRAME)
                channel.setReadTimeout(None)
                let ok = match (reply) {
                    case Some(r) => h.confirm(peer, r)
                    case None => false
                }
                if (!ok) {
                    channel.close()
                    throw StreamConnectException("与 ${peer.toString()} 的握手被拒")
                }
            } catch (e: StreamConnectException) {
                throw e
            } catch (e: Exception) {
                channel.close()
                throw StreamConnectException("与 ${peer.toString()} 的握手失败: ${e.message}")
            }
        }
        let cwnd = CongestionWindow(options.initialCwnd, options.minCwnd, options.mss)
        let session = StreamSession(peer, this, channel, true, cwnd)
        // 建默认消息通道（流 0）：双方各自建一条，承载传输级消息
        let def = session.createDefaultOutbound()
        session.writeFrame(encodeStreamFrame(STREAM_FRAME_OPEN, def.id, Array<UInt8>()))
        spawn {
            readLoop(session)
        }
        session
    }

    private func acceptLoop(s: TcpServerSocket): Unit {
        while (isRunning.load()) {
            try {
                let raw = s.accept()
                raw.noDelay = true
                let channel = Channel(raw)
                spawn {
                    serveInbound(channel)
                }
            } catch (e: Exception) {
                if (isRunning.load()) {
                    log_stream.error("流传输 accept 失败: ${e.message}")
                }
            }
        }
    }

    /** 入站会话：可选加密 → 可选握手 → 登记 → 读协程 */
    private func serveInbound(channel: Channel): Unit {
        let sec = synchronized(mutex) { security }
        if (let Some(sec) <- sec) {
            try {
                let secured = sec.secureInbound(channel.raw, options.connectTimeout)
                channel.upgrade(secured)
            } catch (e: Exception) {
                log_stream.debug("入站加密握手失败: ${e.message}")
                channel.close()
                return
            }
        }
        let hs = synchronized(mutex) { handshake }
        if (let Some(h) <- hs) {
            try {
                channel.setReadTimeout(options.connectTimeout)
                let first = readFrameLimited(FrameReader(channel), MAX_HANDSHAKE_FRAME)
                channel.setReadTimeout(None)
                let accepted = match (first) {
                    case Some(f) => h.accept(f)
                    case None => None<(Array<UInt8>, String)>
                }
                match (accepted) {
                    case Some((reply, _)) => channel.write(encodeFrame(reply))
                    case None =>
                        channel.close()
                        return
                }
            } catch (e: Exception) {
                log_stream.debug("入站握手失败: ${e.message}")
                channel.close()
                return
            }
        }
        // 对端地址：连接建立后即可知（未加密时是 socket 远端地址）
        let peer = remoteAddress(channel)
        let cwnd = CongestionWindow(options.initialCwnd, options.minCwnd, options.mss)
        let session = StreamSession(peer, this, channel, false, cwnd)
        // 接受方建自己的默认消息通道（流 1）
        let def = session.createDefaultOutbound()
        session.writeFrame(encodeStreamFrame(STREAM_FRAME_OPEN, def.id, Array<UInt8>()))
        let id = inboundSequence.fetchAdd(1)
        synchronized(mutex) { inbound[id] = session }
        sessionsOpened.fetchAdd(1)
        readLoop(session)
    }

    /** 取连接的对端地址（失败时用占位地址，握手仍会校验身份） */
    private func remoteAddress(channel: Channel): NetworkAddress {
        try {
            match (channel.raw.remoteAddress as IPSocketAddress) {
                case Some(addr) => NetworkAddress(addr.address.toString(), Int32(addr.port))
                case None => NetworkAddress("0.0.0.0", 0)
            }
        } catch (_: Exception) {
            NetworkAddress("0.0.0.0", 0)
        }
    }

    private func readLoop(session: StreamSession): Unit {
        let reader = FrameReader(session.socket)
        while (!session.isClosed()) {
            // 对端关闭时读会抛 SocketException（正常结束路径），不必向上冒泡
            let frame = try {
                readFrameLimited(reader, options.maxFrameBytes)
            } catch (e: Exception) {
                None<Array<UInt8>>
            }
            match (frame) {
                case Some(payload) =>
                    try {
                        if (!session.handleFrame(payload)) {
                            break
                        }
                    } catch (e: Exception) {
                        log_stream.error("处理流帧失败: ${e.message}")
                        break
                    }
                case None => break
            }
        }
        session.fail("连接已关闭")
        // 会话结束后从表里摘除：先收集键再删除，避免在遍历中修改
        synchronized(mutex) {
            let inboundKeys = ArrayList<Int64>()
            for ((id, s) in inbound) {
                if (refEq(s, session)) {
                    inboundKeys.add(id)
                }
            }
            for (id in inboundKeys) {
                inbound.remove(id)
            }
            let outboundKeys = ArrayList<String>()
            for ((k, s) in outbound) {
                if (refEq(s, session)) {
                    outboundKeys.add(k)
                }
            }
            for (k in outboundKeys) {
                outbound.remove(k)
            }
        }
    }
}
