/*
 * Copyright (c) 2024. All rights reserved.
 * Foundation Layer - 网络传输层（P2-20 拆分文件）
 *
 * 原 transport.cj（1572 行）按顶层类型拆为同包多个文件，公开 API 不变：
 * - transport.cj         NetworkAddress / 协议与接口（NetworkTransport / TransportHandshake / TransportSecurity）+ 帧编码工具
 * - transport_channel.cj Channel / ByteBuffer / TransportCounters / FrameQueue
 * - transport_outbound.cj OutboundConnection（出站连接：关联、重连、写线程）
 * - transport_frame.cj   FrameReader（入站分帧读取）
 * - transport_tcp.cj     TcpTransport
 * - transport_udp.cj     UdpTransport + TransportFactory
 */
package cactor_foundation.network
import std.sync.*
import std.net.*
import std.time.*
import std.convert.*
import std.collection.*
import std.math.*
import cactor_foundation.logging.{Logger, Logging, LogRateLimiter}

public class TcpTransport <: TransportWithHealth {
    private let requestedAddress: NetworkAddress
    private var boundPort: Int32
    private let isRunning: AtomicBool
    private var dataHandler: Option<(Array<UInt8>) -> Unit>
    private let inboundSequence = AtomicInt64(1)
    private var connectionHandler: Option<((InboundConnection, Array<UInt8>) -> Unit, (Int64) -> Unit)> = None
    private let mutex: Mutex
    private var server: Option<TcpServerSocket>
    private let outbound: HashMap<String, OutboundConnection>
    private let inbound: ArrayList<Channel>
    // 握手通过的入站连接：(连接, 对端标识)，隔离对端时按标识断开
    private let inboundPeers: ArrayList<(Channel, String)> = ArrayList<(Channel, String)>()
    private var handshake: Option<TransportHandshake> = None<TransportHandshake>
    private var security: Option<TransportSecurity> = None<TransportSecurity>
    // F5：协商后的单帧上限（入站超限回 GoAway；出站超限抛异常）。默认沿用全局 16 MiB
    private var maxFrameBytesValue: Int64 = MAX_FRAME_SIZE
    private let goAwaySent = AtomicInt64(0)
    private let connectTimeout: Duration
    private let limits: TcpTransportLimits
    private let outboundRejections = AtomicInt64(0)
    private let inboundRejections = AtomicInt64(0)
    // 包内可调（测试用）：空闲关联多久后退出，已连接关联同样回收
    var idleRetireAfter: Duration = IDLE_RETIRE_AFTER

    // 统计
    private let framesSent: AtomicInt64 = AtomicInt64(0)
    private let framesReceived: AtomicInt64 = AtomicInt64(0)
    private let counters: TransportCounters = TransportCounters()

    public init(localAddress: NetworkAddress, limits!: TcpTransportLimits = TcpTransportLimits()) {
        this(localAddress, Duration.second * 3, limits: limits)
    }

    public init(localAddress: NetworkAddress, connectTimeout: Duration, limits!: TcpTransportLimits = TcpTransportLimits()) {
        this.limits = limits
        this.idleRetireAfter = limits.idleRetireAfter
        this.requestedAddress = localAddress
        this.boundPort = localAddress.port
        this.isRunning = AtomicBool(false)
        this.dataHandler = None
        this.mutex = Mutex()
        this.server = None
        this.outbound = HashMap<String, OutboundConnection>()
        this.inbound = ArrayList<Channel>()
        this.connectTimeout = connectTimeout
    }

    /**
     * 绑定监听端口。同一地址重启时，上一个监听器可能还卡在阻塞的 accept 上没释放描述符
     * （close 与 accept 在不同线程，Darwin 上 close 要等 accept 返回），此时 bind 会先撞上
     * EADDRINUSE；短暂重试即可。持续占用（端口被别的进程监听）仍然失败，不会无限等待。
     */
    private func bindListener(): TcpServerSocket {
        var waited: Int64 = 0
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
                }
                if (attempt == 6) {
                    isRunning.store(false)
                    throw e
                }
                waited = waited + 10 * (attempt + 1)
                sleep(Duration.millisecond * (10 * (attempt + 1)))
            }
        }
        // 循环里的返回值已经覆盖全部路径，这里只为满足编译器的返回检查
        throw IllegalStateException("绑定 ${requestedAddress.toString()} 失败：重试 ${waited} ms 后仍不可用")
    }

    public func start(): Unit {
        if (!isRunning.compareAndSwap(false, true)) {
            return
        }
        let s = bindListener()
        if (let Some(addr) <- (s.localAddress as IPSocketAddress)) {
            boundPort = Int32(addr.port)
        }
        synchronized(mutex) {
            server = Some(s)
        }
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
            let outs = ArrayList<OutboundConnection>()
            for ((_, c) in outbound) {
                outs.add(c)
            }
            outbound.clear()
            let ins = inbound.toArray()
            inbound.clear()
            (srv, outs, ins)
        }
        if (let Some(s) <- srv) {
            closeQuietly({ => s.close() })
        }
        for (c in outs) {
            closeQuietly({ => c.close() })
        }
        for (c in ins) {
            closeQuietly({ => c.close() })
        }
    }

    /**
     * 入队发送（不阻塞、不做网络操作）：对端不可达、连接失败或队列满时丢弃并计数，不抛异常。
     * 传输未启动、消息超过帧上限时抛异常（调用方的编程错误）
     */
    public func send(address: NetworkAddress, data: Array<UInt8>): Unit {
        enqueue(address, data, false)
    }

    /** 优先通道：先于已积压的普通数据写出 */
    public func sendPriority(address: NetworkAddress, data: Array<UInt8>): Unit {
        enqueue(address, data, true)
    }

    private func enqueue(address: NetworkAddress, data: Array<UInt8>, priority: Bool): Unit {
        if (!isRunning.load()) {
            throw IllegalStateException("TCP 传输未启动")
        }
        let limit = synchronized(mutex) { maxFrameBytesValue }
        if (data.size > limit) {
            throw IllegalArgumentException("消息过大: ${data.size} 字节，超过协商上限 ${limit}（FrameTooLarge）")
        }
        let frame = encodeFrame(data)
        // 关联可能恰好因长期连不上而退出：换一个新关联再试一次
        for (_ in 0..2) {
            let conn = match (association(address)) {
                case Some(c) => c
                case None =>
                    outboundRejections.fetchAdd(1)
                    counters.framesDropped.fetchAdd(1)
                    return
            }
            match (conn.enqueue(frame, priority)) {
                case Enqueued.Accepted =>
                    framesSent.fetchAdd(1)
                    return
                case Enqueued.Dropped =>
                    counters.framesDropped.fetchAdd(1)
                    dropLog.tryLog({ text => log_transport.warn(text) }, { =>
                        "发往 ${address.toString()} 的队列已满（${if (priority) { "控制" } else { "普通" }}），丢弃 1 帧"
                    })
                    return
                case Enqueued.Retired => ()
            }
        }
        counters.framesDropped.fetchAdd(1)
    }

    public func setDataHandler(handler: (Array<UInt8>) -> Unit): Unit {
        synchronized(mutex) {
            dataHandler = Some(handler)
            connectionHandler = None
        }
    }

    /** 启动前设置。编号只在当前传输实例中唯一，不能用于认证；证书主体由安全层给出。 */
    public func setConnectionHandler(onFrame: (InboundConnection, Array<UInt8>) -> Unit, onClose: (Int64) -> Unit): Unit {
        synchronized(mutex) {
            if (isRunning.load()) { throw IllegalStateException("请在 TCP 启动前设置连接回调") }
            connectionHandler = Some((onFrame, onClose))
            dataHandler = None
        }
    }

    public func setHandshake(handshake: TransportHandshake): Unit {
        synchronized(mutex) {
            this.handshake = Some(handshake)
        }
    }

    private func currentHandshake(): Option<TransportHandshake> {
        synchronized(mutex) { handshake }
    }

    /** 设置传输加密（E65）。启动后再设置会让已建立的明文连接与新的加密连接并存，所以只允许在 start 之前设置 */
    public func setSecurity(security: TransportSecurity): Unit {
        synchronized(mutex) {
            if (isRunning.load()) {
                throw IllegalStateException("传输加密须在 start 之前设置")
            }
            this.security = Some(security)
        }
    }

    private func currentSecurity(): Option<TransportSecurity> {
        synchronized(mutex) { security }
    }

    /** 经传输加密建立的连接数（出站 + 入站）；未设置加密时恒为 0 */
    public func getSecuredConnections(): Int64 { counters.securedConnections.load() }

    public func securedConnectionCount(): Int64 { counters.securedConnections.load() }

    public func rejectedConnectionCount(): Int64 { counters.handshakeRejected.load() }

    public func closeInboundFrom(peerKey: String): Int64 {
        let victims = synchronized(mutex) {
            let v = ArrayList<Channel>()
            for ((sock, key) in inboundPeers) {
                if (key == peerKey) {
                    v.add(sock)
                }
            }
            inboundPeers.removeIf({ p => p[1] == peerKey })
            v
        }
        for (sock in victims) {
            sock.close()
        }
        victims.size
    }

    /** 设置协商后的单帧上限（F5）。须在 start 之前设置；非法值立即抛异常 */
    public func setMaxFrameBytes(maxBytes: Int64): Unit {
        if (maxBytes <= 0 || maxBytes > MAX_FRAME_SIZE) {
            throw IllegalArgumentException("单帧上限须在 1..${MAX_FRAME_SIZE} 之间: ${maxBytes}")
        }
        synchronized(mutex) {
            if (isRunning.load()) {
                throw IllegalStateException("单帧上限须在 start 之前设置")
            }
            maxFrameBytesValue = maxBytes
        }
    }

    /** 入站超限而回 GoAway 并断开的连接数（F5） */
    public func goAwaySentCount(): Int64 { goAwaySent.load() }

    public func resetOutbound(address: NetworkAddress): Unit {
        let removed = synchronized(mutex) { outbound.remove(address.toString()) }
        if (let Some(c) <- removed) {
            spawn {
                c.close()
            }
        }
    }

    /** 出站握手失败次数（对端应答不通过或超时） */
    public func getHandshakeFailures(): Int64 { counters.handshakeFailures.load() }

    /** 入站握手被拒绝的连接数 */
    public func getRejectedHandshakes(): Int64 { counters.handshakeRejected.load() }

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
        let failures = counters.consecutiveConnectFailures.load()
        if (failures > 0) {
            TransportHealth(false, "连续连接失败 ${failures} 次", failures)
        } else {
            TransportHealth(true, "", 0)
        }
    }

    /**
     * 主动探测到 peer 是否可达：做一次真实的 TCP 连接尝试（用完即弃，不影响既有连接）。
     * 失败累计连续失败次数；成功清零。回退路由用它判断主链路是不是真的不通了。
     */
    public func probeHealth(peer: NetworkAddress, timeout: Duration): TransportHealth {
        try {
            let s = TcpSocket(peer.host, UInt16(peer.port))
            s.connect(timeout: timeout)
            s.close()
            counters.consecutiveConnectFailures.store(0)
            TransportHealth(true, "", 0)
        } catch (e: Exception) {
            let n = counters.consecutiveConnectFailures.fetchAdd(1) + 1
            TransportHealth(false, "连接 ${peer.toString()} 失败: ${e.message}", n)
        }
    }

    /** 已入队的帧数（含之后因连接失败被丢弃的） */
    public func getFramesSent(): Int64 { framesSent.load() }

    public func getFramesReceived(): Int64 { framesReceived.load() }

    /** 没能写出的帧数：队列满、连接失败、写失败、关闭时未连上（E40 起 send 不再抛异常，失败都计在这里） */
    public func getSendFailures(): Int64 { counters.framesDropped.load() }

    /** 同 getSendFailures */
    /** 保留的帧字节含写出批次，不含缓冲容量、编解码临时数组或 socket 缓冲。 */
    public func getPendingBytes(): Int64 { counters.pendingBytes.load() }
    public func getControlPendingBytes(): Int64 { counters.controlBytes.load() }
    public func getByteCapacityRejections(): Int64 { counters.byteRejections.load() }

    /** 入站在途解码字节（所有入站连接合计） */
    public func getInboundPendingBytes(): Int64 { counters.inboundBytes.load() }
    /** 因入站字节预算满额而关闭的连接数 */
    public func getInboundByteRejections(): Int64 { counters.inboundByteRejections.load() }

    /** 帧负载超过 inboundFrameReadTimeout 仍未读完而被关闭的入站连接数 */
    public func getInboundFrameTimeouts(): Int64 { counters.inboundFrameTimeouts.load() }

    public func getDroppedFrames(): Int64 { counters.framesDropped.load() }

    /** 连接失败次数（每次尝试计一次，含退避后的重试） */
    public func getConnectFailures(): Int64 { counters.connectFailures.load() }

    /** 当前出站关联数；空闲时关闭连接并自动归还容量。 */
    public func getAssociationCount(): Int64 {
        synchronized(mutex) { outbound.size }
    }

    /** 出站新目标因实例级容量满额而丢弃的帧数（也计入 getDroppedFrames）。 */
    public func getOutboundCapacityRejections(): Int64 { outboundRejections.load() }

    /** 入站因容量满额关闭的连接数；停止竞争不计入容量拒绝。 */
    public func getInboundCapacityRejections(): Int64 { inboundRejections.load() }

    /** 包含握手中连接的当前入站数。 */
    public func getInboundConnectionCount(): Int64 {
        synchronized(mutex) { inbound.size }
    }

    /** 实际执行的 write 系统调用次数（与 getFramesSent 对比可看出合并效果） */
    public func getSocketWrites(): Int64 {
        counters.writes.load()
    }

    /** 取或建目标地址的关联：只操作内存，不做网络操作 */
    private func association(address: NetworkAddress): Option<OutboundConnection> {
        let key = address.toString()
        let me = this
        let selected: Option<(OutboundConnection, Bool)> = synchronized(mutex) {
            // 与 stop() 的"清空关联表"互斥：停止之后不再建新关联（否则写线程泄漏）
            if (!isRunning.load()) {
                throw IllegalStateException("TCP 传输未启动")
            }
            match (outbound.get(key)) {
                case Some(existing) => Some((existing, false))
                case None =>
                    if (outbound.size >= limits.maxOutboundAssociations) {
                        None<(OutboundConnection, Bool)>
                    } else {
                        let c = OutboundConnection(address, connectTimeout, idleRetireAfter, counters, limits, { retired => me.removeAssociation(retired) },
                            { => me.currentHandshake() }, { => me.currentSecurity() })
                        outbound.add(key, c)
                        Some((c, true))
                    }
            }
        }
        match (selected) {
            case Some((conn, created)) =>
                if (created) { conn.startWriter() }
                Some(conn)
            case None => None<OutboundConnection>
        }
    }

    private func removeAssociation(conn: OutboundConnection): Unit {
        synchronized(mutex) {
            let key = conn.address.toString()
            if (let Some(current) <- outbound.get(key)) {
                if (refEq(current, conn)) {
                    outbound.remove(key)
                }
            }
        }
    }

    private func acceptLoop(s: TcpServerSocket): Unit {
        while (isRunning.load()) {
            try {
                let raw = s.accept()
                raw.noDelay = true
                let client = Channel(raw)
                let admitted = synchronized(mutex) {
                    if (!isRunning.load()) { false }
                    else if (inbound.size >= limits.maxInboundConnections) {
                        inboundRejections.fetchAdd(1)
                        false
                    } else {
                        inbound.add(client)
                        true
                    }
                }
                if (!admitted) {
                    client.close()
                    continue
                }
                // 先占预算，再启动握手协程：慢速握手也不能无限占用连接。
                // 加密握手与应用层握手都在该连接自己的协程里做：慢速或恶意的对端不会卡住 accept
                spawn {
                    readLoop(client)
                }
            } catch (e: Exception) {
                if (isRunning.load()) {
                    log_transport.error("TCP accept 失败: ${e.message}")
                }
            }
        }
    }

    private func readLoop(client: Channel): Unit {
        let header = Array<UInt8>(4, repeat: 0)
        let reader = FrameReader(client)
        var subject = None<String>
        if (let Some(sec) <- currentSecurity()) {
            // 明文连接、证书不通过或握手超时：断开，帧不会交给握手与数据回调
            let ok = try {
                let secured = sec.secureInbound(client.raw, HANDSHAKE_READ_TIMEOUT)
                client.upgrade(secured)
                subject = try { sec.takePeerSubject() } catch (_: Exception) { None<String> }
                counters.securedConnections.fetchAdd(1)
                true
            } catch (e: Exception) {
                log_transport.debug("入站加密握手失败: ${e.message}")
                false
            }
            if (!ok) {
                counters.handshakeRejected.fetchAdd(1)
                synchronized(mutex) {
                    inbound.removeIf({ c => refEq(c, client) })
                }
                client.close()
                return
            }
        }
        if (let Some(h) <- currentHandshake()) {
            if (!acceptHandshake(client, reader, h, subject)) {
                counters.handshakeRejected.fetchAdd(1)
                synchronized(mutex) {
                    inbound.removeIf({ c => refEq(c, client) })
                }
                client.close()
                return
            }
        }
        // 仅在连接建立时复制握手结果，不能从业务帧或后续重连的对端表推断。
        var peer = None<String>
        synchronized(mutex) {
            for ((channel, key) in inboundPeers where refEq(channel, client)) { peer = Some(key) }
        }
        let connection = InboundConnection(inboundSequence.fetchAdd(1), peer, subject)
        let callbacks = synchronized(mutex) { connectionHandler }
        try {
            while (isRunning.load()) {
                if (!reader.readFully(header)) {
                    break
                }
                let len = decodeLength(header)
                let inboundLimit = synchronized(mutex) { maxFrameBytesValue }
                if (len < 0 || len > inboundLimit) {
                    // F5：超限不是静默断开——先回带原因的 GoAway，再优雅关闭（对端不必等到超时）
                    goAwaySent.fetchAdd(1)
                    let reason = "GOAWAY|FrameTooLarge|limit=${inboundLimit}|len=${len}"
                    try {
                        client.write(encodeFrame(reason.toArray()))
                    } catch (_: Exception) {
                        // 对端已关闭：仍然关闭本连接
                    }
                    log_transport.warn("TCP 收到超过协商上限 ${inboundLimit} 的帧长度 ${len}，已回 GoAway(FrameTooLarge) 并关闭连接")
                    break
                }
                // 入站在途字节也要预算：每个连接一次可读 16 MB，连接数上限不能替代字节上限
                if (!counters.reserveInboundBytes(len, limits.maxInboundPendingBytes)) {
                    log_transport.warn("TCP 入站字节预算已满，关闭该入站连接")
                    break
                }
                // 预留之后的每条出路（读到 EOF、读时抛异常、超时、分配失败、回调结束）都恰好归还一次：
                // 对端在帧中途 RST 或停机关闭 socket 时 read 会抛异常，漏还一次就永久少一帧的预算
                var delivered = false
                try {
                    delivered = readAndDeliver(reader, len, connection)
                } finally {
                    counters.releaseInboundBytes(len)
                }
                if (!delivered) {
                    break
                }
            }
        } catch (e: Exception) {
            // 对端断开或传输已停止
            ()
        }
        synchronized(mutex) {
            inbound.removeIf({ c => refEq(c, client) })
            inboundPeers.removeIf({ p => refEq(p[0], client) })
        }
        client.close()
        if (let Some(pair) <- callbacks) { pair[1](connection.id) }
    }

    /** 在帧时限内读完负载并交给回调；对端关闭返回 false，超时与 I/O 异常向上抛出以关闭连接 */
    private func readAndDeliver(reader: FrameReader, len: Int64, connection: InboundConnection): Bool {
        let payload = Array<UInt8>(len, repeat: 0)
        if (len > 0) {
            let deadline = MonoTime.now() + limits.inboundFrameReadTimeout
            let complete = try {
                reader.readFullyBefore(payload, deadline)
            } catch (e: Exception) {
                // 超时可能表现为我们自己的异常，也可能是 socket / TLS 层的超时异常：按期限统一判断
                if (MonoTime.now() >= deadline) {
                    counters.inboundFrameTimeouts.fetchAdd(1)
                    log_transport.warn("TCP 入站帧 ${len} 字节未在 ${limits.inboundFrameReadTimeout} 内读完，关闭该慢速连接")
                }
                throw e
            }
            if (!complete) {
                return false
            }
        }
        framesReceived.fetchAdd(1)
        let (handler, callbacks) = synchronized(mutex) { (dataHandler, connectionHandler) }
        try {
            if (let Some(pair) <- callbacks) {
                pair[0](connection, payload)
            } else if (let Some(h) <- handler) {
                h(payload)
            }
        } catch (e: Exception) {
            log_transport.error("TCP 数据处理回调失败: ${e.message}")
        }
        true
    }

    /** 入站握手：限时读第一帧交给 accept，通过则回应答帧并登记对端标识 */
    private func acceptHandshake(client: Channel, reader: FrameReader, h: TransportHandshake,
        subject: Option<String>): Bool {
        try {
            client.setReadTimeout(HANDSHAKE_READ_TIMEOUT)
            let accepted = match (readFrameLimited(reader, MAX_HANDSHAKE_FRAME)) {
                case Some(first) => h.acceptWithPeer(first, subject)
                case None => None<(Array<UInt8>, String)>
            }
            client.setReadTimeout(None)
            match (accepted) {
                case Some((reply, peerKey)) =>
                    client.write(encodeFrame(reply))
                    synchronized(mutex) {
                        inboundPeers.add((client, peerKey))
                    }
                    true
                case None => false
            }
        } catch (e: Exception) {
            log_transport.debug("入站握手失败: ${e.message}")
            false
        }
    }
}

/** 编码帧：4 字节大端长度 + 负载 */
