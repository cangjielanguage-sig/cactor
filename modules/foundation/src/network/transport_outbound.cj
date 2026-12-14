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

class OutboundConnection {
    let address: NetworkAddress
    private let connectTimeout: Duration
    private let idleRetireAfter: Duration
    private let counters: TransportCounters
    private let limits: TcpTransportLimits
    private let onRetire: (OutboundConnection) -> Unit
    private let handshakeOf: () -> Option<TransportHandshake>
    private let securityOf: () -> Option<TransportSecurity>
    private let lock: Mutex = Mutex()
    private let cond: Condition
    private var control: FrameQueue = FrameQueue(4 * 1024, priority: true)
    private var controlSpare: FrameQueue = FrameQueue(4 * 1024, priority: true)
    private var pending: FrameQueue = FrameQueue(64 * 1024)
    private var pendingSpare: FrameQueue = FrameQueue(64 * 1024)
    private var socket: Option<Channel> = None<Channel>
    private var closed: Bool = false
    private var retired: Bool = false
    private var writerDone: Bool = false
    private var writerWaiting: Bool = false

    init(address: NetworkAddress, connectTimeout: Duration, idleRetireAfter: Duration, counters: TransportCounters,
        limits: TcpTransportLimits,
        onRetire: (OutboundConnection) -> Unit, handshakeOf: () -> Option<TransportHandshake>,
        securityOf: () -> Option<TransportSecurity>) {
        this.address = address
        this.connectTimeout = connectTimeout
        this.idleRetireAfter = idleRetireAfter
        this.counters = counters
        this.limits = limits
        this.onRetire = onRetire
        this.handshakeOf = handshakeOf
        this.securityOf = securityOf
        this.cond = synchronized(lock) { lock.condition() }
    }

    func startWriter(): Unit {
        spawn {
            writerLoop()
        }
    }

    /** 追加一帧（不阻塞）；Retired 表示关联已退出，调用方应换一个新关联 */
    func enqueue(frame: Array<UInt8>, priority: Bool): Enqueued {
        synchronized(lock) {
            if (retired) {
                return Enqueued.Retired
            }
            if (closed) {
                return Enqueued.Dropped
            }
            let q = if (priority) { control } else { pending }
            let limit = if (priority) { MAX_CONTROL_PENDING_BYTES } else { MAX_PENDING_BYTES }
            if (q.buf.size + frame.size > limit) {
                return Enqueued.Dropped
            }
            let globalLimit = if (priority) { limits.maxControlPendingBytes } else { limits.maxPendingBytes }
            if (!counters.reserveBytes(frame.size, priority, globalLimit)) {
                return Enqueued.Dropped
            }
            try {
                q.buf.append(frame)
            } catch (e: Exception) {
                counters.releaseBytes(frame.size, priority)
                throw e
            }
            q.frames++
            if (writerWaiting) {
                cond.notifyAll()
            }
            Enqueued.Accepted
        }
    }

    /** 关闭：已连接时等积压写出（最多 1 秒），再关闭 socket；未连接时直接丢弃积压 */
    func close(): Unit {
        let deadline = MonoTime.now() + Duration.second
        let s = synchronized(lock) {
            closed = true
            cond.notifyAll()
            while (!writerDone && MonoTime.now() < deadline) {
                cond.wait(timeout: Duration.millisecond * 10)
            }
            socket
        }
        if (let Some(sock) <- s) {
            closeQuietly({ => sock.close() })
        }
    }

    private func dropFrames(n: Int64, reason: String): Unit {
        if (n > 0) {
            counters.framesDropped.fetchAdd(n)
            dropLog.tryLog({ text => log_transport.warn(text) }, { => "发往 ${address.toString()} 的 ${n} 帧被丢弃：${reason}" })
        }
    }

    /**
     * 取走两条队列中的全部帧；没有数据时等待。
     * 空闲最多等 idleRetireAfter，超时返回 Idle（连接与写线程一并释放）；已关闭且无数据返回 Exit
     */
    private func takeBatch(): Taken {
        let idleDeadline = MonoTime.now() + idleRetireAfter
        synchronized(lock) {
            while (control.frames == 0 && pending.frames == 0 && !closed) {
                if (MonoTime.now() >= idleDeadline) {
                    return Taken.Idle
                }
                writerWaiting = true
                cond.wait(timeout: Duration.millisecond * 100)
                writerWaiting = false
            }
            if (control.frames == 0 && pending.frames == 0) {
                return Taken.Exit
            }
            if (closed && socket.isNone()) {
                // 关闭时还没连上：不再为这批数据去连接
                let n = control.frames + pending.frames
                counters.releaseBytes(control.buf.size, true)
                counters.releaseBytes(pending.buf.size, false)
                control.buf.clear()
                control.frames = 0
                pending.buf.clear()
                pending.frames = 0
                dropFrames(n, "传输已关闭")
                return Taken.Exit
            }
            let c = control
            control = controlSpare
            controlSpare = c
            let p = pending
            pending = pendingSpare
            pendingSpare = p
            Taken.Batch(c, p)
        }
    }

    /** 取走控制队列（分段写普通数据时插队用） */
    private func takeControl(): Option<FrameQueue> {
        synchronized(lock) {
            if (control.frames == 0) {
                return None<FrameQueue>
            }
            // controlSpare 此时一定为空：上一批控制帧已写完并清空
            let c = control
            control = controlSpare
            controlSpare = c
            Some(c)
        }
    }

    private func release(q: FrameQueue): Unit {
        synchronized(lock) {
            counters.releaseBytes(q.buf.size, q.priority)
            q.buf.clear()
            q.frames = 0
        }
    }

    /** 退避等待：新数据不提前结束等待（留到下一次连接尝试），只有关闭会提前结束 */
    private func backoffWait(d: Duration): Unit {
        let deadline = MonoTime.now() + d
        synchronized(lock) {
            while (!closed) {
                let remaining = deadline - MonoTime.now()
                if (remaining <= Duration.Zero) {
                    break
                }
                cond.wait(timeout: remaining)
            }
        }
    }

    /** 空闲时退出；入队与退出在同一把锁下互斥，不会遗失已经准入的帧。 */
    private func tryRetire(): Bool {
        let ok = synchronized(lock) {
            if (control.frames == 0 && pending.frames == 0) {
                retired = true
                true
            } else {
                false
            }
        }
        if (ok) {
            // 先关闭 socket 再归还关联槽，避免空闲回收与新建交叠突破连接预算。
            disconnect()
            onRetire(this)
        }
        ok
    }

    private func connect(): Bool {
        let sock = try {
            let sock = TcpSocket(address.host, UInt16(address.port))
            sock.connect(timeout: connectTimeout)
            sock.noDelay = true
            sock
        } catch (e: Exception) {
            counters.connectFailures.fetchAdd(1)
            counters.consecutiveConnectFailures.fetchAdd(1)
            log_transport.debug("连接 ${address.toString()} 失败: ${e.message}")
            return false
        }
        let s = Channel(sock)
        // 连上了：清零连续失败计数（回退路由据此判断主链路恢复）
        counters.consecutiveConnectFailures.store(0)
        var subject = None<String>
        // 加密握手先于应用层握手：身份与鉴权帧只在加密流上传输
        if (let Some(sec) <- securityOf()) {
            try {
                let secured = sec.secureOutbound(sock, address, connectTimeout)
                s.upgrade(secured)
                subject = try { sec.takePeerSubject() } catch (_: Exception) { None<String> }
                counters.securedConnections.fetchAdd(1)
            } catch (e: Exception) {
                counters.handshakeFailures.fetchAdd(1)
                log_transport.debug("与 ${address.toString()} 的加密握手失败: ${e.message}")
                s.close()
                return false
            }
        }
        if (let Some(h) <- handshakeOf()) {
            // 握手：先发 hello，再在 connectTimeout 内读对端应答并校验（双向鉴权）
            let ok = try {
                s.write(encodeFrame(h.hello(address)))
                s.setReadTimeout(connectTimeout)
                let reply = readFrameLimited(FrameReader(s), MAX_HANDSHAKE_FRAME)
                s.setReadTimeout(None)
                match (reply) {
                    case Some(r) => h.confirmWithPeer(address, r, subject)
                    case None => false
                }
            } catch (e: Exception) {
                log_transport.debug("与 ${address.toString()} 握手失败: ${e.message}")
                false
            }
            if (!ok) {
                counters.handshakeFailures.fetchAdd(1)
                s.close()
                return false
            }
        }
        synchronized(lock) {
            socket = Some(s)
        }
        true
    }

    private func disconnect(): Unit {
        let s = synchronized(lock) {
            let old = socket
            socket = None<Channel>
            old
        }
        if (let Some(sock) <- s) {
            sock.close()
        }
    }

    private func writeAll(q: FrameQueue): Bool {
        if (q.frames == 0) {
            return true
        }
        let sock = synchronized(lock) { socket }
        match (sock) {
            case Some(s) =>
                try {
                    s.write(q.buf.data[0..q.buf.size])
                    counters.writes.fetchAdd(1)
                    true
                } catch (e: Exception) {
                    log_transport.debug("写 ${address.toString()} 失败: ${e}")
                    false
                }
            case None => false
        }
    }

    /** 从 offset 起累计整帧，直到不少于 WRITE_CHUNK_BYTES 或缓冲区末尾，返回段尾（必为帧边界） */
    private static func frameBoundary(buf: ByteBuffer, offset: Int64): Int64 {
        let d = buf.data
        var pos = offset
        while (pos < buf.size && pos - offset < WRITE_CHUNK_BYTES) {
            let len = (Int64(d[pos]) << 24) | (Int64(d[pos + 1]) << 16) | (Int64(d[pos + 2]) << 8) | Int64(d[pos + 3])
            pos += 4 + len
        }
        pos
    }

    /** 普通数据分段写（段在帧边界上），段间先写控制帧 */
    private func writeChunked(p: FrameQueue): Bool {
        let sock = synchronized(lock) { socket }
        let s = match (sock) {
            case Some(x) => x
            case None => return false
        }
        var offset: Int64 = 0
        while (offset < p.buf.size) {
            // 段必须落在帧边界上：控制帧会插在两段之间，切在帧中间会破坏帧流
            let end = frameBoundary(p.buf, offset)
            try {
                s.write(p.buf.data[offset..end])
                counters.writes.fetchAdd(1)
            } catch (e: Exception) {
                log_transport.debug("写 ${address.toString()} 失败: ${e}")
                return false
            }
            offset = end
            if (offset < p.buf.size) {
                if (let Some(c) <- takeControl()) {
                    let ok = writeAll(c)
                    let n = c.frames
                    release(c)
                    if (!ok) {
                        dropFrames(n, "写入失败")
                        return false
                    }
                }
            }
        }
        true
    }

    private func writerLoop(): Unit {
        var backoff = RECONNECT_BACKOFF_MIN
        try {
            while (true) {
                let (c, p) = match (takeBatch()) {
                    case Batch(cq, pq) => (cq, pq)
                    case Idle =>
                        if (tryRetire()) {
                            break
                        }
                        continue
                    case Exit => break
                }
                let connected = synchronized(lock) { socket.isSome() }
                if (!connected && !connect()) {
                    dropFrames(c.frames + p.frames, "连接失败")
                    release(c)
                    release(p)
                    backoffWait(backoff)
                    backoff = if (backoff * 2 > RECONNECT_BACKOFF_MAX) { RECONNECT_BACKOFF_MAX } else { backoff * 2 }
                    continue
                }
                backoff = RECONNECT_BACKOFF_MIN
                // 先写控制帧并立即归还（分段写普通帧时插队的控制帧要用这块备用缓冲），再分段写普通帧
                let okControl = writeAll(c)
                let controlFrames = c.frames
                release(c)
                let okPending = okControl && writeChunked(p)
                if (!okControl || !okPending) {
                    // 写失败：对端多半已关闭（重启），丢弃本批，下一批重新连接
                    dropFrames(if (okControl) { p.frames } else { controlFrames + p.frames }, "写入失败")
                    disconnect()
                }
                release(p)
            }
        } finally {
            let shouldDisconnect = synchronized(lock) {
                // 异常退出也归还已取出的双缓冲批次，防止预算永久耗尽。
                for (q in [control, controlSpare, pending, pendingSpare]) {
                    counters.releaseBytes(q.buf.size, q.priority)
                    q.buf.clear()
                    q.frames = 0
                }
                retired = true
                writerDone = true
                cond.notifyAll()
                closed || retired
            }
            // close() 只等 1 秒：写线程若当时正卡在 connect，连上后由这里关闭
            if (shouldDisconnect) {
                disconnect()
            }
            onRetire(this)
        }
    }
}

/** 帧负载没有在期限内读完：对端过慢或故意慢发，连接要被关闭以归还入站预算 */
