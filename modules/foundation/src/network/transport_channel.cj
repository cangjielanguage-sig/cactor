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

class Channel {
    let raw: TcpSocket
    private let lock = Mutex()
    private var stream: StreamingSocket
    private var secured: Bool = false

    init(raw: TcpSocket) {
        this.raw = raw
        this.stream = raw
    }

    /** 换成加密流（在发布给其他线程使用之前、由拥有它的协程调用） */
    func upgrade(s: StreamingSocket): Unit {
        synchronized(lock) {
            stream = s
            secured = true
        }
    }

    func isSecured(): Bool {
        synchronized(lock) { secured }
    }

    func read(buf: Array<UInt8>): Int64 {
        stream.read(buf)
    }

    func write(data: Array<UInt8>): Unit {
        stream.write(data)
    }

    func setReadTimeout(t: ?Duration): Unit {
        stream.readTimeout = t
    }

    func close(): Unit {
        let (s, sec) = synchronized(lock) { (stream, secured) }
        closeQuietly({ => raw.close() })
        if (sec) {
            closeQuietly({ => s.close() })
        }
    }
}

/** 握手帧的长度上限：握手只有一行文本，防止未鉴权的对端用超大长度字段耗尽内存 */
public let MAX_HANDSHAKE_FRAME: Int64 = 4096
/** 接受方等待第一帧的时限：防止不发握手的连接一直占着读协程 */
public let HANDSHAKE_READ_TIMEOUT: Duration = Duration.second * 5

/** 从 reader 读一帧（限长）；对端关闭或长度非法返回 None */
func readFrameLimited(reader: FrameReader, maxLen: Int64): Option<Array<UInt8>> {
    let header = Array<UInt8>(4, repeat: 0)
    if (!reader.readFully(header)) {
        return None<Array<UInt8>>
    }
    let len = decodeLength(header)
    if (len < 0 || len > maxLen) {
        return None<Array<UInt8>>
    }
    let payload = Array<UInt8>(len, repeat: 0)
    if (len > 0 && !reader.readFully(payload)) {
        return None<Array<UInt8>>
    }
    Some(payload)
}

/**
 * 网络传输接口
 */
class ByteBuffer {
    var data: Array<UInt8>
    var size: Int64 = 0

    init(capacity: Int64) {
        this.data = Array<UInt8>(capacity, repeat: 0)
    }

    func append(bytes: Array<UInt8>): Unit {
        let need = size + bytes.size
        if (need > data.size) {
            var cap = data.size * 2
            while (cap < need) {
                cap *= 2
            }
            let grown = Array<UInt8>(cap, repeat: 0)
            data.copyTo(grown, 0, 0, size)
            data = grown
        }
        bytes.copyTo(data, 0, size, bytes.size)
        size = need
    }

    func clear(): Unit {
        size = 0
        // 偶尔出现的大批量不要一直占着内存
        if (data.size > 1024 * 1024) {
            data = Array<UInt8>(64 * 1024, repeat: 0)
        }
    }
}

/** 单个目标地址允许积压的普通数据上限，超过后丢弃新帧并计数（不阻塞发送方） */
public let MAX_PENDING_BYTES: Int64 = 64 * 1024 * 1024
/** 单个目标地址允许积压的控制数据上限（优先通道） */
public let MAX_CONTROL_PENDING_BYTES: Int64 = 4 * 1024 * 1024
/** 普通数据每次 write 的上限：两段之间先写控制帧，控制消息最多等一段 */
let WRITE_CHUNK_BYTES: Int64 = 256 * 1024
/** 连接失败后的退避：100 ms 起翻倍，封顶 5 s，连上后复位 */
let RECONNECT_BACKOFF_MIN: Duration = Duration.millisecond * 100
let RECONNECT_BACKOFF_MAX: Duration = Duration.second * 5
/** 空闲且没有待发数据超过这个时长，连接关闭、关联退出并从传输中移除。 */
let IDLE_RETIRE_AFTER: Duration = Duration.second * 10

// 丢帧可能成批出现：每 5 分钟逐条记前 10 条
let dropLog: LogRateLimiter = LogRateLimiter(10, Duration.minute * 5)

/** 关联的统计，由 TcpTransport 持有、各关联共享 */
class TransportCounters {
    let pendingBytes = AtomicInt64(0)
    let controlBytes = AtomicInt64(0)
    let byteRejections = AtomicInt64(0)
    // 入站正在解码的帧字节：所有入站连接合计
    let inboundBytes = AtomicInt64(0)
    let inboundByteRejections = AtomicInt64(0)

    func reserveBytes(n: Int64, priority: Bool, limit: Int64): Bool {
        let used = if (priority) { controlBytes } else { pendingBytes }
        while (true) {
            let old = used.load()
            if (n > limit - old) {
                byteRejections.fetchAdd(1)
                return false
            }
            if (used.compareAndSwap(old, old + n)) { return true }
        }
        false
    }

    func releaseBytes(n: Int64, priority: Bool): Unit {
        if (priority) { controlBytes.fetchSub(n) } else { pendingBytes.fetchSub(n) }
    }

    /** 入站帧字节预算：满额时拒绝该连接（对端要么超发，要么慢到我们读不过来） */
    func reserveInboundBytes(n: Int64, limit: Int64): Bool {
        while (true) {
            let old = inboundBytes.load()
            if (n > limit - old) {
                inboundByteRejections.fetchAdd(1)
                return false
            }
            if (inboundBytes.compareAndSwap(old, old + n)) { return true }
        }
        false
    }

    func releaseInboundBytes(n: Int64): Unit {
        inboundBytes.fetchSub(n)
    }
    // 帧负载没能在 inboundFrameReadTimeout 内读完而被关闭的入站连接数（慢速/恶意对端）
    let inboundFrameTimeouts = AtomicInt64(0)
    let framesDropped = AtomicInt64(0)
    let connectFailures = AtomicInt64(0)
    /** 连续连接失败次数（成功连上后清零）：回退路由据此判断主链路是否真的不通 */
    let consecutiveConnectFailures = AtomicInt64(0)
    let writes = AtomicInt64(0)
    // 出站握手失败（对端应答不通过或超时）
    let handshakeFailures = AtomicInt64(0)
    // 入站握手被拒绝（第一帧不通过、超时或非法；加密握手失败，如明文连接或证书不通过）
    let handshakeRejected = AtomicInt64(0)
    // 经 TransportSecurity 建立的加密连接数（出站 + 入站）
    let securedConnections = AtomicInt64(0)
}

/** 入队结果 */
enum Enqueued {
    | Accepted
    | Dropped
    | Retired
}

/** 写线程取批次的结果 */
enum Taken {
    | Batch(FrameQueue, FrameQueue)
    | Idle
    | Exit
}

/** 一组已编码的帧：字节缓冲 + 帧数（连接失败时按帧计丢弃） */
class FrameQueue {
    var buf: ByteBuffer
    var frames: Int64 = 0

    let priority: Bool
    init(capacity: Int64, priority!: Bool = false) {
        this.priority = priority
        this.buf = ByteBuffer(capacity)
    }
}

/**
 * 出站关联：一个目标地址一个，对标 Akka Artery 的 Association（N1 / E40）。
 *
 * - 发送方只把帧追加到队列并唤醒写线程，**从不做网络操作、从不阻塞**：
 *   连接、重连、写入都在关联自己的写线程里完成。黑洞节点只拖住它自己的写线程。
 * - 两条队列：控制帧（优先通道，远程层 $sys、集群心跳与 gossip）与普通帧。
 *   写线程先写控制帧；普通数据按 WRITE_CHUNK_BYTES 分段写，段间再检查控制队列。
 * - 队列有界：超过上限丢弃新帧并计数（与 Akka 出站队列满时丢弃一致）。
 * - 连接失败：本批帧丢弃并计数（至多一次；需要可靠的由远程层的可靠投递重发），按指数退避重连。
 * - 空闲超过 idleRetireAfter：关闭连接、写线程退出，下次发送重新建立。
 * - 写失败：关闭连接，下一批重新连接（对端重启后自动恢复）。
 */
