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

class FrameReadTimeoutException <: Exception {
    init() {
        super("入站帧负载读取超时")
    }
}

/** 带缓冲的帧读取：一次 read 读入多帧，减少系统调用 */
class FrameReader {
    private let socket: Channel
    private let buffer: Array<UInt8> = Array<UInt8>(64 * 1024, repeat: 0)
    private var start: Int64 = 0
    private var end: Int64 = 0
    // 本次读帧是否设置过 socket 读超时，读完要复位
    private var timeoutArmed: Bool = false

    init(socket: Channel) {
        this.socket = socket
    }

    /** 读满 dst；对端关闭返回 false */
    func readFully(dst: Array<UInt8>): Bool {
        readFullyBefore(dst, None<MonoTime>)
    }

    /**
     * 读满 dst，且必须在 deadline 前读完，否则抛 FrameReadTimeoutException（socket 超时异常原样抛出）。
     * 期限是整帧的总时限而不是单次 read 的超时：对端每隔不到单次超时就挤一个字节，
     * 单次超时永远不触发，却能无限期占住已预留的入站字节。
     * 只在缓冲读空、确实要碰 socket 时才设置超时，整帧已在缓冲里时没有额外系统调用
     */
    func readFullyBefore(dst: Array<UInt8>, deadline: ?MonoTime): Bool {
        try {
            readFullyInner(dst, deadline)
        } finally {
            if (timeoutArmed) {
                timeoutArmed = false
                // 连接可能已被关闭：恢复超时失败无关紧要，读协程随后就会退出
                try {
                    socket.setReadTimeout(None)
                } catch (_: Exception) {
                    ()
                }
            }
        }
    }

    private func armDeadline(deadline: ?MonoTime): Unit {
        if (let Some(d) <- deadline) {
            let left = d - MonoTime.now()
            if (left <= Duration.Zero) {
                throw FrameReadTimeoutException()
            }
            socket.setReadTimeout(left)
            timeoutArmed = true
        }
    }

    private func readFullyInner(dst: Array<UInt8>, deadline: ?MonoTime): Bool {
        var offset: Int64 = 0
        while (offset < dst.size) {
            if (start >= end) {
                armDeadline(deadline)
                // 大块数据直接读入目标，避免二次拷贝
                if (dst.size - offset >= buffer.size) {
                    let n = socket.read(dst[offset..])
                    if (n <= 0) {
                        return false
                    }
                    offset += n
                    continue
                }
                let n = socket.read(buffer)
                if (n <= 0) {
                    return false
                }
                start = 0
                end = n
            }
            let take = min(end - start, dst.size - offset)
            buffer.copyTo(dst, start, offset, take)
            start += take
            offset += take
        }
        true
    }
}

/** TCP 实例级连接预算；数量限制不等于全节点字节预算。 */
public struct TcpTransportLimits {
    public let maxOutboundAssociations: Int64
    public let maxInboundConnections: Int64
    /** 所有出站关联合计，包含排队和正在连接/写出的帧；两种帧分别预算。 */
    public let maxPendingBytes: Int64
    public let maxControlPendingBytes: Int64
    /** 所有入站连接合计的在途解码字节。 */
    public let maxInboundPendingBytes: Int64
    /**
     * 单帧负载从读到帧头起必须读完的总时限。帧头一到就预留了入站字节，
     * 慢速对端若可以无限期慢慢发，就能长期占住预算、让其他连接被拒；超时关闭的是慢连接本身
     */
    public let inboundFrameReadTimeout: Duration
    public let idleRetireAfter: Duration

    public init(maxOutboundAssociations!: Int64 = 256, maxInboundConnections!: Int64 = 256,
        idleRetireAfter!: Duration = Duration.second * 10,
        maxPendingBytes!: Int64 = 256 * 1024 * 1024, maxControlPendingBytes!: Int64 = 16 * 1024 * 1024,
        maxInboundPendingBytes!: Int64 = 64 * 1024 * 1024, inboundFrameReadTimeout!: Duration = Duration.second * 30) {
        if (maxPendingBytes <= 0 || maxControlPendingBytes <= 0) {
            throw IllegalArgumentException("TCP 出站帧字节预算必须为正数")
        }
        if (maxInboundPendingBytes <= 0) {
            throw IllegalArgumentException("TCP 入站帧字节预算必须为正数")
        }
        this.maxPendingBytes = maxPendingBytes
        this.maxControlPendingBytes = maxControlPendingBytes
        this.maxInboundPendingBytes = maxInboundPendingBytes
        if (inboundFrameReadTimeout <= Duration.Zero) {
            throw IllegalArgumentException("TCP 入站帧读取时限必须为正数")
        }
        this.inboundFrameReadTimeout = inboundFrameReadTimeout
        if (maxOutboundAssociations <= 0 || maxInboundConnections <= 0 || idleRetireAfter <= Duration.Zero) {
            throw IllegalArgumentException("TCP 连接预算和空闲期限必须为正数")
        }
        this.maxOutboundAssociations = maxOutboundAssociations
        this.maxInboundConnections = maxInboundConnections
        this.idleRetireAfter = idleRetireAfter
    }
}

/** TCP 传输：按实例限制关联/连接数量，空闲关闭后按需重连。 */
