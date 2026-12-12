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

public class UdpTransport <: NetworkTransport {
    private let requestedAddress: NetworkAddress
    private var boundPort: Int32
    private let isRunning: AtomicBool
    private var dataHandler: Option<(Array<UInt8>) -> Unit>
    private let mutex: Mutex
    private var socket: Option<UdpSocket>

    public init(localAddress: NetworkAddress) {
        this.requestedAddress = localAddress
        this.boundPort = localAddress.port
        this.isRunning = AtomicBool(false)
        this.dataHandler = None
        this.mutex = Mutex()
        this.socket = None
    }

    public func start(): Unit {
        if (!isRunning.compareAndSwap(false, true)) {
            return
        }
        let s = UdpSocket(bindAt: UInt16(requestedAddress.port))
        s.bind()
        if (let Some(addr) <- (s.localAddress as IPSocketAddress)) {
            boundPort = Int32(addr.port)
        }
        synchronized(mutex) {
            socket = Some(s)
        }
        spawn {
            receiveLoop(s)
        }
    }

    public func stop(): Unit {
        if (!isRunning.compareAndSwap(true, false)) {
            return
        }
        let s = synchronized(mutex) {
            let cur = socket
            socket = None
            cur
        }
        if (let Some(sock) <- s) {
            closeQuietly({ => sock.close() })
        }
    }

    public func send(address: NetworkAddress, data: Array<UInt8>): Unit {
        if (data.size > MAX_DATAGRAM_SIZE) {
            throw IllegalArgumentException("UDP 消息过大: ${data.size} 字节，上限 ${MAX_DATAGRAM_SIZE}")
        }
        let s = synchronized(mutex) { socket }
        match (s) {
            case Some(sock) => sock.sendTo(IPSocketAddress(address.host, UInt16(address.port)), data)
            case None => throw IllegalStateException("UDP 传输未启动")
        }
    }

    public func setDataHandler(handler: (Array<UInt8>) -> Unit): Unit {
        synchronized(mutex) {
            dataHandler = Some(handler)
        }
    }

    public func getLocalAddress(): NetworkAddress {
        NetworkAddress(requestedAddress.host, boundPort)
    }

    public func isActive(): Bool {
        isRunning.load()
    }

    private func receiveLoop(s: UdpSocket): Unit {
        let buffer = Array<UInt8>(MAX_DATAGRAM_SIZE, repeat: 0)
        while (isRunning.load()) {
            try {
                let (_, n) = s.receiveFrom(buffer)
                let payload = buffer[0..n].clone()
                let handler = synchronized(mutex) { dataHandler }
                if (let Some(h) <- handler) {
                    try {
                        h(payload)
                    } catch (e: Exception) {
                        log_transport.error("UDP 数据处理回调失败: ${e.message}")
                    }
                }
            } catch (e: Exception) {
                if (isRunning.load()) {
                    log_transport.error("UDP 接收失败: ${e.message}")
                }
            }
        }
    }
}

/**
 * 传输工厂
 */
public class TransportFactory {
    public static func createTcpTransport(address: NetworkAddress): NetworkTransport {
        TcpTransport(address)
    }

    public static func createUdpTransport(address: NetworkAddress): NetworkTransport {
        UdpTransport(address)
    }

    public static func createTransport(protocol: TransportProtocol, address: NetworkAddress): NetworkTransport {
        match (protocol) {
            case TransportProtocol.TCP => createTcpTransport(address)
            case TransportProtocol.UDP => createUdpTransport(address)
        }
    }
}
