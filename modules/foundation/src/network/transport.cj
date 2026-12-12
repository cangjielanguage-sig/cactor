/*
 * Copyright (c) 2024. All rights reserved.
 * Foundation Layer - 网络传输层
 * 基于 std.net 的 TCP / UDP 字节传输
 *
 * TCP：长度前缀分帧（4 字节大端长度 + 负载），每个入站连接一个读协程；
 *      出站按目标地址建关联（OutboundConnection），连接、重连、写入都在关联的写线程里，send 只入队、永不阻塞
 * UDP：一条消息一个数据报（最大 64KB）
 * 加密（E65）：TCP 连接建立后、握手之前可经 TransportSecurity 升级为加密流（TLS 实现在 cactor_remote，本层不依赖 stdx）
 */
package cactor_foundation.network

import std.sync.*
import std.net.*
import std.time.*
import std.convert.*
import std.collection.*
import std.math.*
import cactor_foundation.logging.{Logger, Logging, LogRateLimiter}

let log_transport: Logger = Logging.logger("cactor_foundation.network.transport")

/**
 * 网络地址
 */
public struct NetworkAddress {
    public let host: String
    public let port: Int32

    public init(host: String, port: Int32) {
        this.host = host
        this.port = port
    }

    public func toString(): String {
        "${host}:${port}"
    }

    /**
     * 解析 "host:port"；缺少端口或端口非法时抛出 IllegalArgumentException
     */
    public static func parse(address: String): NetworkAddress {
        match (address.lastIndexOf(":")) {
            case Some(i) =>
                let host = address[0..i]
                let portText = address[i + 1..]
                match (Int32.tryParse(portText)) {
                    case Some(p) where p >= 0 && p <= 65535 && !host.isEmpty() => NetworkAddress(host, p)
                    case _ => throw IllegalArgumentException("非法的网络地址: ${address}")
                }
            case None => throw IllegalArgumentException("非法的网络地址（缺少端口）: ${address}")
        }
    }
}

/**
 * 网络数据包
 */
public struct NetworkPacket {
    public let targetAddress: String
    public let data: Array<UInt8>
    public let sender: Option<String>

    public init(targetAddress: String, data: Array<UInt8>, sender: Option<String>) {
        this.targetAddress = targetAddress
        this.data = data
        this.sender = sender
    }
}

/**
 * 传输协议
 */
public enum TransportProtocol {
    | TCP
    | UDP
}

/**
 * 连接握手（E7′）：远程层据此交换身份（地址 + 启动标识）并做共享密钥鉴权
 */
public interface TransportHandshake {
    /** 连接方：连上 peer 后发出的第一帧 */
    func hello(peer: NetworkAddress): Array<UInt8>

    /** 接受方：校验第一帧；接受时返回 (应答帧, 对端标识)，拒绝返回 None（连接被断开） */
    func accept(hello: Array<UInt8>): Option<(Array<UInt8>, String)>

    /** 连接方：校验应答帧；返回 false 时断开，本批帧按连接失败丢弃 */
    func confirm(peer: NetworkAddress, reply: Array<UInt8>): Bool

    /**
     * 接受方带安全层身份：subject 是 TLS 对端证书主体，未加密或单向认证时为 None。
     * 默认忽略 subject，看到的仍是旧行为
     */
    func acceptWithPeer(hello: Array<UInt8>, subject: Option<String>): Option<(Array<UInt8>, String)> {
        accept(hello)
    }

    /** 连接方带服务端证书主体；默认忽略 subject */
    func confirmWithPeer(peer: NetworkAddress, reply: Array<UInt8>, subject: Option<String>): Bool {
        confirm(peer, reply)
    }
}

/**
 * 传输加密（E65）：TCP 连接建立后、应用层握手（TransportHandshake）之前，把连接升级为加密流。
 * 基础层只定义接口、不依赖 stdx / OpenSSL；TLS 实现见 cactor_remote.RemoteTls。
 * 两个方法都在该连接自己的协程里调用（出站在关联的写线程，入站在该连接的读协程），可以阻塞到握手完成或超时；
 * 失败抛异常，连接由传输关闭，计入握手失败（出站）/ 握手被拒（入站）
 */
public interface TransportSecurity {
    /** 出站：对已连接的 TCP 连接做客户端加密握手，返回在其上收发的流 */
    func secureOutbound(socket: TcpSocket, peer: NetworkAddress, timeout: Duration): StreamingSocket

    /** 入站：对已接受的 TCP 连接做服务端加密握手，返回在其上收发的流 */
    func secureInbound(socket: TcpSocket, timeout: Duration): StreamingSocket

    /** 描述（日志与诊断），例如 "TLS 1.3 mTLS" */
    func describe(): String

    /**
     * secureInbound 返回的流上对端证书的主体（commonName）。没有证书、单向认证或不支持时返回 None，
     * 调用方必须把 None 当作"身份未知"而不是"已通过"
     */
    func peerSubject(stream: StreamingSocket): Option<String> {
        None<String>
    }
}

/** 入站连接在握手完成时的身份信息，只在连接建立时采集一次。 */
public struct InboundConnection {
    /** 本地连接编号，只在当前传输实例内唯一 */
    public let id: Int64
    /** 握手确认的对端标识（地址#启动标识）；没有握手或失败时为 None */
    public let peer: Option<String>
    /** 对端证书主体；未加密、单向认证或安全层无法提供时为 None */
    public let subject: Option<String>

    public init(id: Int64, peer: Option<String>, subject: Option<String>) {
        this.id = id
        this.peer = peer
        this.subject = subject
    }
}

/**
 * 一条 TCP 连接及其上的收发流：未加密时就是 TCP 连接本身，加密后是 TransportSecurity 返回的流。
 * 读写只由拥有它的协程进行；close 可能来自别的线程（停止传输、隔离对端、重置出站连接），
 * 所以先关原始 TCP 连接：TLS 流的 close 要等阻塞在 read 上的读协程退出（stdx 实测约 1 s），
 * 关底层连接则立即唤醒它（实测 1 ms），之后再关加密流（此时不再阻塞）
 */
public interface NetworkTransport {
    /** 开始监听本地地址 */
    func start(): Unit

    /** 停止监听并关闭所有连接 */
    func stop(): Unit

    /**
     * 发送一条完整消息。TCP 实现只入队、不阻塞：对端不可达或队列满时丢弃并计数，不抛异常；
     * 传输未启动、消息超过帧上限时抛异常
     */
    func send(address: NetworkAddress, data: Array<UInt8>): Unit

    /**
     * 经优先通道发送（控制消息：心跳、gossip、远程层的 $sys）。
     * 默认等同 send；TCP 实现中优先于已积压的普通数据写出（E40）
     */
    func sendPriority(address: NetworkAddress, data: Array<UInt8>): Unit {
        send(address, data)
    }

    /** 设置收到完整消息时的回调 */
    func setDataHandler(handler: (Array<UInt8>) -> Unit): Unit

    /**
     * 设置连接握手（E7′）：连接方连上后先发 hello、读应答并 confirm；接受方先读第一帧 accept，
     * 不通过就断开，帧不会交给数据回调。须在 start 之前设置。默认实现忽略（不支持握手的传输）
     */
    func setHandshake(handshake: TransportHandshake): Unit {}

    /**
     * 设置传输加密（E65）：此后建立的每条连接在握手之前先完成加密握手，明文或证书不通过的连接被断开。
     * 须在 start 之前设置。默认实现抛异常：不支持加密的传输（UDP、测试替身）不能悄悄退回明文
     */
    func setSecurity(security: TransportSecurity): Unit {
        throw UnsupportedException("该传输不支持加密（${security.describe()} 只用于 TCP 传输）")
    }

    /** 断开握手时登记为 peerKey 的全部入站连接（隔离对端用），返回断开的连接数 */
    func closeInboundFrom(peerKey: String): Int64 {
        0
    }

    /** 关闭发往该地址的出站连接，下次发送重新连接并握手 */
    func resetOutbound(address: NetworkAddress): Unit {}

    /**
     * 设置协商后的单帧字节上限（F5，须在 start 之前设置）。
     * TCP 实现：入站长度头超过该值时先写回 GoAway(FrameTooLarge) 再断开，不把超大负载读进内存；
     * 出站发送超过该值时抛 IllegalArgumentException。默认实现忽略（测试替身）。
     */
    func setMaxFrameBytes(maxBytes: Int64): Unit {}

    /** 因入站帧超过 maxFrameBytes 而回 GoAway 并断开的连接数（F5） */
    func goAwaySentCount(): Int64 {
        0
    }

    /** 实际监听地址（绑定端口 0 时返回系统分配的端口） */
    func getLocalAddress(): NetworkAddress

    func isActive(): Bool

    /**
     * 经传输加密建立的连接数（E65）。默认 0；包装型传输（如黑洞注入）必须转发给内层，
     * 否则"包一层测试装饰器"就会让运维看到的加密连接数变成 0，等于把观测能力打回原形
     */
    func securedConnectionCount(): Int64 {
        0
    }

    /** 传输层拒绝的入站连接数（加密握手失败 + 远程层握手被拒） */
    func rejectedConnectionCount(): Int64 {
        0
    }
}

/** 帧大小上限，防止恶意或损坏的长度字段导致内存耗尽 */
public let MAX_FRAME_SIZE: Int64 = 16 * 1024 * 1024
public func encodeFrame(data: Array<UInt8>): Array<UInt8> {
    let n = data.size
    let frame = Array<UInt8>(n + 4, repeat: 0)
    frame[0] = UInt8((n >> 24) & 0xFF)
    frame[1] = UInt8((n >> 16) & 0xFF)
    frame[2] = UInt8((n >> 8) & 0xFF)
    frame[3] = UInt8(n & 0xFF)
    data.copyTo(frame, 0, 4, n)
    frame
}

/** 解码 4 字节大端长度 */
public func decodeLength(header: Array<UInt8>): Int64 {
    (Int64(header[0]) << 24) | (Int64(header[1]) << 16) | (Int64(header[2]) << 8) | Int64(header[3])
}

func closeQuietly(action: () -> Unit): Unit {
    try {
        action()
    } catch (_: Exception) {
        ()
    }
}

/** UDP 单个数据报上限 */
public let MAX_DATAGRAM_SIZE: Int64 = 65507

/**
 * UDP 传输：每条消息一个数据报，不保证送达与顺序
 */
