/* CActor Foundation.Network - 保留来源的 UDP 数据报与传输工厂。 */
package cactor_foundation.network

import std.sync.*
import std.net.*
import std.time.*

/** local 是实际绑定端点，通配绑定时不能据此推断目的网卡。remote 不代表认证身份。 */
public struct DatagramReceived {
    public let remote: NetworkAddress
    public let local: NetworkAddress
    public let payload: Array<UInt8>
    public let receivedMono: MonoTime
    public let truncated: Option<Bool>

    public init(remote: NetworkAddress, local: NetworkAddress, payload: Array<UInt8>, receivedMono: MonoTime,
        truncated: Option<Bool>) {
        this.remote = remote
        this.local = local
        this.payload = payload
        this.receivedMono = receivedMono
        this.truncated = truncated
    }
}

/** 与 setDataHandler 共用一个回调槽，最后一次注册生效。 */
public interface DatagramPort <: NetworkTransport {
    func setDatagramHandler(handler: (DatagramReceived) -> Unit): Unit
}

public class UdpTransport <: DatagramPort {
    private let requestedAddress: NetworkAddress
    private var local: NetworkAddress
    private var handler: Option<(DatagramReceived) -> Unit> = None
    private let mutex = Mutex()
    private var socket: Option<UdpSocket> = None
    private var generation: Int64 = 0
    private var reader: Option<Future<Unit>> = None
    private var readerId: Option<Int64> = None

    public init(localAddress: NetworkAddress) {
        this.requestedAddress = localAddress
        this.local = localAddress
    }

    private func endpoint(address: SocketAddress): NetworkAddress {
        let ip = (address as IPSocketAddress).getOrThrow()
        NetworkAddress(ip.address.toString(), Int32(ip.port))
    }

    public func start(): Unit {
        synchronized(mutex) {
            if (socket.isSome()) { return }
            let addr = IPSocketAddress(requestedAddress.host, UInt16(requestedAddress.port))
            let s = UdpSocket(bindAt: addr)
            try {
                s.bind()
                let bound = endpoint(s.localAddress)
                let current = generation
                local = bound
                socket = Some(s)
                reader = Some(spawn {
                    synchronized(mutex) {
                        if (generation != current) { return }
                        readerId = Some(Int64(Thread.currentThread.id))
                    }
                    receiveLoop(s, bound, current)
                })
            } catch (e: Exception) {
                socket = None
                closeQuietly({ => s.close() })
                throw e
            }
        }
    }

    public func stop(): Unit {
        let pending = synchronized(mutex) {
            if (let Some(s) <- socket) {
                generation++
                socket = None
                closeQuietly({ => s.close() })
            }
            // 等 receiveFrom 退出后端口才可重新绑定。回调内停止时不能等待自己。
            if (readerId == Some(Int64(Thread.currentThread.id))) { None<Future<Unit>> } else { reader }
        }
        if (let Some(f) <- pending) { f.get() }
    }

    public func send(address: NetworkAddress, data: Array<UInt8>): Unit {
        // std.net 1.2 将空数据报的零字节返回值误判为连接关闭。
        if (data.isEmpty()) {
            throw IllegalArgumentException("当前 UDP 后端不支持发送空数据报")
        }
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
        setDatagramHandler({ packet => handler(packet.payload) })
    }

    public func setDatagramHandler(handler: (DatagramReceived) -> Unit): Unit {
        synchronized(mutex) { this.handler = Some(handler) }
    }

    public func getLocalAddress(): NetworkAddress {
        synchronized(mutex) { local }
    }

    public func isActive(): Bool {
        synchronized(mutex) { socket.isSome() }
    }

    private func receiveLoop(s: UdpSocket, bound: NetworkAddress, current: Int64): Unit {
        // 多读一字节，防止超过统一上限的 IPv6 数据报以合法前缀交付。
        let buffer = Array<UInt8>(MAX_DATAGRAM_SIZE + 1, repeat: 0)
        while (true) {
            try {
                let (from, n) = s.receiveFrom(buffer)
                let received = MonoTime.now()
                let callback = synchronized(mutex) {
                    if (current != generation) { return }
                    handler
                }
                if (n > MAX_DATAGRAM_SIZE) { continue }
                if (let Some(h) <- callback) {
                    // std.net 未暴露截断标志。复制后再交付，回调可持有数据、停止或重启传输。
                    let packet = DatagramReceived(endpoint(from), bound, buffer[0..n].clone(), received, None)
                    try {
                        h(packet)
                    } catch (e: Exception) {
                        log_transport.error("UDP 数据处理回调失败: ${e.message}")
                    }
                }
            } catch (e: Exception) {
                if (synchronized(mutex) { current != generation }) { return }
                log_transport.error("UDP 接收失败: ${e.message}")
            }
        }
    }
}

/** 传输工厂 */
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
