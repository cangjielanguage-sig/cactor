/*
 * CActor - W17 规模验收：运行时节点（R）示例
 *
 *   cactor_examples.w17_scale_node <端口> <注册目录> <持有者标识>
 *
 * 起一个**独立进程**的 CActor 运行时：
 *   - 自己的 ActorSystem、调度器、收发路径（满足 20261212 §1.1 对"运行时节点 R"的定义）；
 *   - 自己的 uid（`SimpleRemoteManager.selfUid()`，进程重启即变）作为运行时身份；
 *   - 把身份与端口登记到注册目录（文件），供采集端核对"逐进程启动证明"；
 *   - 统计控制流量字节数（出站 + 入站），供 S1/S3 的"每节点控制流量 ≤ 2 KiB/s"核对；
 *   - 暴露一个 probe Actor，供采集端做双向业务抽检。
 *
 * 打印到 stderr（stdout 重定向到管道时会缓冲；采集端逐行读）：
 *   NODE <host:port>#<uid> <controlBytesSent> <controlBytesReceived>
 *   STATS <bytesSent> <bytesReceived> <framesSent> <framesReceived>
 *
 * 诚实说明：注册目录是**本机文件目录**，跨主机部署时须换成共享目录或外部注册中心。
 */
package cactor_examples.w17_scale_node

import std.collection.*
import std.convert.*
import std.fs.*
import std.sync.*
import std.time.*
import cactor.api.{CActorSystem, CActorSystemFactory}
import cactor_core.actor.{Actor, ActorRef}
import cactor_core.context.{ActorContext}
import cactor_core.message.{Message, MessageResult, StringMessage}
import cactor_foundation.network.{NetworkAddress, NetworkTransport, TransportHandshake, TransportSecurity, TcpTransport}
import cactor_remote.{SimpleRemoteManager}
import cactor_cluster.membership.{Cluster, ClusterSettings}

/** 计数传输：包裹真实 TCP 传输，统计出入站字节数与帧数。
 *
 *  S1/S3 要求"正常期每 R 平均控制流量 ≤ 2 KiB/s"。CActor 的传输层本身不暴露字节计数，
 *  所以这里在传输边界上包一层——统计的是**真实线上字节**，不是估算。
 */
class CountingTransport <: NetworkTransport {
    private let inner: NetworkTransport
    private let bytesSent = AtomicInt64(0)
    private let bytesReceived = AtomicInt64(0)
    private let framesSent = AtomicInt64(0)
    private let framesReceived = AtomicInt64(0)
    private let dropped = AtomicInt64(0)

    init(inner: NetworkTransport) {
        this.inner = inner
    }

    public func start(): Unit {
        inner.start()
    }

    public func stop(): Unit {
        inner.stop()
    }

    public func send(address: NetworkAddress, data: Array<UInt8>): Unit {
        bytesSent.fetchAdd(Int64(data.size))
        framesSent.fetchAdd(1)
        inner.send(address, data)
    }

    public func sendPriority(address: NetworkAddress, data: Array<UInt8>): Unit {
        bytesSent.fetchAdd(Int64(data.size))
        framesSent.fetchAdd(1)
        inner.sendPriority(address, data)
    }

    public func setDataHandler(handler: (Array<UInt8>) -> Unit): Unit {
        inner.setDataHandler({ frame =>
            bytesReceived.fetchAdd(Int64(frame.size))
            framesReceived.fetchAdd(1)
            handler(frame)
        })
    }

    public func setHandshake(handshake: TransportHandshake): Unit {
        inner.setHandshake(handshake)
    }

    public func setSecurity(security: TransportSecurity): Unit {
        inner.setSecurity(security)
    }

    public func closeInboundFrom(peerKey: String): Int64 {
        inner.closeInboundFrom(peerKey)
    }

    public func resetOutbound(address: NetworkAddress): Unit {
        inner.resetOutbound(address)
    }

    public func getLocalAddress(): NetworkAddress {
        inner.getLocalAddress()
    }

    public func isActive(): Bool {
        inner.isActive()
    }

    public func securedConnectionCount(): Int64 {
        inner.securedConnectionCount()
    }

    public func rejectedConnectionCount(): Int64 {
        inner.rejectedConnectionCount()
    }

    public func stats(): (Int64, Int64, Int64, Int64) {
        (bytesSent.load(), bytesReceived.load(), framesSent.load(), framesReceived.load())
    }

    /** 出站积压字节（真实传输层计数，非估算）：用于 S1/S3 "无持续积压" 的检查 */
    public func pendingOutboundBytes(): Int64 {
        match (inner as TcpTransport) {
            case Some(tcp) => tcp.getPendingBytes()
            case None => 0
        }
    }
}

/** probe Actor：收到任意消息即回一条，供采集端做双向业务抽检 */
class ProbeActor <: Actor {
    public prop name: String { get() { "probe" } }
    public prop description: String { get() { "规模抽检端点" } }
    public func receive(message: Message, context: ActorContext): MessageResult {
        context.reply(StringMessage("probe-ack"))
        MessageResult.Handled
    }
}

/** 把一行写进注册目录（每个运行时一个文件，文件名含身份与端口） */
func registerToRegistry(dir: String, identity: String, holder: String, port: Int32): Unit {
    let path = "${dir}/node-${port}.reg"
    File.writeTo(path, "${identity} ${holder} ${port}\n".toArray())
}

main(args: Array<String>): Int64 {
    if (args.size < 4) {
        eprintln("用法: w17_scale_node <端口> <注册目录> <持有者标识> <种子 host:port>")
        return 2
    }
    let port = Int32.parse(args[0])
    let registryDir = args[1]
    let holder = args[2]
    let seed = NetworkAddress.parse(args[3])
    // Directory.create 在目录已存在时会抛；多个节点进程共享同一个注册目录
    if (!exists(registryDir)) {
        Directory.create(registryDir, recursive: true)
    }

    let system = CActorSystemFactory.create("scale-node-${port}")
    let transport = CountingTransport(TcpTransport(NetworkAddress("127.0.0.1", port)))
    let remote = SimpleRemoteManager(transport)
    remote.start()
    let uid = remote.selfUid()
    // 运行时身份 = 地址#uid（uid 每进程唯一，重启即变）
    let identity = "127.0.0.1:${port}#${uid}"
    let probe = system.actorOf({ => ProbeActor() }, "probe")
    remote.exposeActor("probe", probe)
    // 加入真实集群：成员 gossip 与心跳就是"控制流量"的来源。
    // S1/S3 的"每 R 平均控制流量 ≤ 2 KiB/s"必须测真实控制流量，
    // 所以这里跑真实的成员协议，而不是空转一个没有流量的进程。
    // 控制流量按生产默认节奏（gossip/心跳 1s）测量：S1/S3 门槛的 2 KiB/s 是稳态基线，
    // 用 200ms 快节奏会人为放大控制流量，测出的数字不对应生产配置。
    let clusterSettings = ClusterSettings(Duration.second, Duration.second, 8.0,
        Duration.millisecond * 500, Some(Duration.second * 3))
    let cluster = Cluster(system, remote, [seed], clusterSettings)
    let _ = cluster
    registerToRegistry(registryDir, identity, holder, port)
    let (sent, received, framesSent, framesReceived) = transport.stats()
    // stderr 不缓冲：stdout 被管道重定向时会缓冲到进程退出，采集端读不到就绪行
    eprintln("NODE ${identity} ${sent} ${received}")

    // 持续输出控制流量统计（每秒一行）：采集端在观察窗口结束后读到的最后一行
    // 就是窗口末的真实字节数——控制流量必须测真实值，不能靠估算。
    // 末尾附上重组缓冲（未完成消息数、保留字节）与出站积压字节：
    // S1/S3 的"无持续积压"与"重组内存回落"必须有真实观测量，不能写死为 true。
    while (true) {
        sleep(Duration.second)
        let (s2, r2, fs2, fr2) = transport.stats()
        let (pendingMsgs, retainedBytes, rejectedChunks, expiredMessages) = remote.getReceiver().reassemblyStats()
        let backlogBytes = transport.pendingOutboundBytes()
        eprintln("STATS ${s2} ${r2} ${fs2} ${fr2} ${pendingMsgs} ${retainedBytes} ${backlogBytes} ${rejectedChunks} ${expiredMessages}")
    }
    0
}
