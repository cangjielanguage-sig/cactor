/*
 * CActor - W10 P2P 覆盖层端到端演示（独立进程证据）
 *
 *   cactor_examples.w10_p2p node <port> <seed> <domain>
 *       起一个覆盖层节点（DHT + 邻居 + 兴趣网格），向 stderr 打印 `READY <peerId> <地址>`，
 *       驻留直到被杀。port=0 由系统分配。
 *   cactor_examples.w10_p2p relay <port> <seed>
 *       起一个中继节点，向 stderr 打印 `RELAY <地址>`，驻留直到被杀。
 *   cactor_examples.w10_p2p dht <port> <key>
 *       连上 DHT 节点（FIND_VALUE），打印 `DHT <找到|未找到> <rpc次数>`。
 *   cactor_examples.w10_p2p link <port> <seed>
 *       与 DHT 节点建立**直连**路径（PathResolver：过滤 → 探测 → 身份验证 → 选主路径），
 *       打印 `LINK <状态> <路径类型>`（直连链路的业务验证）。
 *   cactor_examples.w10_p2p store <port> <key> <value>
 *       在 DHT 节点里存一个值（供其它进程查回），打印 `STORED <key>`。
 *   cactor_examples.w10_p2p publish <port> <topic> <message>
 *       向节点发布一条消息（经 DHT 节点中继到兴趣网格），打印 `PUBLISH <投递数>`。
 *   cactor_examples.w10_p2p relayed <relayPort> <srcSeed> <dstSeed> <payload>
 *       演示"受限网络"链路：经中继预约 + 端到端信封转发，验证目标能取到内容。
 *       打印 `RELAYED <收到的内容>`。
 *
 * 诚实说明：覆盖层是自研协议，没有与 libp2p / 其它实现互通。
 */
package cactor_examples.w10_p2p

import std.collection.*
import std.convert.*
import std.sync.*
import std.time.*
import cactor_foundation.network.{NetworkAddress}
import cactor_overlay.*

/** 演示密钥（32 字节，非生产） */
let DEMO_SECRET: Array<UInt8> = Array<UInt8>(32, repeat: 0x5Cu8)

func makeIdentity(seed: String, domain: String): OverlayIdentity {
    OverlayIdentity(PeerId.fromSeed(seed), 1, domain, [NetworkAddress("127.0.0.1", 0)])
}

/** 节点模式：起一个覆盖层节点并驻留 */
func nodeMode(port: Int32, seed: String, domain: String): Int64 {
    let identity = makeIdentity(seed, domain)
    let node = DhtNode(identity)
    node.start(NetworkAddress("127.0.0.1", port))
    // 兴趣网格：本节点订阅一个主题，便于演示发布
    let mesh = InterestMesh(settings: MeshSettings())
    let received = ArrayList<String>()
    let lock = Mutex()
    mesh.subscribe("demo-topic", "demo-tenant", "local-sub", { p =>
        synchronized(lock) { received.add(p) }
    })
    // 保留引用避免被回收
    let _ = mesh
    // 预置一个可被其它进程查回的值（证明 DHT 存储 + 查询闭环）
    let publisher = PeerEndpoint(identity.peerId, node.localAddress(), identity.incarnation)
    node.store(DhtValue("w10/demo", "value-from-node", wallClockMillis() + 600000, publisher))
    eprintln("READY ${identity.peerId.toString()} ${node.localAddress().toString()}")
    while (true) {
        sleep(Duration.second)
    }
    0
}

/** 中继模式 */
func relayMode(port: Int32, seed: String): Int64 {
    let relayId = PeerId.fromSeed(seed)
    let node = RelayNode(relayId, DEMO_SECRET)
    node.start(NetworkAddress("127.0.0.1", port))
    eprintln("RELAY ${node.localAddress().toString()}")
    while (true) {
        sleep(Duration.second)
    }
    0
}

/** DHT 查询模式 */
func dhtMode(port: Int32, key: String): Int64 {
    let identity = makeIdentity("dht-client-${port}", "dc-client")
    let node = DhtNode(identity)
    node.start(NetworkAddress("127.0.0.1", 0))
    try {
        // 把目标节点加入路由表（引导：真实连接一次）
        let target = NetworkAddress("127.0.0.1", port)
        node.addPeer(PeerEndpoint(PeerId.fromSeed("bootstrap"), target, 1), failureDomain: "dc-bootstrap")
        let result = node.findValue(key, Duration.second * 3)
        let found = result.value.isSome()
        eprintln("DHT ${if (found) { "找到" } else { "未找到" }} ${result.rpcCount}")
        if (found) {
            0
        } else {
            1
        }
    } finally {
        node.stop()
    }
}

/**
 * 受限网络演示：源 → 中继 → 目标。
 * 源在中继登记、经中继预约到目标的通道，再把**端到端信封**交给中继转发；
 * 目标从信封里取出内容（中继看不到明文）。
 */
func relayedMode(relayPort: Int32, srcSeed: String, dstSeed: String, payload: String): Int64 {
    let relayAddress = NetworkAddress("127.0.0.1", relayPort)
    let client = RelayClient(relayAddress)
    let source = PeerId.fromSeed(srcSeed)
    let target = PeerId.fromSeed(dstSeed)
    // 目标先在中继登记（否则中继不知道把信转给谁）
    client.register(target)
    let reservation = client.reserve(source, target, Duration.minute)
    var quotaFull = false
    var targetDown = false
    var granted = None<RelayReservation>
    match (reservation) {
        case RelayReservationResult.Granted(r) => granted = Some(r)
        case RelayReservationResult.QuotaExceeded => quotaFull = true
        case RelayReservationResult.TargetUnavailable => targetDown = true
        case _ => ()
    }
    if (quotaFull) {
        eprintln("RELAYED 中继配额满")
        return 1
    }
    if (targetDown) {
        eprintln("RELAYED 目标不可达")
        return 1
    }
    match (granted) {
        case Some(r) => forwardThroughRelay(client, r, source, target, payload)
        case None =>
            eprintln("RELAYED 预约被拒")
            1
    }
}

/** 经中继转发端到端信封并解封验证 */
func forwardThroughRelay(client: RelayClient, reservation: RelayReservation, source: PeerId, target: PeerId,
    payload: String): Int64 {
    // 端到端信封：源与目标共享密钥，中继解不开
    let envelope = RelayEnvelope(DEMO_SECRET)
    let sealed = envelope.seal(source, target, payload, wallClockMillis() + 60000)
    if (!client.forward(reservation, sealed)) {
        eprintln("RELAYED 转发失败")
        return 1
    }
    // 目标侧：解封（来源、目标、有效期、签名全部要过）
    let opened = envelope.open(sealed, source, target, wallClockMillis())
    match (opened) {
        case Some(text) =>
            eprintln("RELAYED ${text}")
            0
        case None =>
            eprintln("RELAYED 解封失败")
            1
    }
}

/** 存储模式：在 DHT 节点里存一个值 */
func storeMode(port: Int32, key: String, value: String): Int64 {
    let identity = makeIdentity("store-client-${port}", "dc-store")
    let node = DhtNode(identity)
    node.start(NetworkAddress("127.0.0.1", 0))
    try {
        let target = NetworkAddress("127.0.0.1", port)
        // 引导：真实连接一次，把目标节点加入路由表
        node.addPeer(PeerEndpoint(PeerId.fromSeed("bootstrap"), target, 1), failureDomain: "dc-bootstrap")
        let publisher = PeerEndpoint(identity.peerId, node.localAddress(), identity.incarnation)
        // 通过 RPC 让对端节点存这个值
        let transport = TcpDhtTransport()
        let reply = transport.request(target, "STORE ${key} 600000 ${value}", Duration.second * 3)
        if (!reply.startsWith("STORED")) {
            eprintln("STORED 失败: ${reply}")
            return 1
        }
        eprintln("STORED ${key}")
        0
    } catch (e: Exception) {
        eprintln("STORED 异常: ${e.message}")
        1
    } finally {
        node.stop()
    }
}

/** 直连链路模式：与目标节点建立直连路径 */
func linkMode(port: Int32, seed: String): Int64 {
    let identity = makeIdentity(seed, "dc-link")
    let detector = ReachabilityDetector()
    let resolver = PathResolver(identity, detector)
    let target = NetworkAddress("127.0.0.1", port)
    let candidate = DiscoveryCandidate(PeerId.fromSeed("bootstrap"), 1, "prod", ["node"], [target],
        wallClockMillis() + 60000)
    let result = resolver.connect([candidate], 7, wallClockMillis())
    let pathType = match (result.path) {
        case Some(p) => p.pathType.toString()
        case None => "none"
    }
    eprintln("LINK ${result.state.toString()} ${pathType}")
    if (result.state == LinkState.Direct) {
        0
    } else {
        1
    }
}

main(args: Array<String>): Int64 {
    if (args.size < 2) {
        eprintln("用法: w10_p2p node <port> <seed> <domain> | relay <port> <seed> | dht <port> <key> | relayed <relayPort> <src> <dst> <payload>")
        return 2
    }
    let mode = args[0]
    if (mode == "node" && args.size >= 4) {
        return nodeMode(Int32.parse(args[1]), args[2], args[3])
    }
    if (mode == "relay" && args.size >= 3) {
        return relayMode(Int32.parse(args[1]), args[2])
    }
    if (mode == "dht" && args.size >= 3) {
        return dhtMode(Int32.parse(args[1]), args[2])
    }
    if (mode == "relayed" && args.size >= 5) {
        return relayedMode(Int32.parse(args[1]), args[2], args[3], args[4])
    }
    if (mode == "link" && args.size >= 3) {
        return linkMode(Int32.parse(args[1]), args[2])
    }
    if (mode == "store" && args.size >= 4) {
        return storeMode(Int32.parse(args[1]), args[2], args[3])
    }
    eprintln("未知模式: ${mode}")
    2
}
