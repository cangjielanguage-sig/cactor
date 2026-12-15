/*
 * CActor - W08 发现端到端演示（独立进程证据）
 *
 *   cactor_examples.w08_discovery listen <port>
 *       绑定 TCP（port=0 由系统分配），向 stderr 打印 `LISTENING <实际端口>`，睡眠直到被杀。
 *   cactor_examples.w08_discovery node <port> <bootstrapFile> <realm>
 *       起一个**自举的集群节点**（自己当唯一种子），把自己的 endpoint 签名写入引导文件，
 *       向 stderr 打印 `READY <自身地址>`，随后驻留直到被杀。
 *   cactor_examples.w08_discovery join <port> <bootstrapFile> <realm> <timeoutMs> [seed]...
 *       读引导文件 → 验签 → 有界 TCP 探活 → 用发现的地址作为种子**真正加入集群**，
 *       打印 `MEMBER <成员数>`（含自己）后退出；发现不到入口打印 `ISOLATED` 并以退出码 3 返回。
 *   cactor_examples.w08_discovery write-bootstrap <file> <realm> <endpoint> <ttlMs> <seq>
 *       用演示密钥（HMAC-SHA256）签一条引导记录追加到文件，打印 `WROTE <hex前缀>`。
 *   cactor_examples.w08_discovery probe <realm> <bootstrapFile> <timeoutMs> <iterations> <seed>...
 *       多源发现（静态种子 + 文件引导）→ 有界 TCP 探活，重复 iterations 次 → 每次打印
 *       `DECISION <state> iter=<i> targets=<a,b> candidates=<n> probed=<n> delay=<ms> rejected=<n>`。
 *
 * 演示密钥只是为了让脚本可复现；生产从密钥管理注入（BootstrapSigner 接受任意 keyId→密钥表）。
 */
package cactor_examples.w08_discovery

import std.collection.*
import std.convert.*
import std.fs.*
import std.net.{TcpServerSocket, IPSocketAddress}
import std.time.*
import cactor.api.{CActorSystemFactory}
import cactor_foundation.network.{NetworkAddress, TcpTransport}
import cactor_remote.{SimpleRemoteManager}
import cactor_cluster.membership.{Cluster, ClusterSettings}
import cactor_cluster.discovery.*

// 演示密钥（32 字节，非生产）
let DEMO_KEY: Array<UInt8> = Array<UInt8>(32, repeat: 0x5Au8)
let DEMO_KEY_ID = "demo"

func demoSigmer(): BootstrapSigner {
    let keys = HashMap<String, Array<UInt8>>()
    keys[DEMO_KEY_ID] = DEMO_KEY
    BootstrapSigner(keys)
}

/** 集群节点模式：自举 + 写签名引导 + 驻留 */
func nodeMode(port: Int32, bootstrapFile: String, realm: String): Int64 {
    let system = CActorSystemFactory.create("w08-node-${port}")
    let remote = SimpleRemoteManager(TcpTransport(NetworkAddress("127.0.0.1", port)))
    remote.start()
    let settings = ClusterSettings(Duration.millisecond * 200, Duration.millisecond * 200, 8.0,
        Duration.second * 2, None<Duration>)
    // 必须用实际绑定地址作种子：port=0 时写成 127.0.0.1:0 会让 firstSeed 判定失败，
    // 节点永远不组成集群（join 对其发 JOIN 只会收到 NACK）。
    let me = remote.getLocalAddress()
    let cluster = Cluster(system, remote, [me], settings)
    let addr = cluster.selfAddress
    // 把自身 endpoint 签进引导文件：join 进程据此发现本节点
    let rec = demoSigmer().sign(realm, "w08-node-${port}", [addr], 1,
        discoveryWallClockMillis() + (Duration.minute * 10).toMilliseconds(), DEMO_KEY_ID)
    let f = File(bootstrapFile, OpenMode.Append)
    try {
        f.write("${encodeBootstrapRecord(rec)}\n".toArray())
        f.flush()
    } finally {
        f.close()
    }
    // stderr 不缓冲：stdout 被管道重定向时会缓冲到退出
    eprintln("READY ${addr}")
    while (true) {
        sleep(Duration.second)
    }
    0
}

/** 加入模式：发现 → 加入集群 → 打印成员数 */
func joinMode(port: Int32, bootstrapFile: String, realm: String, timeoutMs: Int64,
    seeds: Array<String>): Int64 {
    let providers = ArrayList<DiscoveryProvider>()
    if (!seeds.isEmpty()) {
        providers.add(StaticSeedProvider(seeds))
    }
    let fileProvider = FileBootstrapProvider(bootstrapFile, demoSigmer(), realm)
    providers.add(fileProvider)
    let policy = SeedJoinPolicy(50, 1000, 11)
    let coordinator = DiscoveryJoinCoordinator(providers.toArray(), policy, 8,
        probeTimeout: Duration.millisecond * timeoutMs)
    let decision = coordinator.decide()
    if (decision.state != SeedJoinState.Connected) {
        println("ISOLATED candidates=${decision.candidateCount} rejected=${fileProvider.rejectedCount()}")
        return 3
    }
    let seeds2 = Array<NetworkAddress>(decision.targets.size, { i => NetworkAddress.parse(decision.targets[i]) })
    let system = CActorSystemFactory.create("w08-join-${port}")
    let remote = SimpleRemoteManager(TcpTransport(NetworkAddress("127.0.0.1", port)))
    remote.start()
    let settings = ClusterSettings(Duration.millisecond * 200, Duration.millisecond * 200, 8.0,
        Duration.second * 2, Some(Duration.second * 3))
    let cluster = Cluster(system, remote, seeds2, settings)
    // 看到另一个成员 Up 才算加入成功（成员数含自己）
    let deadline = MonoTime.now() + Duration.millisecond * (timeoutMs * 4 + 8000)
    while (MonoTime.now() < deadline) {
        if (cluster.state().upCount() >= 2) {
            println("MEMBER ${cluster.state().upCount()}")
            return 0
        }
        sleep(Duration.millisecond * 50)
    }
    println("NOT_MEMBER upCount=${cluster.state().upCount()}")
    1
}

func listenMode(port: Int32): Int64 {
    let s = try {
        TcpServerSocket(bindAt: IPSocketAddress("127.0.0.1", UInt16(port)))
    } catch (e: Exception) {
        eprintln("绑定失败: ${e.message}")
        return 1
    }
    s.reuseAddress = true
    s.bind()
    let actual = Int32((s.localAddress as IPSocketAddress).getOrThrow().port)
    // stderr 不缓冲：stdout 重定向到管道时会缓冲到退出
    eprintln("LISTENING ${actual}")
    while (true) {
        sleep(Duration.second)
    }
    0
}

func writeBootstrap(file: String, realm: String, endpoint: String, ttlMs: Int64, seq: Int64): Int64 {
    let signer = demoSigmer()
    let expires = discoveryWallClockMillis() + ttlMs
    let rec = signer.sign(realm, "w08-demo-peer", [endpoint], seq, expires, DEMO_KEY_ID)
    let text = "${encodeBootstrapRecord(rec)}\n"
    if (exists(file)) {
        let f = File(file, OpenMode.Append)
        try {
            f.write(text.toArray())
        } finally {
            f.close()
        }
    } else {
        let f = File(file, OpenMode.Write)
        try {
            f.write(text.toArray())
        } finally {
            f.close()
        }
    }
    println("WROTE ${text.size}")
    0
}

func probeMode(realm: String, bootstrapFile: String, timeoutMs: Int64, iterations: Int64,
    seeds: Array<String>): Int64 {
    let providers = ArrayList<DiscoveryProvider>()
    if (!seeds.isEmpty()) {
        providers.add(StaticSeedProvider(seeds))
    }
    let signer = demoSigmer()
    let fileProvider = FileBootstrapProvider(bootstrapFile, signer, realm)
    providers.add(fileProvider)
    let policy = SeedJoinPolicy(50, 1000, 11)
    let coordinator = DiscoveryJoinCoordinator(providers.toArray(), policy, 8,
        probeTimeout: Duration.millisecond * timeoutMs)
    let n = if (iterations < 1) { 1 } else { iterations }
    for (iter in 0..n) {
        let d = coordinator.decide()
        let targets = StringBuilder()
        for (i in 0..d.targets.size) {
            if (i > 0) {
                targets.append(",")
            }
            targets.append(d.targets[i])
        }
        println("DECISION ${d.state} iter=${iter} targets=${targets.toString()} candidates=${d.candidateCount} " +
            "probed=${d.probedCount} delay=${d.retryDelayMillis} rejected=${fileProvider.rejectedCount()}")
    }
    0
}

main(args: Array<String>): Int64 {
    if (args.size < 2) {
        eprintln("用法: w08_discovery listen <port> | node <port> <bootstrapFile> <realm> | " +
            "join <port> <bootstrapFile> <realm> <timeoutMs> [seed]... | " +
            "write-bootstrap <file> <realm> <endpoint> <ttlMs> <seq> | " +
            "probe <realm> <bootstrapFile> <timeoutMs> <iterations> <seed>...")
        return 2
    }
    match (args[0]) {
        case "listen" =>
            let port = try {
                Int32.parse(args[1])
            } catch (_: Exception) {
                return 2
            }
            listenMode(port)
        case "node" =>
            if (args.size < 4) {
                return 2
            }
            nodeMode(Int32.parse(args[1]), args[2], args[3])
        case "join" =>
            if (args.size < 5) {
                return 2
            }
            let rest = Array<String>(args.size - 5, { i => args[i + 5] })
            joinMode(Int32.parse(args[1]), args[2], args[3], Int64.parse(args[4]), rest)
        case "write-bootstrap" =>
            if (args.size < 6) {
                return 2
            }
            writeBootstrap(args[1], args[2], args[3], Int64.parse(args[4]), Int64.parse(args[5]))
        case "probe" =>
            if (args.size < 5) {
                return 2
            }
            let rest = Array<String>(args.size - 5, { i => args[i + 5] })
            probeMode(args[1], args[2], Int64.parse(args[3]), Int64.parse(args[4]), rest)
        case _ =>
            eprintln("未知模式: ${args[0]}")
            2
    }
}
