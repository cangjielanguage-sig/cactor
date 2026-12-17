/*
 * CActor - W12 联邦路由端到端演示（独立进程证据）
 *
 *   cactor_examples.w12_federation directory <port> <mode>
 *       起一个区域目录服务（真实 TCP），打印 `DIRECTORY <mode> <地址>`，驻留直到被杀。
 *   cactor_examples.w12_federation register <directoryPort> <domain> <region> <epoch> <low> <high>
 *       向目录登记本域，打印 `REGISTERED <domain> e<epoch>`。
 *   cactor_examples.w12_federation resolve <directoryPort> <realm> <tenant> <kind> <id> <minEpoch>
 *       解析实体路由，打印 `ROUTE <domain> <region> e<epoch>` / `MOVED ...` / `NONE <原因>`。
 *   cactor_examples.w12_federation delta <directoryPort> <sinceRevision>
 *       取目录增量，打印 `DELTA <from>..<to> <项数>` / `SNAPSHOT_REQUIRED <r>` / `UP_TO_DATE`。
 *   cactor_examples.w12_federation forward <targetPort> <realm> <tenant> <kind> <id> <payload>
 *       向目标域的联邦服务转发一条跨域消息，打印 `DELIVERED <payload>`。
 *   cactor_examples.w12_federation gateway <hops> <budgetMs> <opId> <realm> <tenant> <kind> <id>
 *       用受限委托令牌经网关转发（令牌在进程内签发与校验），打印 `GATEWAY <结果>`。
 *   cactor_examples.w12_federation migrate <from> <to> <low> <high> <oldEpoch> <newEpoch>
 *       走一遍按域迁移状态机，打印每一步状态：`MIGRATE <阶段> <状态>`。
 *   cactor_examples.w12_federation migrate-tcp <directoryPort> <from> <to> <low> <high> <newEpoch>
 *       经真实 TCP 请求目录执行按域迁移，打印 `MIGRATED <to> e<epoch>`。
 *   cactor_examples.w12_federation scale <domains> <partitions>
 *       规模化本地测量：建 N 个域摘要、解析 M 次，报告实测耗时与内存口径（不含 S2 规模验收）。
 *   cactor_examples.w12_federation topology <configPath>
 *       用同一应用二进制按 TOML 配置装配并启动一种拓扑（local/managed/mesh/federated）。
 *
 * 诚实说明：目录与网关是本仓库自研协议（明文 TCP 文本协议），不含共识算法。
 */
package cactor_examples.w12_federation

import std.collection.*
import std.convert.*
import std.fs.*
import std.sync.*
import std.time.*
import cactor_cluster.federation.*
import cactor_foundation.network.{NetworkAddress}
import cactor_bootstrap.*

/** 目录模式 */
func directoryMode(port: Int32, modeText: String): Int64 {
    let mode = match (modeText) {
        case "managed" => FederationMode.Managed
        case "mesh" => FederationMode.Mesh
        case "federated" => FederationMode.Federated
        case _ =>
            eprintln("未知模式 ${modeText}")
            return 2
    }
    let dir = FederationDirectory(mode, settings: DirectorySettings(numberOfPartitions: 64))
    let service = FederationService(dir)
    service.start(NetworkAddress("127.0.0.1", port))
    eprintln("DIRECTORY ${mode.toString()} ${service.localAddress().toString()}")
    while (true) {
        sleep(Duration.second)
    }
    0
}

/** 登记模式 */
func registerMode(directoryPort: Int32, domain: String, region: String, epoch: Int64, low: Int64, high: Int64): Int64 {
    let client = FederationClient(NetworkAddress("127.0.0.1", directoryPort))
    try {
        if (client.register(DomainId(domain), RegionId(region), epoch, PartitionRange(low, high))) {
            eprintln("REGISTERED ${domain} e${epoch}")
            0
        } else {
            eprintln("REGISTER FAILED ${domain}")
            1
        }
    } catch (e: Exception) {
        eprintln("REGISTER ERROR ${e.message}")
        1
    }
}

/** 解析模式 */
func resolveMode(directoryPort: Int32, realm: String, tenant: String, kind: String, id: String, minEpoch: Int64): Int64 {
    let client = FederationClient(NetworkAddress("127.0.0.1", directoryPort))
    try {
        let key = EntityKey(RealmId(realm), tenant, kind, id)
        let reply = client.resolve(key, minEpoch)
        eprintln(reply)
        0
    } catch (e: Exception) {
        eprintln("RESOLVE ERROR ${e.message}")
        1
    }
}

/** 增量模式 */
func deltaMode(directoryPort: Int32, since: Int64): Int64 {
    let client = FederationClient(NetworkAddress("127.0.0.1", directoryPort))
    try {
        let reply = client.delta(since)
        let parts = reply.split(" ")
        if (parts.size > 0 && parts[0] == "DELTA") {
            // 每个摘要占 8 个字段（域、区域、代数、修订号、范围下界、范围上界、主机、端口）
            eprintln("DELTA ${parts[1]}..${parts[2]} ${(parts.size - 3) / 8}")
        } else {
            eprintln(reply)
        }
        0
    } catch (e: Exception) {
        eprintln("DELTA ERROR ${e.message}")
        1
    }
}

/** 转发模式 */
func forwardMode(targetPort: Int32, realm: String, tenant: String, kind: String, id: String, payload: String): Int64 {
    let client = FederationClient(NetworkAddress("127.0.0.1", targetPort))
    try {
        let key = EntityKey(RealmId(realm), tenant, kind, id)
        let msg = CrossDomainMessage(key, "demo-token", 0, 5000, payload, "op-demo")
        let reply = client.forward(msg)
        eprintln(reply)
        0
    } catch (e: Exception) {
        eprintln("FORWARD ERROR ${e.message}")
        1
    }
}

/** 网关模式：受限委托令牌 + 跳数与预算 */
func gatewayMode(hops: Int64, budget: Int64, opId: String, realm: String, tenant: String, kind: String, id: String): Int64 {
    let secret = Array<UInt8>(32, repeat: 0x21u8)
    let r = RealmId(realm)
    let token = DelegationToken(secret, r, r, [], wallClockMillis() + 60000)
    let gw = Gateway(DomainId("d-local"), r, token)
    let forwarded = AtomicInt64(0)
    gw.setDomainResolver({ _ => Some(DomainId("d-remote")) })
    gw.setRoute(DomainId("d-remote"), NetworkAddress("127.0.0.1", 1))
    gw.setForwarder({ addr: NetworkAddress, m: CrossDomainMessage =>
        forwarded.fetchAdd(1)
        true
    })
    let key = EntityKey(r, tenant, kind, id)
    let msg = CrossDomainMessage(key, token.issue(), hops, budget, "gateway-payload", opId)
    let result = gw.handle(msg, wallClockMillis())
    eprintln("GATEWAY ${result.toString()} forwarded=${forwarded.load()}")
    0
}

/** 目录迁移模式：经真实 TCP 请求目录把 [low,high] 从 from 切到 to（新代） */
func migrateTcpMode(directoryPort: Int32, from: String, to: String, low: Int64, high: Int64, newEpoch: Int64): Int64 {
    let client = FederationClient(NetworkAddress("127.0.0.1", directoryPort))
    try {
        let reply = client.migrate(DomainId(from), DomainId(to), PartitionRange(low, high), newEpoch)
        eprintln(reply)
        if (reply.startsWith("MIGRATED")) {
            0
        } else {
            1
        }
    } catch (e: Exception) {
        eprintln("MIGRATE-TCP ERROR ${e.message}")
        1
    }
}

/** 迁移模式 */
func migrateMode(from: String, to: String, low: Int64, high: Int64, oldEpoch: Int64, newEpoch: Int64): Int64 {
    let ctx = try {
        DomainMigrationContext(DomainId(from), DomainId(to), PartitionRange(low, high), oldEpoch, newEpoch, "扩容")
    } catch (e: Exception) {
        eprintln("MIGRATE ERROR ${e.message}")
        return 1
    }
    let mig = DomainMigration(ctx)
    eprintln("MIGRATE 初始 ${mig.state().toString()} 域=${mig.activeDomain().value} 代数=${mig.activeEpoch()}")
    mig.freeze()
    eprintln("MIGRATE 冻结 ${mig.state().toString()} 重定向=${mig.shouldRedirect(low)}")
    mig.checkpoint()
    eprintln("MIGRATE 交接点 ${mig.state().toString()}")
    mig.grant()
    mig.beginRestore()
    mig.confirmRestored()
    eprintln("MIGRATE 切换 ${mig.state().toString()} 域=${mig.activeDomain().value} 代数=${mig.activeEpoch()}")
    mig.drainOld()
    mig.complete()
    eprintln("MIGRATE 完成 ${mig.state().toString()}")
    0
}

/** 读文件全部内容 */
func readAll(path: String): String {
    let f = File(path, OpenMode.Read)
    let out = ArrayList<Byte>()
    let buf = Array<Byte>(4096, repeat: 0)
    var n = f.read(buf)
    while (n > 0) {
        for (i in 0..n) {
            out.add(buf[i])
        }
        n = f.read(buf)
    }
    f.close()
    String.fromUtf8(out.toArray())
}

/**
 * 同一应用二进制按配置启动一种拓扑（计划 §5）：
 * 解析 TOML → 校验 → 装配 → 启动 → 打印 `TOPOLOGY <mode> <listen>` 后驻留。
 */
func topologyMode(configPath: String): Int64 {
    let text = try {
        readAll(configPath)
    } catch (e: Exception) {
        eprintln("TOPOLOGY ERROR 读取配置失败: ${e.message}")
        return 2
    }
    let config = try {
        parseConfig(text, source: configPath)
    } catch (e: ConfigException) {
        eprintln("TOPOLOGY ERROR ${e.detail()}")
        return 2
    }
    let assembly = try {
        assemble(config, builtinProviders())
    } catch (e: ConfigException) {
        eprintln("TOPOLOGY ERROR ${e.detail()}")
        return 1
    }
    try {
        assembly.start()
    } catch (e: Exception) {
        eprintln("TOPOLOGY ERROR 启动失败: ${e.message}")
        return 1
    }
    let listen = assembly.localAddress().getOrThrow()
    let dirKind = match (config.directory) {
        case Some(d) => d
        case None => "none"
    }
    let consistency = match (config.consistency) {
        case Some(v) => v
        case None => "none"
    }
    let ownership = match (config.ownership) {
        case Some(v) => v
        case None => "none"
    }
    eprintln("TOPOLOGY ${config.mode.toString()} listen=${listen.toString()} directory=${dirKind} " +
        "consistency=${consistency} ownership=${ownership}")
    while (true) {
        sleep(Duration.second)
    }
    0
}

/** 规模化本地测量：建 N 个域摘要、解析 M 次 */
func scaleMode(domains: Int64, partitions: Int64): Int64 {
    let dir = FederationDirectory(FederationMode.Federated,
        settings: DirectorySettings(numberOfPartitions: partitions))
    let perDomain = max(1, partitions / max(1, domains))
    for (i in 0..domains) {
        let low = i * perDomain
        let high = if (i == domains - 1) { partitions - 1 } else { low + perDomain - 1 }
        dir.publish(DomainSummary(DomainId("d${i}"), RegionId("region-a"), 1, 0,
            wallClockMillis() + 600000, PartitionRange(low, high),
            NetworkAddress("127.0.0.1", Int32(9000 + i))))
    }
    let start = MonoTime.now()
    let queries: Int64 = 10000
    var routed: Int64 = 0
    for (i in 0..queries) {
        let key = EntityKey(RealmId("realm-a"), "tenant", "kind", "id-${i}")
        match (dir.resolve(key, 0, wallClockMillis())) {
            case ResolveResult.Routed(_) => routed++
            case _ => ()
        }
    }
    let elapsed = (MonoTime.now() - start).toMilliseconds()
    eprintln("SCALE domains=${domains} partitions=${partitions} queries=${queries} routed=${routed} " +
        "elapsedMs=${elapsed} perQueryUs=${if (elapsed > 0) { elapsed * 1000 / queries } else { 0 }}")
    0
}


/** 基准延迟记录 */
class BenchStats {
    let lock = Mutex()
    let latencies = ArrayList<Int64>()
    let ok = AtomicInt64(0)
    let fail = AtomicInt64(0)
    let reqBytes = AtomicInt64(0)
    let respBytes = AtomicInt64(0)
    let failReason = Mutex()
    var firstFailure = ""

    func record(latencyUs: Int64, reqLen: Int64, respLen: Int64): Unit {
        synchronized(lock) {
            latencies.add(latencyUs)
        }
        ok.fetchAdd(1)
        reqBytes.fetchAdd(reqLen + 1)
        respBytes.fetchAdd(respLen + 1)
    }

    func recordFail(reason: String): Unit {
        fail.fetchAdd(1)
        synchronized(failReason) {
            if (firstFailure.isEmpty()) {
                firstFailure = reason
            }
        }
    }

    func sortedLatencies(): Array<Int64> {
        let arr = synchronized(lock) { latencies.toArray() }
        for (i in 1..arr.size) {
            let cur = arr[i]
            var j = i - 1
            while (j >= 0 && arr[j] > cur) {
                arr[j + 1] = arr[j]
                j--
            }
            arr[j + 1] = cur
        }
        arr
    }
}

func percentileOf(sorted: Array<Int64>, p: Float64): Int64 {
    if (sorted.isEmpty()) {
        return 0
    }
    let idx = Int64(((Float64(sorted.size - 1) * p) / 100.0))
    sorted[idx]
}

/** 域网关模式：起一个"域"的联邦服务（独立进程），打印 `DOMAIN <域> <地址>`。
 *
 *  与目录进程分开：目录只存摘要（不存 Peer/Actor），域网关负责承接转发消息。
 *  跨域路径因此是"客户端 → 目录进程 → 客户端 → 域网关进程"这样的真实多进程链路。
 */
func domainMode(port: Int32, domain: String, region: String): Int64 {
    let dir = FederationDirectory(FederationMode.Federated, settings: DirectorySettings(numberOfPartitions: 64))
    let service = FederationService(dir)
    service.start(NetworkAddress("127.0.0.1", port))
    // 本域摘要：让直接打向本域的 RESOLVE 也能命中（用于 RTT 采样）
    dir.publish(DomainSummary(DomainId(domain), RegionId(region), 1, 0,
        wallClockMillis() + 600000, PartitionRange(0, 63), service.localAddress()))
    eprintln("DOMAIN ${domain} ${service.localAddress().toString()}")
    while (true) {
        sleep(Duration.second)
    }
    0
}

/** 跨域基准：域内一跳 vs 跨域两跳（目录解析 + 域网关转发），并实测网络 RTT。
 *
 *  三条链路（每条都是真实独立进程之间的 TCP 连接→请求→应答→关闭）：
 *    rtt   : 对域网关做一次最小往返（RESOLVE），得到本机网络的实测 RTT
 *    intra : 直接向"本地域"网关发 FORWARD（一跳，同域）
 *    inter : 先向目录进程 RESOLVE 拿到目标域地址，再向目标域网关发 FORWARD（两跳，跨域）
 *
 *  inter 的 p99 用于核对 S2 的门槛公式：域外 p99 ≤ 实测 RTT×2 + 100ms。
 *  回环网络的 RTT 极小，该公式在本机必然成立——本测量证明的是**链路与判定逻辑成立**，
 *  不是 S2 的多域部署验收。
 */
func benchCrossMode(dirPort: Int32, localPort: Int32, remotePort: Int32,
                    requests: Int64, concurrency: Int64): Int64 {
    if (requests <= 0 || concurrency <= 0 || concurrency > requests) {
        eprintln("BENCH-ERROR 非法参数 requests/concurrency")
        return 2
    }
    let dirClient = FederationClient(NetworkAddress("127.0.0.1", dirPort))
    let localClient = FederationClient(NetworkAddress("127.0.0.1", localPort))
    let remoteClient = FederationClient(NetworkAddress("127.0.0.1", remotePort))
    let rttStats = BenchStats()
    let intraStats = BenchStats()
    let interStats = BenchStats()
    // 用原子计数：spawn 的闭包不能捕获可变变量（仓颉编译期限制）
    let crossResolved = AtomicInt64(0)
    let resolveFailures = AtomicInt64(0)
    let start = MonoTime.now()
    let futures = ArrayList<Future<Unit>>()
    let perWorker = requests / concurrency
    var remainder = requests % concurrency
    for (w in 0..concurrency) {
        let count = if (w < remainder) { perWorker + 1 } else { perWorker }
        let wIdx = w
        futures.add(spawn {
            for (i in 0..count) {
                let seq = wIdx * perWorker + i
                // 1) RTT 采样：最小往返
                let rttLine = "RESOLVE prod-a tenant-1 rtt rtt-${seq} 0"
                try {
                    let t0 = MonoTime.now()
                    let reply = remoteClient.request(rttLine)
                    let us = (MonoTime.now() - t0).toNanoseconds() / 1000
                    rttStats.record(us, rttLine.toArray().size, reply.toArray().size)
                } catch (e: Exception) {
                    rttStats.recordFail(e.message)
                }
                // 2) 域内一跳：直接转发给本地域网关
                let intraLine = "FORWARD 0 5000 op-intra-${seq} bench-token prod-a tenant-1 orders order-${seq} " +
                    encodeBase64("bench-payload-${seq}")
                try {
                    let t0 = MonoTime.now()
                    let reply = localClient.request(intraLine)
                    let us = (MonoTime.now() - t0).toNanoseconds() / 1000
                    intraStats.record(us, intraLine.toArray().size, reply.toArray().size)
                } catch (e: Exception) {
                    intraStats.recordFail(e.message)
                }
                // 3) 跨域两跳：先解析（目录进程），再转发（目标域网关进程）
                let resolveLine = "RESOLVE prod-a tenant-1 orders order-${seq} 0"
                try {
                    // 跨域路径计时必须**包含解析这一跳**：客户端真实体验到的跨域时延
                    // 是"解析 + 转发"两跳之和，不是只算转发。
                    let t0 = MonoTime.now()
                    let route = dirClient.request(resolveLine)
                    let parts = route.split(" ")
                    if (parts.size >= 6 && parts[0] == "ROUTE") {
                        let target = FederationClient(NetworkAddress(parts[4], Int32.parse(parts[5])))
                        let reply = target.request(intraLine)
                        let us = (MonoTime.now() - t0).toNanoseconds() / 1000
                        interStats.record(us, intraLine.toArray().size + resolveLine.toArray().size,
                            reply.toArray().size)
                        crossResolved.fetchAdd(1)
                    } else {
                        resolveFailures.fetchAdd(1)
                        interStats.recordFail("路由未命中：${route}")
                    }
                } catch (e: Exception) {
                    resolveFailures.fetchAdd(1)
                    interStats.recordFail(e.message)
                }
            }
            ()
        })
    }
    for (f in futures) {
        f.get()
    }
    let elapsedMs = (MonoTime.now() - start).toMilliseconds()
    let sb = StringBuilder()
    sb.append("BENCH-CROSS requests=${requests} concurrency=${concurrency} totalMs=${elapsedMs}")
    sb.append(" rttP50Us=${percentileOf(rttStats.sortedLatencies(), 50.0)}")
    sb.append(" rttP99Us=${percentileOf(rttStats.sortedLatencies(), 99.0)}")
    sb.append(" rttOk=${rttStats.ok.load()} rttFail=${rttStats.fail.load()}")
    sb.append(" intraP50Us=${percentileOf(intraStats.sortedLatencies(), 50.0)}")
    sb.append(" intraP99Us=${percentileOf(intraStats.sortedLatencies(), 99.0)}")
    sb.append(" intraOk=${intraStats.ok.load()} intraFail=${intraStats.fail.load()}")
    sb.append(" interP50Us=${percentileOf(interStats.sortedLatencies(), 50.0)}")
    sb.append(" interP99Us=${percentileOf(interStats.sortedLatencies(), 99.0)}")
    sb.append(" interOk=${interStats.ok.load()} interFail=${interStats.fail.load()}")
    sb.append(" crossResolved=${crossResolved.load()} resolveFailures=${resolveFailures.load()}")
    println(sb.toString())
    if (rttStats.fail.load() == 0 && intraStats.fail.load() == 0 && interStats.fail.load() == 0 &&
        crossResolved.load() == requests && resolveFailures.load() == 0) {
        0
    } else {
        1
    }
}

/** 跨域基准：并发开关闭的 TCP 请求（每条请求建立连接→发一行→读一行→关闭，真实回环进程间延迟） */
func benchMode(port: Int32, mode: String, requests: Int64, concurrency: Int64): Int64 {
    if (requests <= 0 || concurrency <= 0 || concurrency > requests) {
        eprintln("BENCH-ERROR 非法参数 requests/concurrency")
        return 2
    }
    let client = FederationClient(NetworkAddress("127.0.0.1", port))
    let stats = BenchStats()
    let start = MonoTime.now()
    let futures = ArrayList<Future<Unit>>()
    let perWorker = requests / concurrency
    var remainder = requests % concurrency
    for (w in 0..concurrency) {
        let count = if (w < remainder) { perWorker + 1 } else { perWorker }
        let wIdx = w
        futures.add(spawn {
            for (i in 0..count) {
                let seq = wIdx * perWorker + i
                let line = if (mode == "forward") {
                    "FORWARD 0 5000 op-bench-${seq} bench-token prod-a tenant-1 orders order-${seq} ${encodeBase64("bench-payload-${seq}")}"
                } else {
                    "RESOLVE prod-a tenant-1 orders order-${seq} 0"
                }
                let t0 = MonoTime.now()
                try {
                    let reply = client.request(line)
                    let us = (MonoTime.now() - t0).toNanoseconds() / 1000
                    stats.record(us, line.toArray().size, reply.toArray().size)
                } catch (e: Exception) {
                    stats.recordFail(e.message)
                }
            }
            ()
        })
    }
    for (f in futures) {
        f.get()
    }
    let elapsedMs = (MonoTime.now() - start).toMilliseconds()
    let sorted = stats.sortedLatencies()
    let okCount = stats.ok.load()
    let failCount = stats.fail.load()
    let totalUs = if (okCount > 0) { Float64(sorted[0]) } else { 0.0 }
    var sum: Int64 = 0
    for (v in sorted) {
        sum += v
    }
    let avgUs = if (okCount > 0) { sum / okCount } else { 0 }
    let rps = if (elapsedMs > 0) { okCount * 1000 / elapsedMs } else { okCount }
    let reqAvg = if (okCount > 0) { stats.reqBytes.load() / okCount } else { 0 }
    let respAvg = if (okCount > 0) { stats.respBytes.load() / okCount } else { 0 }
    let reason = synchronized(stats.failReason) { stats.firstFailure }
    let sb = StringBuilder()
    sb.append("BENCH-${if (mode == "forward") { "FORWARD" } else { "RESOLVE" }} requests=${requests} concurrency=${concurrency} ok=${okCount} fail=${failCount}")
    sb.append(" p50Us=${percentileOf(sorted, 50.0)} p95Us=${percentileOf(sorted, 95.0)}")
    sb.append(" p99Us=${percentileOf(sorted, 99.0)} p999Us=${percentileOf(sorted, 99.9)} avgUs=${avgUs}")
    sb.append(" totalMs=${elapsedMs} rps=${rps} reqBytesAvg=${reqAvg} respBytesAvg=${respAvg}")
    if (!reason.isEmpty()) {
        sb.append(" firstFailure=${reason}")
    }
    println(sb.toString())
    let _ = totalUs
    if (failCount == 0) { 0 } else { 1 }
}

main(args: Array<String>): Int64 {
    if (args.size < 2) {
        eprintln("用法: w12_federation directory <port> <mode> | register <dirPort> <domain> <region> <epoch> <low> <high> | " +
            "resolve <dirPort> <realm> <tenant> <kind> <id> <minEpoch> | delta <dirPort> <since> | " +
            "forward <port> <realm> <tenant> <kind> <id> <payload> | gateway <hops> <budget> <op> <realm> <tenant> <kind> <id> | " +
            "migrate <from> <to> <low> <high> <oldEpoch> <newEpoch> | scale <domains> <partitions> | " +
            "topology <configPath>")
        return 2
    }
    let mode = args[0]
    if (mode == "directory" && args.size >= 3) {
        return directoryMode(Int32.parse(args[1]), args[2])
    }
    if (mode == "register" && args.size >= 7) {
        return registerMode(Int32.parse(args[1]), args[2], args[3], Int64.parse(args[4]),
            Int64.parse(args[5]), Int64.parse(args[6]))
    }
    if (mode == "resolve" && args.size >= 7) {
        return resolveMode(Int32.parse(args[1]), args[2], args[3], args[4], args[5], Int64.parse(args[6]))
    }
    if (mode == "delta" && args.size >= 3) {
        return deltaMode(Int32.parse(args[1]), Int64.parse(args[2]))
    }
    if (mode == "forward" && args.size >= 7) {
        return forwardMode(Int32.parse(args[1]), args[2], args[3], args[4], args[5], args[6])
    }
    if (mode == "gateway" && args.size >= 8) {
        return gatewayMode(Int64.parse(args[1]), Int64.parse(args[2]), args[3], args[4], args[5], args[6], args[7])
    }
    if (mode == "migrate" && args.size >= 7) {
        return migrateMode(args[1], args[2], Int64.parse(args[3]), Int64.parse(args[4]),
            Int64.parse(args[5]), Int64.parse(args[6]))
    }
    if (mode == "migrate-tcp" && args.size >= 7) {
        return migrateTcpMode(Int32.parse(args[1]), args[2], args[3], Int64.parse(args[4]),
            Int64.parse(args[5]), Int64.parse(args[6]))
    }
    if (mode == "scale" && args.size >= 3) {
        return scaleMode(Int64.parse(args[1]), Int64.parse(args[2]))
    }
    if (mode == "topology" && args.size >= 2) {
        return topologyMode(args[1])
    }
    if (mode == "bench-forward" && args.size >= 4) {
        return benchMode(Int32.parse(args[1]), "forward", Int64.parse(args[2]), Int64.parse(args[3]))
    }
    if (mode == "bench-resolve" && args.size >= 4) {
        return benchMode(Int32.parse(args[1]), "resolve", Int64.parse(args[2]), Int64.parse(args[3]))
    }
    if (mode == "domain" && args.size >= 4) {
        return domainMode(Int32.parse(args[1]), args[2], args[3])
    }
    if (mode == "bench-cross" && args.size >= 6) {
        return benchCrossMode(Int32.parse(args[1]), Int32.parse(args[2]), Int32.parse(args[3]),
            Int64.parse(args[4]), Int64.parse(args[5]))
    }
    eprintln("未知模式: ${mode}")
    2
}
