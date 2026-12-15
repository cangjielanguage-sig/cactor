/*
 * CActor Cluster.Federation - 联邦线协议与真实 TCP 服务（W12）
 *
 * 线协议（一行一请求，UTF-8 文本）：
 *   REGISTER <domainId> <regionId> <epoch> <rangeLow> <rangeHigh> [gwHost gwPort]
 *                                → 域向区域目录登记自己（可选给出真实网关地址）
 *   RESOLVE <realm> <tenant> <kind> <id> <minEpoch>
 *                                → "ROUTE <domainId> <regionId> <epoch> <host> <port>" / "MOVED <domainId> <epoch>" / "NONE <reason>"
 *   DELTA <sinceRevision>
 *                                → "DELTA <from> <to> <summary>..." / "SNAPSHOT_REQUIRED <current>" / "UP_TO_DATE"
 *   FORWARD <hops> <budgetMs> <operationId> <token> <realm> <tenant> <kind> <id> <base64payload>
 *                                → 跨域消息经网关转发 → "FORWARDED" / "DELIVERED" / "ERR unauthorized"（配置令牌时）/ "ERR <reason>"
 *   MIGRATE <fromDomain> <toDomain> <rangeLow> <rangeHigh> <newEpoch>
 *                                → 目录推进代数并标记 Moved → "MIGRATED <newEpoch>" / "ERR migrate-rejected"
 *
 * 诚实说明：这是**明文 TCP 上的自研文本协议**，没有加密与传输层身份验证；
 * 生产部署应把它放在已认证的通道上（TLS 或共享密钥之上）。
 * `setDelegationToken` 会给 FORWARD 加**应用层受限委托**校验，但它不是链路加密。
 */
package cactor_cluster.federation

import std.collection.*
import std.convert.*
import std.net.*
import std.sync.*
import std.time.*
import cactor_foundation.network.{NetworkAddress}
import cactor_foundation.hashing.{toHex, fromHex}
import cactor_foundation.logging.{Logger, Logging}

let log_federation: Logger = Logging.logger("cactor_cluster.federation")

/** 区域目录服务：域登记自己，客户端查路由 */
public class FederationService {
    private let directory: FederationDirectory
    private let mutex = Mutex()
    private var server: Option<TcpServerSocket> = None
    private let isRunning = AtomicBool(false)
    private var boundPort: Int32
    // 本地交付回调（域收到跨域消息时）
    private var localDelivery: Option<(EntityKey, String) -> Unit> = None<(EntityKey, String) -> Unit>
    // 跨域委托令牌：配置后 FORWARD 必须携带**有效**令牌，否则拒绝（不扩权）
    private var delegation: Option<DelegationToken> = None<DelegationToken>
    private let requestCounter = AtomicInt64(0)
    private let unauthorizedCounter = AtomicInt64(0)

    public init(directory: FederationDirectory) {
        this.directory = directory
        this.boundPort = 0
    }

    public func localAddress(): NetworkAddress {
        NetworkAddress("127.0.0.1", boundPort)
    }

    public func requestCount(): Int64 {
        requestCounter.load()
    }

    /** 被拒绝的越权转发次数 */
    public func unauthorizedCount(): Int64 {
        unauthorizedCounter.load()
    }

    /** 设置本地交付回调 */
    public func setLocalDelivery(handler: (EntityKey, String) -> Unit): Unit {
        synchronized(mutex) { localDelivery = Some(handler) }
    }

    /**
     * 配置跨域委托令牌校验。
     *
     * 设置后，`FORWARD` 必须携带用同一密钥签发、发往本 realm、覆盖该租户且未过期的令牌；
     * 缺失或不符一律拒绝并计数。**不设置**表示该服务不做令牌校验（仅限受信内网/测试）。
     */
    public func setDelegationToken(token: DelegationToken): Unit {
        synchronized(mutex) { delegation = Some(token) }
    }

    public func start(bindAddress: NetworkAddress): Unit {
        if (!isRunning.compareAndSwap(false, true)) {
            return
        }
        let s = TcpServerSocket(bindAt: UInt16(bindAddress.port))
        s.reuseAddress = true
        s.bind()
        if (let Some(addr) <- (s.localAddress as IPSocketAddress)) {
            boundPort = Int32(addr.port)
        }
        synchronized(mutex) { server = Some(s) }
        spawn {
            acceptLoop(s)
        }
    }

    public func stop(): Unit {
        if (!isRunning.compareAndSwap(true, false)) {
            return
        }
        let s = synchronized(mutex) {
            let s = server
            server = None
            s
        }
        if (let Some(x) <- s) {
            try {
                x.close()
            } catch (_: Exception) {
                ()
            }
        }
    }

    /** 处理一行请求（公开以便测试直接驱动） */
    public func handleRequest(request: String): String {
        requestCounter.fetchAdd(1)
        let parts = request.split(" ")
        if (parts.isEmpty()) {
            return "ERR empty"
        }
        match (parts[0]) {
            case "REGISTER" =>
                if (parts.size < 6) {
                    return "ERR bad-register"
                }
                let epoch = match (Int64.tryParse(parts[3])) {
                    case Some(v) => v
                    case None => return "ERR bad-epoch"
                }
                let low = match (Int64.tryParse(parts[4])) {
                    case Some(v) => v
                    case None => return "ERR bad-range"
                }
                let high = match (Int64.tryParse(parts[5])) {
                    case Some(v) => v
                    case None => return "ERR bad-range"
                }
                let range = try {
                    PartitionRange(low, high)
                } catch (_: Exception) {
                    return "ERR bad-range"
                }
                // 可选：显式网关注册 `REGISTER <domain> <region> <epoch> <low> <high> <gwHost> <gwPort>`。
                // 缺省用目录自身地址（既有行为不变），但这只是占位，跨域转发时应给出真实网关。
                var gateway = localAddress()
                if (parts.size >= 8) {
                    let gwPort = match (Int64.tryParse(parts[7])) {
                        case Some(v) => v
                        case None => return "ERR bad-gateway"
                    }
                    if (gwPort <= 0 || gwPort > 65535) {
                        return "ERR bad-gateway"
                    }
                    gateway = NetworkAddress(parts[6], Int32(gwPort))
                }
                let summary = DomainSummary(DomainId(parts[1]), RegionId(parts[2]), epoch, 0,
                    wallClockMillis() + 300000, range, gateway)
                if (directory.publish(summary)) {
                    "REGISTERED ${parts[1]} e${epoch}"
                } else {
                    "ERR quorum-lost"
                }
            case "RESOLVE" =>
                if (parts.size < 6) {
                    return "ERR bad-resolve"
                }
                let minEpoch = match (Int64.tryParse(parts[5])) {
                    case Some(v) => v
                    case None => return "ERR bad-epoch"
                }
                let key = try {
                    EntityKey(RealmId(parts[1]), parts[2], parts[3], parts[4])
                } catch (_: Exception) {
                    return "ERR bad-key"
                }
                match (directory.resolve(key, minEpoch, wallClockMillis())) {
                    case ResolveResult.Routed(r) =>
                        "ROUTE ${r.domainId.value} ${r.regionId.value} ${r.epoch} ${r.gateway.host} ${r.gateway.port}"
                    case ResolveResult.Moved(d, e) => "MOVED ${d.value} ${e}"
                    case ResolveResult.Unavailable(reason) => "NONE ${reason}"
                }
            case "DELTA" =>
                if (parts.size < 2) {
                    return "ERR bad-delta"
                }
                let since = match (Int64.tryParse(parts[1])) {
                    case Some(v) => v
                    case None => return "ERR bad-revision"
                }
                match (directory.delta(since)) {
                    case DeltaResult.Delta(d) =>
                        let sb = StringBuilder()
                        sb.append("DELTA ${d.fromRevision} ${d.toRevision}")
                        for (s in d.changed) {
                            sb.append(" ${s.domainId.value} ${s.regionId.value} ${s.epoch} ${s.revision} ${s.range.low} ${s.range.high} ${s.gateway.host} ${s.gateway.port}")
                        }
                        sb.toString()
                    case DeltaResult.SnapshotRequired(r) => "SNAPSHOT_REQUIRED ${r}"
                    case DeltaResult.UpToDate => "UP_TO_DATE"
                }
            case "FORWARD" =>
                if (parts.size < 10) {
                    return "ERR bad-forward"
                }
                let hops = match (Int64.tryParse(parts[1])) {
                    case Some(v) => v
                    case None => return "ERR bad-hops"
                }
                let budget = match (Int64.tryParse(parts[2])) {
                    case Some(v) => v
                    case None => return "ERR bad-budget"
                }
                // 应用转发最多 4 跳；预算耗尽不再转发（与 Gateway 的约束一致）
                if (hops >= MAX_FORWARD_HOPS) {
                    unauthorizedCounter.fetchAdd(1)
                    return "ERR hop-limit"
                }
                if (budget <= 0) {
                    unauthorizedCounter.fetchAdd(1)
                    return "ERR budget-exhausted"
                }
                let payload = decodeBase64(parts[9])
                match (payload) {
                    case None => return "ERR bad-payload"
                    case Some(text) =>
                        let key = try {
                            EntityKey(RealmId(parts[5]), parts[6], parts[7], parts[8])
                        } catch (_: Exception) {
                            return "ERR bad-key"
                        }
                        // 受限委托：配置了令牌就必须校验（realm 取目录当前模式所服务的现象）
                        let tokenText = parts[4]
                        let configured = synchronized(mutex) { delegation }
                        if (let Some(t) <- configured) {
                            let now = wallClockMillis()
                            if (!t.verify(tokenText, t.targetRealm, key.tenant, now)) {
                                unauthorizedCounter.fetchAdd(1)
                                return "ERR unauthorized"
                            }
                        }
                        let handler = synchronized(mutex) { localDelivery }
                        if (let Some(h) <- handler) {
                            h(key, text)
                        }
                        "DELIVERED"
                }
            case "MIGRATE" =>
                // MIGRATE <from> <to> <low> <high> <newEpoch>
                if (parts.size < 6) {
                    return "ERR bad-migrate"
                }
                let low = match (Int64.tryParse(parts[3])) {
                    case Some(v) => v
                    case None => return "ERR bad-range"
                }
                let high = match (Int64.tryParse(parts[4])) {
                    case Some(v) => v
                    case None => return "ERR bad-range"
                }
                let newEpoch = match (Int64.tryParse(parts[5])) {
                    case Some(v) => v
                    case None => return "ERR bad-epoch"
                }
                let range = try {
                    PartitionRange(low, high)
                } catch (_: Exception) {
                    return "ERR bad-range"
                }
                let ok = directory.applyMigration(DomainId(parts[1]), DomainId(parts[2]), range, newEpoch,
                    wallClockMillis() + 300000)
                if (ok) {
                    "MIGRATED ${parts[2]} e${newEpoch}"
                } else {
                    "ERR migrate-rejected"
                }
            case _ => "ERR unknown-command"
        }
    }

    private func acceptLoop(s: TcpServerSocket): Unit {
        while (isRunning.load()) {
            try {
                let raw = s.accept()
                raw.noDelay = true
                spawn {
                    serveConnection(raw)
                }
            } catch (e: Exception) {
                if (isRunning.load()) {
                    log_federation.error("联邦服务 accept 失败: ${e.message}")
                }
            }
        }
    }

    private func serveConnection(raw: TcpSocket): Unit {
        try {
            raw.readTimeout = Duration.second * 5
            let buf = Array<UInt8>(65536, repeat: 0)
            var acc = ArrayList<UInt8>()
            var done = false
            while (!done) {
                let n = raw.read(buf)
                if (n <= 0) {
                    break
                }
                for (i in 0..n) {
                    acc.add(buf[i])
                }
                for (b in acc) {
                    if (b == 10) {
                        done = true
                        break
                    }
                }
                if (acc.size > 1024 * 1024) {
                    break
                }
            }
            let text = String.fromUtf8(acc.toArray())
            let request = match (text.indexOf("\n")) {
                case Some(i) => text[0..i]
                case None => text
            }
            let reply = handleRequest(request)
            raw.write("${reply}\n".toArray())
            raw.close()
        } catch (e: Exception) {
            try {
                raw.close()
            } catch (_: Exception) {
                ()
            }
        }
    }
}

/** 联邦客户端：向区域目录发起请求 */
public class FederationClient {
    private let address: NetworkAddress
    private let timeout: Duration

    public init(address: NetworkAddress, timeout!: Duration = Duration.second * 3) {
        this.address = address
        this.timeout = timeout
    }

    /** 发一行请求，返回应答行 */
    public func request(line: String): String {
        let sock = TcpSocket(address.host, UInt16(address.port))
        try {
            sock.connect(timeout: timeout)
            sock.writeTimeout = timeout
            sock.readTimeout = timeout
            sock.write("${line}\n".toArray())
            let buf = Array<UInt8>(65536, repeat: 0)
            var acc = ArrayList<UInt8>()
            while (true) {
                let n = sock.read(buf)
                if (n <= 0) {
                    break
                }
                for (i in 0..n) {
                    acc.add(buf[i])
                }
                var done = false
                for (b in acc) {
                    if (b == 10) {
                        done = true
                        break
                    }
                }
                if (done) {
                    break
                }
                if (acc.size > 1024 * 1024) {
                    throw IllegalStateException("联邦应答超过 1 MiB")
                }
            }
            sock.close()
            let text = String.fromUtf8(acc.toArray())
            match (text.indexOf("\n")) {
                case Some(i) => text[0..i]
                case None => text
            }
        } catch (e: Exception) {
            try {
                sock.close()
            } catch (_: Exception) {
                ()
            }
            throw e
        }
    }

    /** 登记本域（网关地址缺省为目录自身地址） */
    public func register(domainId: DomainId, regionId: RegionId, epoch: Int64, range: PartitionRange): Bool {
        let reply = request("REGISTER ${domainId.value} ${regionId.value} ${epoch} ${range.low} ${range.high}")
        reply.startsWith("REGISTERED")
    }

    /** 登记本域并给出真实网关地址（跨域转发时用得到） */
    public func registerWithGateway(domainId: DomainId, regionId: RegionId, epoch: Int64, range: PartitionRange,
        gateway: NetworkAddress): Bool {
        let reply = request("REGISTER ${domainId.value} ${regionId.value} ${epoch} ${range.low} ${range.high} " +
            "${gateway.host} ${gateway.port}")
        reply.startsWith("REGISTERED")
    }

    /**
     * 按域迁移（只迁移选中的分区）：目录推进代数，旧域对该范围返回 Moved。
     * @return 目录接受后的新代数文本（如 `MIGRATED d2 e2`）；被拒时返回 `ERR ...`
     */
    public func migrate(from: DomainId, to: DomainId, range: PartitionRange, newEpoch: Int64): String {
        request("MIGRATE ${from.value} ${to.value} ${range.low} ${range.high} ${newEpoch}")
    }

    /** 解析路由 */
    public func resolve(key: EntityKey, minEpoch: Int64): String {
        request("RESOLVE ${key.realm.value} ${key.tenant} ${key.kind} ${key.id} ${minEpoch}")
    }

    /** 取增量 */
    public func delta(sinceRevision: Int64): String {
        request("DELTA ${sinceRevision}")
    }

    /** 转发一条跨域消息 */
    public func forward(message: CrossDomainMessage): String {
        request("FORWARD ${message.hops} ${message.remainingBudgetMillis} ${message.operationId} ${message.token} " +
            "${message.key.realm.value} ${message.key.tenant} ${message.key.kind} ${message.key.id} " +
            encodeBase64(message.payload))
    }
}

/** 墙钟毫秒（跨主机比较只能用墙钟） */
public func wallClockMillis(): Int64 {
    DateTime.now().toUnixTimeStamp().toMilliseconds()
}

/** 简单的 base64（用于把负载放进一行文本协议） */
private let B64_BYTES: Array<UInt8> = Array<UInt8>(64, { i =>
    let table = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
    table[i]
})

public func encodeBase64(text: String): String {
    let bytes = text.toArray()
    let out = ArrayList<UInt8>()
    var i = 0
    while (i < bytes.size) {
        let b0 = Int64(bytes[i])
        let b1 = if (i + 1 < bytes.size) { Int64(bytes[i + 1]) } else { 0 }
        let b2 = if (i + 2 < bytes.size) { Int64(bytes[i + 2]) } else { 0 }
        out.add(B64_BYTES[Int64(b0 >> 2)])
        out.add(B64_BYTES[Int64(((b0 & 0x03) << 4) | (b1 >> 4))])
        if (i + 1 < bytes.size) {
            out.add(B64_BYTES[Int64(((b1 & 0x0F) << 2) | (b2 >> 6))])
        } else {
            out.add(61u8) // '='
        }
        if (i + 2 < bytes.size) {
            out.add(B64_BYTES[Int64(b2 & 0x3F)])
        } else {
            out.add(61u8) // '='
        }
        i += 3
    }
    String.fromUtf8(out.toArray())
}

public func decodeBase64(text: String): Option<String> {
    // 先按字节处理：'=' 表示结束
    var table = HashMap<UInt8, Int64>()
    for (i in 0..64) {
        table[B64_BYTES[i]] = Int64(i)
    }
    let bytes = ArrayList<UInt8>()
    var buffer: Int64 = 0
    var bits: Int64 = 0
    for (c in text.toArray()) {
        if (c == 61u8) { // '='
            break
        }
        match (table.get(c)) {
            case Some(value) =>
                buffer = (buffer << 6) | value
                bits += 6
                if (bits >= 8) {
                    bits -= 8
                    bytes.add(UInt8((buffer >> bits) & 0xFF))
                }
            case None => return None<String>
        }
    }
    try {
        Some(String.fromUtf8(bytes.toArray()))
    } catch (_: Exception) {
        None<String>
    }
}
