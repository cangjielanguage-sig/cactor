/*
 * CActor Overlay - DHT 节点（真实 TCP RPC）
 *
 * 线协议（一行一请求，UTF-8 文本）：
 *   PING <peerId>
 *   FIND_NODE <targetPeerId> <k>            → 返回 "NODES <peerId> <addr> <inc> ..." 最多 k 个
 *   STORE <key> <ttlMs> <payload>           → 返回 "STORED <key>"
 *   FIND_VALUE <key>                        → 返回 "VALUE <key> <payload> <expiresAt>" 或 "NONE <key>"
 *   GET_PEERS                               → 返回本节点已知端点（用于加入）
 *
 * 查询预算：并发度 α、最多 maxRpcPerQuery 次 RPC；**超预算即返回当前最优结果**，
 * 不为了"查到"而无限发 RPC（计划 §7.3 的查询总预算）。
 *
 * 诚实说明：明文 TCP 上的自研文本协议，**没有加密与身份验证**；
 * 生产部署应把它放在已认证的通道上（TLS 或共享密钥之上），或只用于受信任网络。
 */
package cactor_overlay

import std.collection.*
import std.convert.*
import std.net.*
import std.sync.*
import std.time.*
import cactor_foundation.network.{NetworkAddress}
import cactor_foundation.hashing.{fromHex}
import cactor_foundation.logging.{Logger, Logging}

let log_dhtnode: Logger = Logging.logger("cactor_overlay.dhtnode")

/** DHT RPC 的执行器：把一次请求发到一个对端并读回应答 */
public interface DhtTransport {
    /** 向 peer 发一行请求，返回应答行（不含换行）；失败抛异常 */
    func request(peer: NetworkAddress, line: String, timeout: Duration): String
}

/** 基于真实 TCP 的 DHT 传输：每次请求一个短连接（简单、可测，代价是每次都要握手） */
public class TcpDhtTransport <: DhtTransport {
    private let connectTimeout: Duration

    public init(connectTimeout!: Duration = Duration.second * 2) {
        this.connectTimeout = connectTimeout
    }

    public func request(peer: NetworkAddress, line: String, timeout: Duration): String {
        let sock = TcpSocket(peer.host, UInt16(peer.port))
        try {
            sock.connect(timeout: connectTimeout)
            sock.writeTimeout = timeout
            sock.readTimeout = timeout
            sock.write("${line}\n".toArray())
            let buf = Array<UInt8>(4096, repeat: 0)
            var acc = ArrayList<UInt8>()
            while (true) {
                let n = sock.read(buf)
                if (n <= 0) {
                    break
                }
                for (i in 0..n) {
                    acc.add(buf[i])
                }
                // 收到换行即结束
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
                if (acc.size > 65536) {
                    throw IllegalStateException("DHT 应答超过 64 KiB")
                }
            }
            sock.close()
            let text = String.fromUtf8(acc.toArray())
            let idx = text.indexOf("\n")
            if (idx.isSome()) {
                text[0..idx.getOrThrow()]
            } else {
                text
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
}

/** 本节点存的值 */
private class StoredValue {
    let value: DhtValue
    init(value: DhtValue) {
        this.value = value
    }
}

/**
 * DHT 节点：持有路由表与本地值表，提供 PING / FIND_NODE / STORE / FIND_VALUE。
 */
public class DhtNode {
    public let identity: OverlayIdentity
    private let table: RoutingTable
    private let settings: DhtSettings
    private let transport: DhtTransport
    private let mutex = Mutex()
    private let values: HashMap<String, StoredValue> = HashMap<String, StoredValue>()
    private var server: Option<TcpServerSocket> = None
    private let isRunning = AtomicBool(false)
    private var boundPort: Int32
    private let rpcCounter = AtomicInt64(0)

    public init(identity: OverlayIdentity, settings!: DhtSettings = DhtSettings(),
        transport!: DhtTransport = TcpDhtTransport()) {
        this.identity = identity
        this.settings = settings
        this.transport = transport
        this.table = RoutingTable(identity.peerId, settings: settings)
        this.boundPort = if (identity.endpoints.size > 0) { identity.endpoints[0].port } else { 0 }
    }

    public func routingTable(): RoutingTable {
        table
    }

    /** 本节点实际 RPC 次数（诊断：验证查询预算） */
    public func rpcCount(): Int64 {
        rpcCounter.load()
    }

    /** 启动监听（接受其它节点的请求） */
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

    public func localAddress(): NetworkAddress {
        let host = if (identity.endpoints.size > 0) { identity.endpoints[0].host } else { "127.0.0.1" }
        NetworkAddress(host, boundPort)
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

    /** 加入网络：把自己的端点告知一个已知对端 */
    public func join(bootstrap: NetworkAddress, timeout!: Duration = Duration.second * 3): Bool {
        try {
            let reply = transport.request(bootstrap, "PING ${identity.peerId.toString()}", timeout)
            return reply.startsWith("PONG")
        } catch (e: Exception) {
            log_dhtnode.debug("加入 ${bootstrap.toString()} 失败: ${e.message}")
            return false
        }
    }

    /** 存储一个值（本地） */
    public func store(value: DhtValue): Unit {
        synchronized(mutex) { values[value.key] = StoredValue(value) }
    }

    /** 本地取值 */
    public func localValue(key: String, now: Int64): Option<DhtValue> {
        synchronized(mutex) {
            match (values.get(key)) {
                case Some(v) =>
                    if (v.value.isExpired(now)) {
                        None<DhtValue>
                    } else {
                        Some(v.value)
                    }
                case None => None<DhtValue>
            }
        }
    }

    /** 把端点加入路由表 */
    public func addPeer(endpoint: PeerEndpoint, failureDomain!: String = ""): Bool {
        table.add(endpoint, PeerQuality.initial(failureDomain))
    }

    /**
     * 查找值：迭代查询最近的节点，**RPC 次数与并发度都受限**。
     * 找到即返回；预算用尽则返回已知的最好结果（可能为 None）。
     */
    public func findValue(key: String, timeout: Duration): DhtLookupResult {
        let target = hashKey(key)
        let visited = ArrayList<PeerEndpoint>()
        let seen = HashSet<String>()
        var rpc = 0
        // 先看本地
        if (let Some(v) <- localValue(key, wallClockMillis())) {
            return DhtLookupResult(key, Some(v), 0, visited.toArray())
        }
        let shortlist = ArrayList<PeerEndpoint>()
        for (e in table.closestTo(target, settings.bucketSize * 2)) {
            shortlist.add(e)
        }
        while (rpc < settings.maxRpcPerQuery) {
            // 取 α 个"还没问过"的最近节点
            let batch = ArrayList<PeerEndpoint>()
            for (e in shortlist) {
                if (batch.size >= settings.queryConcurrency) {
                    break
                }
                let id = e.peerId.toString()
                if (!seen.contains(id)) {
                    seen.add(id)
                    batch.add(e)
                    visited.add(e)
                }
            }
            if (batch.size == 0) {
                break
            }
            for (peer in batch) {
                if (rpc >= settings.maxRpcPerQuery) {
                    break
                }
                rpc++
                rpcCounter.fetchAdd(1)
                try {
                    let reply = transport.request(peer.address, "FIND_VALUE ${key}", timeout)
                    let parts = reply.split(" ")
                    if (parts.size >= 4 && parts[0] == "VALUE") {
                        let expiresAt = match (Int64.tryParse(parts[3])) {
                            case Some(v) => v
                            case None => 0
                        }
                        let publisher = PeerEndpoint(identity.peerId, localAddress(), identity.incarnation)
                        let value = DhtValue(key, parts[2], expiresAt, publisher)
                        return DhtLookupResult(key, Some(value), rpc, visited.toArray())
                    }
                } catch (e: Exception) {
                    log_dhtnode.debug("FIND_VALUE ${key} 到 ${peer.address.toString()} 失败: ${e.message}")
                }
            }
        }
        DhtLookupResult(key, None<DhtValue>, rpc, visited.toArray())
    }

    /** 查找最近的节点（迭代查询，受同样的预算约束） */
    public func findNode(target: PeerId, timeout: Duration): Array<PeerEndpoint> {
        let visited = ArrayList<PeerEndpoint>()
        let seen = HashSet<String>()
        var rpc = 0
        let shortlist = ArrayList<PeerEndpoint>()
        for (e in table.closestTo(target, settings.bucketSize * 2)) {
            shortlist.add(e)
        }
        while (rpc < settings.maxRpcPerQuery) {
            let batch = ArrayList<PeerEndpoint>()
            for (e in shortlist) {
                if (batch.size >= settings.queryConcurrency) {
                    break
                }
                let id = e.peerId.toString()
                if (!seen.contains(id)) {
                    seen.add(id)
                    batch.add(e)
                    visited.add(e)
                }
            }
            if (batch.size == 0) {
                break
            }
            for (peer in batch) {
                if (rpc >= settings.maxRpcPerQuery) {
                    break
                }
                rpc++
                rpcCounter.fetchAdd(1)
                try {
                    let reply = transport.request(peer.address,
                        "FIND_NODE ${target.toString()} ${settings.bucketSize}", timeout)
                    for (e in parseEndpoints(reply)) {
                        if (!seen.contains(e.peerId.toString())) {
                            shortlist.add(e)
                            table.add(e, PeerQuality.initial(""))
                        }
                    }
                } catch (e: Exception) {
                    log_dhtnode.debug("FIND_NODE 到 ${peer.address.toString()} 失败: ${e.message}")
                }
            }
        }
        visited.toArray()
    }

    /** 解析 "NODES <peerId> <host> <port> <inc> ..." 形式的应答 */
    public static func parseEndpoints(reply: String): Array<PeerEndpoint> {
        let out = ArrayList<PeerEndpoint>()
        let parts = reply.split(" ")
        if (parts.isEmpty() || parts[0] != "NODES") {
            return out.toArray()
        }
        var i = 1
        while (i + 3 < parts.size) {
            let idText = parts[i]
            let host = parts[i + 1]
            let port = match (Int32.tryParse(parts[i + 2])) {
                case Some(p) => p
                case None => break
            }
            let inc = match (Int64.tryParse(parts[i + 3])) {
                case Some(v) => v
                case None => break
            }
            let idBytes = match (fromHex(idText)) {
                case Some(b) => b
                case None => break
            }
            if (idBytes.size != 16) {
                break
            }
            out.add(PeerEndpoint(PeerId(idBytes), NetworkAddress(host, port), inc))
            i += 4
        }
        out.toArray()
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
                    log_dhtnode.error("DHT accept 失败: ${e.message}")
                }
            }
        }
    }

    private func serveConnection(raw: TcpSocket): Unit {
        try {
            raw.readTimeout = Duration.second * 5
            let buf = Array<UInt8>(8192, repeat: 0)
            let n = raw.read(buf)
            if (n <= 0) {
                raw.close()
                return
            }
            let line = String.fromUtf8(buf[0..n])
            let request = match (line.indexOf("\n")) {
                case Some(i) => line[0..i]
                case None => line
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

    /** 处理一行请求（公开以便测试直接驱动） */
    public func handleRequest(request: String): String {
        let parts = request.split(" ")
        if (parts.isEmpty()) {
            return "ERR empty"
        }
        match (parts[0]) {
            case "PING" => "PONG ${identity.peerId.toString()}"
            case "FIND_NODE" =>
                if (parts.size < 2) {
                    return "ERR bad-find-node"
                }
                let targetBytes = match (fromHex(parts[1])) {
                    case Some(b) => b
                    case None => return "ERR bad-peer-id"
                }
                if (targetBytes.size != 16) {
                    return "ERR bad-peer-id"
                }
                let k = if (parts.size >= 3) {
                    match (Int64.tryParse(parts[2])) {
                        case Some(v) => v
                        case None => settings.bucketSize
                    }
                } else {
                    settings.bucketSize
                }
                let found = table.closestTo(PeerId(targetBytes), k)
                let sb = StringBuilder()
                sb.append("NODES")
                for (e in found) {
                    sb.append(" ${e.peerId.toString()} ${e.address.host} ${e.address.port} ${e.incarnation}")
                }
                sb.toString()
            case "STORE" =>
                if (parts.size < 4) {
                    return "ERR bad-store"
                }
                let ttl = match (Int64.tryParse(parts[2])) {
                    case Some(v) => v
                    case None => return "ERR bad-ttl"
                }
                let publisher = PeerEndpoint(identity.peerId, localAddress(), identity.incarnation)
                let value = DhtValue(parts[1], parts[3], wallClockMillis() + ttl, publisher)
                store(value)
                "STORED ${parts[1]}"
            case "FIND_VALUE" =>
                if (parts.size < 2) {
                    return "ERR bad-find-value"
                }
                match (localValue(parts[1], wallClockMillis())) {
                    case Some(v) => "VALUE ${v.key} ${v.payload} ${v.expiresAt}"
                    case None => "NONE ${parts[1]}"
                }
            case "GET_PEERS" =>
                let sb = StringBuilder()
                sb.append("NODES")
                for (e in table.allEndpoints()) {
                    sb.append(" ${e.peerId.toString()} ${e.address.host} ${e.address.port} ${e.incarnation}")
                }
                sb.toString()
            case _ => "ERR unknown-command"
        }
    }
}

/** 键到 PeerId 的映射（与键空间无关的确定性哈希） */
public func hashKey(key: String): PeerId {
    PeerId.derive("dht-key:${key}".toArray())
}

/** 墙钟毫秒（DHT 值的到期时间跨主机比较，只能用墙钟） */
public func wallClockMillis(): Int64 {
    DateTime.now().toUnixTimeStamp().toMilliseconds()
}
