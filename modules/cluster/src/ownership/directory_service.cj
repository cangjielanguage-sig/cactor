/*
 * CActor Cluster.Ownership - 真实外部目录服务（TCP）（计划 §13 W06：接入真实外部目录）
 *
 * 这是一个独立进程可运行的目录服务：监听 TCP，按行文本协议应答，
 * 把"资源 -> 当前一代（epoch、持有者、到期）"保存在自己的状态目录里。
 *
 * 为什么不用内存里的假目录：单写协议的保证（双宿主竞争、进程暂停、失去多数时旧代提交为零）
 * 必须在一个"与业务进程分离、崩溃可恢复、状态持久"的协调点上验证，否则只能证明进程内逻辑。
 *
 * 线协议（一行一请求，行内字段用空格分隔，资源与持有者用十六进制编码避免分隔符歧义）：
 *   ACQ <hexResource> <hexHolder> <ttlMillis> <token>   -> OK <epoch> | HELD <epoch> | ERR <code> <msg>
 *   VAL <hexResource> <epoch> <hexHolder> <token>        -> VALID | INVALID | ERR <code> <msg>
 *   REL <hexResource> <epoch> <hexHolder> <token>        -> RELEASED | INVALID | ERR <code> <msg>
 *   PING <token>                                        -> PONG
 *
 * 语义：
 *   - epoch 严格递增：新持有者拿到的 epoch 一定大于历史上任何一代；旧持有者的在途写入因此
 *     在写端（cactor_persistence.CommitStore 的 fencing）被拒绝。
 *   - 同一持有者重复 ACQ：返回当前 epoch 并延长到期（续约），不换代。
 *   - 持有者未释放且未过期时，其他持有者 ACQ 返回 HELD（不签发新代）。
 *   - 到期后（持有者停顿跨过有效期）任何持有者可 ACQ 拿到更大的一代——这就是"进程暂停后被接管"。
 *
 * 状态持久：每个资源一个文件 <stateDir>/<hex(resource)>/lease，内容为 "epoch holder expiresAt"，
 * 原子替换写入。服务重启后 epoch 继续递增（从文件里读回），不会回退。
 */
package cactor_cluster.ownership

import std.net.{TcpServerSocket, TcpSocket, IPSocketAddress}
import std.convert.*
import std.sync.*
import std.time.*
import std.fs.*
import std.collection.*
import cactor_foundation.hashing.{toHex, fromHex}
import cactor_persistence.{OwnershipGrant, wallClockMillis}

/** 目录服务的配置 */
public class DirectoryServiceConfig {
    /** 监听地址（host:port，port=0 表示由系统分配） */
    public let host: String
    public let port: Int32
    /** 状态目录（授权记录持久化在这里） */
    public let stateDir: String
    /** 共享密钥：请求必须携带，否则拒绝（目录是写权的关键协调点，不能匿名访问） */
    public let token: String
    /** 客户端请求超时 */
    public let requestTimeout: Duration

    public init(host: String, port: Int32, stateDir: String, token: String,
        requestTimeout!: Duration = Duration.second * 5) {
        this.host = host
        this.port = port
        this.stateDir = stateDir
        this.token = token
        this.requestTimeout = requestTimeout
    }
}

/** 目录副本的健康探测结果：true = 该副本可用 */
public class DirectoryHealth {
    /** 一次 PING 往返是否成功 */
    public let reachable: Bool
    public let message: String

    public init(reachable: Bool, message: String) {
        this.reachable = reachable
        this.message = message
    }
}

/** 一条授权记录（服务内部与持久化格式） */
struct DirectoryLease {
    let epoch: Int64
    let holder: String
    let expiresAt: Int64

    init(epoch: Int64, holder: String, expiresAt: Int64) {
        this.epoch = epoch
        this.holder = holder
        this.expiresAt = expiresAt
    }

    func encode(): String {
        "${epoch} ${holder} ${expiresAt}"
    }

    static func decode(text: String): Option<DirectoryLease> {
        let parts = text.trimAscii().split(" ")
        if (parts.size != 3) {
            return None<DirectoryLease>
        }
        match (Int64.tryParse(parts[0])) {
            case Some(e) => Some(DirectoryLease(e, parts[1], Int64.parse(parts[2])))
            case None => None<DirectoryLease>
        }
    }
}

/**
 * 目录服务：监听 TCP，按行协议应答，状态持久在 stateDir。
 * 可作为独立进程运行（见 modules/examples/src/ownership_directory）。
 */
public class DirectoryService {
    private let config: DirectoryServiceConfig
    private let running: AtomicBool
    private let mutex = Mutex()
    private var server: Option<TcpServerSocket> = None<TcpServerSocket>
    private var boundPort: Int32 = 0
    // 授权记录：资源 -> 租约
    private let leases = HashMap<String, DirectoryLease>()
    // 统计
    private let requestsServed = AtomicInt64(0)
    private let rejected = AtomicInt64(0)

    public init(config: DirectoryServiceConfig) {
        this.config = config
        this.running = AtomicBool(false)
        this.mutex = Mutex()
        ensureDirectoryExists(config.stateDir)
        loadAll()
    }

    /** 实际监听端口（配置 port=0 时为系统分配的端口） */
    public func port(): Int32 {
        synchronized(mutex) { boundPort }
    }

    public func isRunning(): Bool {
        running.load()
    }

    /** 已处理的请求数 */
    public func requestsServed(): Int64 {
        requestsServed.load()
    }

    /** 因密钥错误或参数错误被拒的请求数 */
    public func rejectedCount(): Int64 {
        rejected.load()
    }

    public func start(): Unit {
        if (!running.compareAndSwap(false, true)) {
            return
        }
        let s = try {
            TcpServerSocket(bindAt: IPSocketAddress(config.host, UInt16(config.port)))
        } catch (e: Exception) {
            running.store(false)
            throw e
        }
        s.reuseAddress = true
        s.bind()
        if (let Some(addr) <- (s.localAddress as IPSocketAddress)) {
            synchronized(mutex) { boundPort = Int32(addr.port) }
        }
        synchronized(mutex) { server = Some(s) }
        spawn {
            acceptLoop(s)
        }
    }

    public func stop(): Unit {
        if (!running.compareAndSwap(true, false)) {
            return
        }
        let srv = synchronized(mutex) { server }
        match (srv) {
            case Some(s) =>
                try { s.close() } catch (_: Exception) {}
            case None => ()
        }
        synchronized(mutex) { server = None }
    }

    private func acceptLoop(s: TcpServerSocket): Unit {
        while (running.load()) {
            let client = try {
                s.accept()
            } catch (_: Exception) {
                break
            }
            spawn {
                handle(client)
            }
        }
    }

    private func handle(client: TcpSocket): Unit {
        try {
            client.readTimeout = config.requestTimeout
            client.writeTimeout = config.requestTimeout
            while (running.load()) {
                match (readLine(client)) {
                    case Some(line) =>
                        if (!line.isEmpty()) {
                            requestsServed.fetchAdd(1)
                            let reply = dispatch(line)
                            client.write("${reply}\n".toArray())
                        }
                    case None => return
                }
            }
        } catch (_: Exception) {
            // 客户端断开或超时：连接结束
        } finally {
            try { client.close() } catch (_: Exception) {}
        }
    }

    /** 读一行（以 \n 结尾）；对端关闭返回 None */
    private func readLine(client: TcpSocket): Option<String> {
        let buf = Array<UInt8>(1024, repeat: 0)
        let acc = ArrayList<UInt8>()
        var done = false
        var result: Option<String> = None<String>
        while (!done) {
            let n = client.read(buf)
            if (n <= 0) {
                done = true
            } else {
                for (i in 0..n) {
                    let b = buf[i]
                    if (b == 10u8) {
                        result = Some(String.fromUtf8(acc.toArray()))
                        done = true
                    } else {
                        acc.add(b)
                    }
                }
                if (acc.size > 8192) {
                    done = true
                    result = None<String>
                }
            }
        }
        result
    }

    /** 处理一行请求并返回应答行 */
    public func dispatch(line: String): String {
        let parts = line.trimAscii().split(" ")
        if (parts.isEmpty()) {
            rejected.fetchAdd(1)
            return "ERR BAD_REQUEST 空请求"
        }
        let token = match (parts.size) {
            case 0 => ""
            case _ => parts[parts.size - 1]
        }
        if (token != config.token) {
            rejected.fetchAdd(1)
            return "ERR UNAUTHORIZED 共享密钥不匹配"
        }
        match (parts[0]) {
            case "PING" => "PONG"
            case "ACQ" => handleAcquire(parts)
            case "VAL" => handleValidate(parts)
            case "REL" => handleRelease(parts)
            case _ =>
                rejected.fetchAdd(1)
                "ERR BAD_REQUEST 未知命令 ${parts[0]}"
        }
    }

    private func handleAcquire(parts: Array<String>): String {
        if (parts.size != 5) {
            rejected.fetchAdd(1)
            return "ERR BAD_REQUEST ACQ 需要 4 个参数"
        }
        let resource = match (decodeField(parts[1])) {
            case Some(r) => r
            case None =>
                rejected.fetchAdd(1)
                return "ERR BAD_REQUEST 资源编码非法"
        }
        let holder = match (decodeField(parts[2])) {
            case Some(h) => h
            case None =>
                rejected.fetchAdd(1)
                return "ERR BAD_REQUEST 持有者编码非法"
        }
        let ttl = match (Int64.tryParse(parts[3])) {
            case Some(t) where t > 0 => t
            case _ =>
                rejected.fetchAdd(1)
                return "ERR BAD_REQUEST ttl 非法"
        }
        synchronized(mutex) {
            let now = wallClockMillis()
            let existing = leases.get(resource)
            match (existing) {
                case Some(l) where l.holder == holder =>
                    // 同一持有者续约：epoch 不变，只延长到期
                    let renewed = DirectoryLease(l.epoch, holder, now + ttl)
                    persist(resource, renewed)
                    leases[resource] = renewed
                    return "OK ${l.epoch}"
                case Some(l) where now < l.expiresAt =>
                    // 仍被他人有效持有：不签发新代
                    return "HELD ${l.epoch}"
                case _ => ()
            }
            // 新一代：epoch 严格递增（历史上最大 + 1）
            let nextEpoch = match (existing) {
                case Some(l) => l.epoch + 1
                case None => 1
            }
            let lease = DirectoryLease(nextEpoch, holder, now + ttl)
            persist(resource, lease)
            leases[resource] = lease
            "OK ${nextEpoch}"
        }
    }

    private func handleValidate(parts: Array<String>): String {
        if (parts.size != 5) {
            rejected.fetchAdd(1)
            return "ERR BAD_REQUEST VAL 需要 4 个参数"
        }
        let resource = match (decodeField(parts[1])) {
            case Some(r) => r
            case None =>
                rejected.fetchAdd(1)
                return "ERR BAD_REQUEST 资源编码非法"
        }
        let epoch = match (Int64.tryParse(parts[2])) {
            case Some(e) => e
            case None =>
                rejected.fetchAdd(1)
                return "ERR BAD_REQUEST epoch 非法"
        }
        let holder = match (decodeField(parts[3])) {
            case Some(h) => h
            case None =>
                rejected.fetchAdd(1)
                return "ERR BAD_REQUEST 持有者编码非法"
        }
        synchronized(mutex) {
            match (leases.get(resource)) {
                case Some(l) where l.epoch == epoch && l.holder == holder && wallClockMillis() < l.expiresAt => "VALID"
                case _ => "INVALID"
            }
        }
    }

    private func handleRelease(parts: Array<String>): String {
        if (parts.size != 5) {
            rejected.fetchAdd(1)
            return "ERR BAD_REQUEST REL 需要 4 个参数"
        }
        let resource = match (decodeField(parts[1])) {
            case Some(r) => r
            case None =>
                rejected.fetchAdd(1)
                return "ERR BAD_REQUEST 资源编码非法"
        }
        let epoch = match (Int64.tryParse(parts[2])) {
            case Some(e) => e
            case None =>
                rejected.fetchAdd(1)
                return "ERR BAD_REQUEST epoch 非法"
        }
        let holder = match (decodeField(parts[3])) {
            case Some(h) => h
            case None =>
                rejected.fetchAdd(1)
                return "ERR BAD_REQUEST 持有者编码非法"
        }
        synchronized(mutex) {
            match (leases.get(resource)) {
                case Some(l) where l.epoch == epoch && l.holder == holder =>
                    // 释放只让租约过期，不回退 epoch：下一位持有者拿到更大的一代
                    persist(resource, DirectoryLease(l.epoch, holder, 0))
                    leases[resource] = DirectoryLease(l.epoch, holder, 0)
                    "RELEASED"
                case _ => "INVALID"
            }
        }
    }

    private func leasePath(resource: String): String {
        "${config.stateDir}/${toHex(resource.toArray())}/lease"
    }

    private func persist(resource: String, lease: DirectoryLease): Unit {
        let dir = "${config.stateDir}/${toHex(resource.toArray())}"
        ensureDirectoryExists(dir)
        writeFileAtomic("${dir}/lease", lease.encode().toArray())
    }

    private func loadAll(): Unit {
        if (!exists(config.stateDir)) {
            return
        }
        for (info in Directory.readFrom(config.stateDir)) {
            let path = "${config.stateDir}/${info.name}/lease"
            if (!exists(path)) {
                continue
            }
            match (DirectoryLease.decode(String.fromUtf8(File.readFrom(path)))) {
                case Some(lease) =>
                    let resource = match (fromHex(info.name)) {
                        case Some(bytes) => String.fromUtf8(bytes)
                        case None => ""
                    }
                    if (!resource.isEmpty()) {
                        leases[resource] = lease
                    }
                case None => ()
            }
        }
    }
}

/** 十六进制字段解码（协议里资源与持有者都编码过） */
func decodeField(text: String): Option<String> {
    match (fromHex(text)) {
        case Some(bytes) =>
            try {
                Some(String.fromUtf8(bytes))
            } catch (_: Exception) {
                None<String>
            }
        case None => None<String>
    }
}
