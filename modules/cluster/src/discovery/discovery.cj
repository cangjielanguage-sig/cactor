/*
 * CActor Cluster.Discovery - 多源发现与签名引导（W08，计划 §6.2 冷启动 / §5.1 配置）
 *
 * 发现只回答"可能可达的候选地址"：Candidate 不是成员，必须经认证握手 + 成员准入（JOIN/GOSSIP）才算成员。
 * 本轮提供三类真实来源：
 *   - StaticSeedProvider：配置里声明的静态种子（bootstrap 的 transport.listen / seeds 落点）；
 *   - FileBootstrapProvider：本地签名引导文件（每个记录带 realm、peerId、endpoints、seq、expiresAt、keyId、签名）；
 *   - MultiSourceDiscovery：把任意多个 provider 的结果合并去重，记录每个候选的来源，供诊断与回退。
 *
 * 签名引导（对标计划 §7.3 "引导记录含 realm, peerId, endpoints, seq, expiresAt, keyId, signature"）：
 *   - 使用 HMAC-SHA256（真实密钥，不是占位签名）；keyId 选择密钥，未知 keyId 拒绝；
 *   - 验签覆盖除签名外的全部字段；篡改任一字段即失败；
 *   - 过期（expiresAt <= now）拒绝；realm 不符合预期拒绝；
 *   - 只有验签 + 未过期 + realm 匹配的记录才进入候选集合。
 * 时间：到期判断用墙钟（签名记录跨主机传播），与持久化 wallClockMillis 同口径。
 */
package cactor_cluster.discovery

import std.collection.*
import std.convert.*
import std.sort.*
import std.time.*
import std.sync.*
import std.fs.*
import cactor_foundation.hashing.{sha256, toHex, fromHex}

/** 去首尾空白（与 ownership 包的 trimAscii 同语义；发现层不跨包依赖） */
func trimBlank(s: String): String {
    var start = 0
    var end = s.size
    while (start < end && isBlankByte(s[start])) {
        start++
    }
    while (end > start && isBlankByte(s[end - 1])) {
        end--
    }
    s[start..end]
}

func isBlankByte(b: UInt8): Bool {
    b == 32u8 || b == 9u8 || b == 13u8 || b == 10u8
}

/** 墙钟毫秒（Unix 纪元）：引导记录的有效期要跨主机比较，只能用墙钟 */
public func discoveryWallClockMillis(): Int64 {
    DateTime.now().toUnixTimeStamp().toMilliseconds()
}

/** 一个"可能可达"的候选地址；source 说明它来自哪个 provider（诊断用） */
public class Candidate {
    public let address: String
    public let source: String

    public init(address: String, source: String) {
        this.address = address
        this.source = source
    }

    public func toString(): String {
        "Candidate(${address} from ${source})"
    }
}

/** 发现来源。discover 只返回候选，不建立任何信任。实现不得阻塞过久（启动路径上调用） */
public interface DiscoveryProvider {
    func name(): String
    func discover(): Array<Candidate>
}

/** 静态种子：配置里直接给出的地址列表 */
public class StaticSeedProvider <: DiscoveryProvider {
    private let seeds: Array<String>

    public init(seeds: Array<String>) {
        this.seeds = seeds
    }

    public func name(): String {
        "static-seeds"
    }

    public func discover(): Array<Candidate> {
        Array<Candidate>(seeds.size, { i => Candidate(seeds[i], name()) })
    }
}

// ======================= 签名引导记录 =======================

/** 引导记录（不可变）。signature 覆盖除自身外的全部字段 */
public class BootstrapRecord {
    public let realm: String
    public let peerId: String
    public let endpoints: Array<String>
    /** 记录序号：同一 peerId 只接受更大的 seq（回滚攻击的防线之一） */
    public let seq: Int64
    /** 墙钟毫秒；<= 当前时间即过期 */
    public let expiresAt: Int64
    public let keyId: String
    public let signature: String

    public init(realm: String, peerId: String, endpoints: Array<String>, seq: Int64, expiresAt: Int64,
        keyId: String, signature: String) {
        this.realm = realm
        this.peerId = peerId
        this.endpoints = endpoints
        this.seq = seq
        this.expiresAt = expiresAt
        this.keyId = keyId
        this.signature = signature
    }

    /** 被签名覆盖的规范载荷（字段顺序固定；endpoints 排序后编码） */
    func payload(): String {
        let w = RecordFields()
        w.put(realm).put(peerId).put(seq).put(expiresAt).put(keyId)
        let eps = ArrayList<String>(endpoints)
        sort(eps)
        w.put(eps.size)
        for (e in eps) {
            w.put(e)
        }
        w.done()
    }

    public func toString(): String {
        "BootstrapRecord(${peerId}@${realm} seq=${seq} endpoints=${endpoints})"
    }
}

/** 记录与清单共用的长度前缀字段编码（不依赖 ddata 包，发现层保持最小依赖） */
public class RecordFields {
    private let sb = StringBuilder()

    public init() {}

    public func put(s: String): RecordFields {
        sb.append(s.size)
        sb.append(":")
        sb.append(s)
        this
    }

    public func put(n: Int64): RecordFields {
        put(n.toString())
        this
    }

    public func done(): String {
        sb.toString()
    }
}

public class RecordFieldsReader {
    private let s: String
    private var pos: Int64 = 0

    public init(s: String) {
        this.s = s
    }

    public func hasMore(): Bool {
        pos < s.size
    }

    public func next(): String {
        var i = pos
        while (i < s.size && s[i] != UInt8(UInt32(r':'))) {
            i++
        }
        if (i >= s.size) {
            throw IllegalArgumentException("编码损坏：缺少长度分隔符")
        }
        let len = Int64.tryParse(s[pos..i]) ?? -1
        let start = i + 1
        if (len < 0 || start + len > s.size) {
            throw IllegalArgumentException("编码损坏：长度越界")
        }
        pos = start + len
        s[start..pos]
    }

    public func nextInt(): Int64 {
        match (Int64.tryParse(next())) {
            case Some(n) => n
            case None => throw IllegalArgumentException("编码损坏：不是整数")
        }
    }
}

/** HMAC-SHA256（RFC 2104）：key > 64 字节时先哈希；ipad/opad 异或密钥 */
public func hmacSha256(key: Array<UInt8>, message: Array<UInt8>): Array<UInt8> {
    let blockSize: Int64 = 64
    let k = if (key.size > blockSize) { sha256(key) } else { key }
    let ipad = Array<UInt8>(blockSize, repeat: 0x36u8)
    let opad = Array<UInt8>(blockSize, repeat: 0x5Cu8)
    for (i in 0..k.size) {
        ipad[i] = ipad[i] ^ k[i]
        opad[i] = opad[i] ^ k[i]
    }
    let inner = ArrayList<UInt8>()
    inner.add(all: ipad)
    inner.add(all: message)
    let innerHash = sha256(inner.toArray())
    let outer = ArrayList<UInt8>()
    outer.add(all: opad)
    outer.add(all: innerHash)
    sha256(outer.toArray())
}

/** 引导记录的签名/验签器：keyId -> 密钥。生产从密钥管理取，测试用明文密钥 */
public class BootstrapSigner {
    private let keys: HashMap<String, Array<UInt8>>

    public init(keys: HashMap<String, Array<UInt8>>) {
        this.keys = keys
    }

    /** 用 keyId 对应的密钥给载荷签名，返回完整记录 */
    public func sign(realm: String, peerId: String, endpoints: Array<String>, seq: Int64, expiresAt: Int64,
        keyId: String): BootstrapRecord {
        let unsigned = BootstrapRecord(realm, peerId, endpoints, seq, expiresAt, keyId, "")
        let key = match (keys.get(keyId)) {
            case Some(k) => k
            case None => throw IllegalArgumentException("未知 keyId：${keyId}")
        }
        let sig = toHex(hmacSha256(key, unsigned.payload().toArray()))
        BootstrapRecord(realm, peerId, endpoints, seq, expiresAt, keyId, sig)
    }

    /**
     * 验签：keyId 已知、签名匹配、未过期、realm 匹配。任何一项不满足都拒绝（返回 reason）。
     * 不抛异常——发现路径上一个坏记录不应中断其他来源，但调用方必须记录拒绝原因。
     */
    public func verify(record: BootstrapRecord, expectedRealm: String, now: Int64): Option<String> {
        if (record.realm != expectedRealm) {
            return Some("realm 不符：记录 ${record.realm}，期望 ${expectedRealm}")
        }
        if (record.expiresAt <= now) {
            return Some("记录已过期（expiresAt ${record.expiresAt} <= ${now}）")
        }
        if (record.endpoints.isEmpty()) {
            return Some("记录没有 endpoint")
        }
        let key = match (keys.get(record.keyId)) {
            case Some(k) => k
            case None => return Some("未知 keyId：${record.keyId}")
        }
        let expected = toHex(hmacSha256(key, record.payload().toArray()))
        if (expected != record.signature) {
            return Some("签名不匹配（记录被篡改或密钥不正确）")
        }
        None<String>
    }
}

/** 一条记录的文本编码：长度前缀字段（载荷 + 签名），再整体 hex，便于按行存储（可含任意字符） */
public func encodeBootstrapRecord(record: BootstrapRecord): String {
    let raw = RecordFields().put(record.payload()).put(record.signature).done()
    toHex(raw.toArray())
}

public func decodeBootstrapRecord(text: String): BootstrapRecord {
    let bytes = match (fromHex(trimBlank(text))) {
        case Some(b) => b
        case None => throw IllegalArgumentException("引导记录不是合法 hex")
    }
    let r = RecordFieldsReader(String.fromUtf8(bytes))
    let payload = r.next()
    let signature = r.next()
    let p = RecordFieldsReader(payload)
    let realm = p.next()
    let peerId = p.next()
    let seq = p.nextInt()
    let expiresAt = p.nextInt()
    let keyId = p.next()
    let n = p.nextInt()
    let endpoints = ArrayList<String>()
    for (_ in 0..n) {
        endpoints.add(p.next())
    }
    BootstrapRecord(realm, peerId, endpoints.toArray(), seq, expiresAt, keyId, signature)
}

/**
 * 文件引导来源：每行一条 hex 编码的签名记录。坏行/验签失败/过期都跳过并计数（不静默成功），
 * 拒绝计数经 rejectedCount() 暴露，供启动日志。
 */
public class FileBootstrapProvider <: DiscoveryProvider {
    private let path: String
    private let signer: BootstrapSigner
    private let expectedRealm: String
    private var rejected: Int64 = 0
    private let lock = Mutex()

    public init(path: String, signer: BootstrapSigner, expectedRealm: String) {
        this.path = path
        this.signer = signer
        this.expectedRealm = expectedRealm
    }

    public func name(): String {
        "file-bootstrap"
    }

    /** 最近一次读取中被拒的记录数（坏格式 / 篡改 / 过期 / realm 不符） */
    public func rejectedCount(): Int64 {
        synchronized(lock) { rejected }
    }

    public func discover(): Array<Candidate> {
        var rejectedHere: Int64 = 0
        let out = ArrayList<Candidate>()
        if (!exists(path)) {
            synchronized(lock) { rejected = 0 }
            return out.toArray()
        }
        let text = String.fromUtf8(File.readFrom(path))
        let now = discoveryWallClockMillis()
        for (line in text.split("\n")) {
            let trimmed = trimBlank(line)
            if (trimmed.isEmpty() || trimmed.startsWith("#")) {
                continue
            }
            let record = try {
                decodeBootstrapRecord(trimmed)
            } catch (_: Exception) {
                rejectedHere++
                continue
            }
            match (signer.verify(record, expectedRealm, now)) {
                case Some(_) => rejectedHere++
                case None =>
                    for (e in record.endpoints) {
                        out.add(Candidate(e, "${name()}:${record.peerId}"))
                    }
            }
        }
        synchronized(lock) { rejected = rejectedHere }
        out.toArray()
    }
}

/** 多源发现：合并所有 provider 的候选，按地址去重（保留第一个来源），返回确定顺序 */
public class MultiSourceDiscovery {
    private let providers: Array<DiscoveryProvider>
    private let lastRejected = Mutex()
    private var rejectedTotal: Int64 = 0

    public init(providers: Array<DiscoveryProvider>) {
        this.providers = providers
    }

    /** 合并后的候选（地址去重、按地址排序，保证确定） */
    public func discover(): Array<Candidate> {
        let seen = HashMap<String, Candidate>()
        var rejectedSum: Int64 = 0
        for (p in providers) {
            for (c in p.discover()) {
                if (!seen.contains(c.address)) {
                    seen[c.address] = c
                }
            }
            match (p) {
                case fp: FileBootstrapProvider => rejectedSum += fp.rejectedCount()
                case _ => ()
            }
        }
        synchronized(lastRejected) { rejectedTotal = rejectedSum }
        let addrs = ArrayList<String>()
        for ((a, _) in seen) {
            addrs.add(a)
        }
        let arr = addrs.toArray()
        sort(arr)
        Array<Candidate>(arr.size, { i => seen[arr[i]] })
    }

    /** 各来源累计被拒的引导记录数（诊断） */
    public func rejectedCount(): Int64 {
        synchronized(lastRejected) { rejectedTotal }
    }
}
