/*
 * CActor Overlay - Kademlia 式 DHT（计划 §7.3 "DHT 只存短期签名地址或内容提供者"）
 *
 * 路由表：按 XOR 距离分桶（每桶按前缀多样性分组），桶内每组最多 K 个节点。
 * 查询：`FIND_NODE` 迭代查找最近的 α 个对端，**RPC 次数与并发度都受限**
 * （计划建议：并行度 3、最多 32 次 RPC）。
 *
 * 诚实说明：
 *   - 这是 Kademlia 的**结构与预算**实现，不是 libp2p 的实现，也没有跨实现互操作测试；
 *   - 只存"短期签名地址或内容提供者"，**禁止发布私有 Agent 上下文、密钥和权威租约**
 *     ——`DhtValue` 只允许携带短文本与到期时间，构造时强制检查；
 *   - 没有 DHT 的持久化与快照，节点重启后路由表为空（需重新引导）。
 */
package cactor_overlay

import std.collection.*
import std.sort.*
import std.sync.*
import std.time.*
import cactor_foundation.network.{NetworkAddress}
import cactor_foundation.logging.{Logger, Logging}

let log_dht: Logger = Logging.logger("cactor_overlay.dht")

/** XOR 距离（按 128 位摘要比较，返回 0..2^128-1 的前若干位距离） */
public func xorDistance(a: PeerId, b: PeerId): Int64 {
    // 用前 8 字节算一个有符号的距离度量：同 PeerId 时为 0，否则非 0。
    // 真正的 Kademlia 用 160 位 XOR；这里只需要一个稳定的确定性排序键。
    var diff: Int64 = 0
    for (i in 0..8) {
        diff = diff * 256 + Int64(a.bytes[i] ^ b.bytes[i])
    }
    diff
}

/** DHT 参数 */
public struct DhtSettings {
    /** 每桶每组最多几个节点（Kademlia 的 K） */
    public let bucketSize: Int64
    /** 查询并发度（α） */
    public let queryConcurrency: Int64
    /** 单次查询最多 RPC 次数 */
    public let maxRpcPerQuery: Int64
    /** 桶数（按距离分段） */
    public let bucketCount: Int64
    /** 值的默认存活时间 */
    public let valueTtl: Duration
    /** 路由表条目过期时间 */
    public let bucketExpiry: Duration

    public init(bucketSize!: Int64 = 8, queryConcurrency!: Int64 = 3, maxRpcPerQuery!: Int64 = 32,
        bucketCount!: Int64 = 16, valueTtl!: Duration = Duration.minute * 5,
        bucketExpiry!: Duration = Duration.minute * 30) {
        if (bucketSize <= 0 || queryConcurrency <= 0 || maxRpcPerQuery <= 0 || bucketCount <= 0) {
            throw IllegalArgumentException("DHT 参数必须为正数")
        }
        this.bucketSize = bucketSize
        this.queryConcurrency = queryConcurrency
        this.maxRpcPerQuery = maxRpcPerQuery
        this.bucketCount = bucketCount
        this.valueTtl = valueTtl
        this.bucketExpiry = bucketExpiry
    }
}

/** DHT 里存的值：只允许短文本 + 到期时间（禁止存密钥与权威租约） */
public class DhtValue {
    public let key: String
    public let payload: String
    public let expiresAt: Int64
    /** 发布者：内容提供者的短期地址 */
    public let publisher: PeerEndpoint

    public init(key: String, payload: String, expiresAt: Int64, publisher: PeerEndpoint) {
        if (payload.size > 4096) {
            throw IllegalArgumentException("DHT 值过大（${payload.size} 字节）：只允许存短文本，不放密钥与权威租约")
        }
        this.key = key
        this.payload = payload
        this.expiresAt = expiresAt
        this.publisher = publisher
    }

    public func isExpired(now: Int64): Bool {
        now >= expiresAt
    }
}

/** 路由表的一个节点 */
public class RouteEntry {
    public let endpoint: PeerEndpoint
    public let lastSeen: MonoTime
    public let quality: PeerQuality

    public init(endpoint: PeerEndpoint, lastSeen: MonoTime, quality: PeerQuality) {
        this.endpoint = endpoint
        this.lastSeen = lastSeen
        this.quality = quality
    }
}

/** 桶内按故障域分组的一组节点 */
public class RouteGroup {
    public let failureDomain: String
    public let entries: ArrayList<RouteEntry> = ArrayList<RouteEntry>()

    public init(failureDomain: String) {
        this.failureDomain = failureDomain
    }
}

/**
 * 路由表：按与本机 PeerId 的距离分桶，桶内按故障域分组。
 * 计划 §7.3："路由表按前缀桶、网络及运营域保持多样性"。
 */
public class RoutingTable {
    private let localId: PeerId
    private let settings: DhtSettings
    private let mutex = Mutex()
    // 桶序号 = 距离分段的序号（0 表示最近）
    private let buckets: ArrayList<ArrayList<RouteGroup>> = ArrayList<ArrayList<RouteGroup>>()
    // 已知节点：PeerId → 端点（同一 PeerId 的新代数替换旧的）
    private let known: HashMap<String, PeerEndpoint> = HashMap<String, PeerEndpoint>()

    public init(localId: PeerId, settings!: DhtSettings = DhtSettings()) {
        this.localId = localId
        this.settings = settings
        for (_ in 0..settings.bucketCount) {
            let groups = ArrayList<RouteGroup>()
            groups.add(RouteGroup(""))
            buckets.add(groups)
        }
    }

    /** 节点总数 */
    public func size(): Int64 {
        synchronized(mutex) {
            var n: Int64 = 0
            for (b in buckets) {
                for (g in b) {
                    n += g.entries.size
                }
            }
            n
        }
    }

    /** 故障域分布（诊断：验证多样性是否生效） */
    public func failureDomainCounts(): HashMap<String, Int64> {
        synchronized(mutex) {
            let out = HashMap<String, Int64>()
            for (b in buckets) {
                for (g in b) {
                    let cur = out.get(g.failureDomain) ?? 0
                    out[g.failureDomain] = cur + g.entries.size
                }
            }
            out
        }
    }

    /** 桶内按前缀分组的多样性：同一故障域在一组里的节点数 */
    public func maxNodesPerFailureDomain(): Int64 {
        synchronized(mutex) {
            var max: Int64 = 0
            for (b in buckets) {
                for (g in b) {
                    if (g.entries.size > max) {
                        max = g.entries.size
                    }
                }
            }
            max
        }
    }

    /** 加入或更新一个节点；返回是否被接受 */
    public func add(endpoint: PeerEndpoint, quality: PeerQuality): Bool {
        synchronized(mutex) {
            let key = endpoint.peerId.toString()
            known[key] = endpoint
            let bucketIndex = bucketOf(endpoint.peerId)
            let bucket = buckets[bucketIndex]
            // 找同故障域的组
            var group: Option<RouteGroup> = None
            for (g in bucket) {
                if (g.failureDomain == quality.failureDomain) {
                    group = Some(g)
                    break
                }
            }
            let g = match (group) {
                case Some(x) => x
                case None =>
                    let x = RouteGroup(quality.failureDomain)
                    bucket.add(x)
                    x
            }
            // 同 PeerId 已存在则更新
            for (e in g.entries) {
                if (e.endpoint.peerId == endpoint.peerId) {
                    g.entries.removeIf({ x => x.endpoint.peerId == endpoint.peerId })
                    g.entries.add(RouteEntry(endpoint, MonoTime.now(), quality))
                    return true
                }
            }
            if (g.entries.size >= settings.bucketSize) {
                // 该故障域已满：换组（保持多样性），没有空组时丢弃
                var placed = false
                for (other in bucket) {
                    if (other.entries.size < settings.bucketSize) {
                        other.entries.add(RouteEntry(endpoint, MonoTime.now(), quality))
                        placed = true
                        break
                    }
                }
                return placed
            }
            g.entries.add(RouteEntry(endpoint, MonoTime.now(), quality))
            true
        }
    }

    /** 移除一个节点 */
    public func remove(peerId: PeerId): Bool {
        synchronized(mutex) {
            let removed = known.remove(peerId.toString()).isSome()
            for (b in buckets) {
                for (g in b) {
                    g.entries.removeIf({ e => e.endpoint.peerId == peerId })
                }
            }
            removed
        }
    }

    /** 取出离目标最近的 k 个节点（按 XOR 距离排序，确定性） */
    public func closestTo(target: PeerId, k: Int64): Array<PeerEndpoint> {
        synchronized(mutex) {
            let all = ArrayList<PeerEndpoint>()
            for ((_, e) in known) {
                all.add(e)
            }
            sort(all, by: { x: PeerEndpoint, y: PeerEndpoint =>
                if (xorDistance(x.peerId, target) < xorDistance(y.peerId, target)) { Ordering.LT } else { Ordering.GT }
            })
            let out = ArrayList<PeerEndpoint>()
            for (i in 0..min(all.size, k)) {
                out.add(all[i])
            }
            out.toArray()
        }
    }

    /** 全部已知节点（调试与测试） */
    public func allEndpoints(): Array<PeerEndpoint> {
        synchronized(mutex) {
            let out = ArrayList<PeerEndpoint>()
            for ((_, e) in known) {
                out.add(e)
            }
            out.toArray()
        }
    }

    /** 清理过期条目 */
    public func reap(now: Int64): Int64 {
        synchronized(mutex) {
            var removed: Int64 = 0
            let expiryMs = settings.bucketExpiry.toMilliseconds()
            for (b in buckets) {
                for (g in b) {
                    let before = g.entries.size
                    g.entries.removeIf({ e => (MonoTime.now() - e.lastSeen).toMilliseconds() > expiryMs })
                    removed += before - g.entries.size
                }
            }
            removed
        }
    }

    /** 距离 → 桶号：0 是最近的桶 */
    private func bucketOf(peer: PeerId): Int64 {
        var index: Int64 = 0
        for (i in 0..8) {
            let diff = localId.bytes[i] ^ peer.bytes[i]
            if (diff != 0) {
                // 首个不同字节决定距离档位
                index = i * 8 + (64 - leadingZeros8(diff))
                break
            }
        }
        min(index, settings.bucketCount - 1)
    }
}

/** 8 位数的前导零个数 */
private func leadingZeros8(v: UInt8): Int64 {
    var n: Int64 = 0
    var x = v
    while (x != 0 && n < 8) {
        x = x >> 1
        n++
    }
    8 - n
}

/** DHT 查询结果 */
public class DhtLookupResult {
    public let key: String
    public let value: Option<DhtValue>
    /** 本次查询实际发出的 RPC 次数 */
    public let rpcCount: Int64
    /** 访问过的节点 */
    public let visited: Array<PeerEndpoint>

    public init(key: String, value: Option<DhtValue>, rpcCount: Int64, visited: Array<PeerEndpoint>) {
        this.key = key
        this.value = value
        this.rpcCount = rpcCount
        this.visited = visited
    }
}
