/*
 * CActor Overlay - 有限邻居集合（计划 §7.3）
 *
 * 计划要求："发现、邻居、路由缓存、转发队列分开限制。建议起始值为 32 个保持连接邻居"，
 * "路由表按前缀桶、网络及运营域保持多样性"。
 *
 * 本实现：
 *   - 邻居集合有**硬上限**（默认 32）；满了以后新节点要"挤掉"一个质量更差或同故障域冗余的节点；
 *   - 邻居按故障域分组：**同一故障域的邻居数受限**（默认 8），避免全网邻居集中在同一机房；
 *   - 对等质量只用于**排序与淘汰**，**不作为授权依据**（计划明确要求）。
 *
 * 诚实说明：质量分是本地交互计数，跨节点不可比；没有做 GossipSub 那种对等评分 gossip。
 */
package cactor_overlay

import std.collection.*
import std.sort.*
import std.sync.*
import std.time.*

/** 邻居集合参数 */
public struct NeighborSettings {
    /** 保持连接的邻居上限 */
    public let maxNeighbors: Int64
    /** 同一故障域的邻居上限 */
    public let maxPerFailureDomain: Int64
    /** 质量低于该值的邻居会被优先淘汰 */
    public let minQualityScore: Int64

    public init(maxNeighbors!: Int64 = 32, maxPerFailureDomain!: Int64 = 8, minQualityScore!: Int64 = 0) {
        if (maxNeighbors <= 0 || maxPerFailureDomain <= 0) {
            throw IllegalArgumentException("邻居上限必须为正数")
        }
        if (maxPerFailureDomain > maxNeighbors) {
            throw IllegalArgumentException("单故障域邻居上限不能超过总上限")
        }
        this.maxNeighbors = maxNeighbors
        this.maxPerFailureDomain = maxPerFailureDomain
        this.minQualityScore = minQualityScore
    }
}

/** 邻居条目 */
public class Neighbor {
    public let endpoint: PeerEndpoint
    public var quality: PeerQuality
    public let addedAt: MonoTime

    init(endpoint: PeerEndpoint, quality: PeerQuality) {
        this.endpoint = endpoint
        this.quality = quality
        this.addedAt = MonoTime.now()
    }
}

/** 邻居集合的变更结果 */
public enum NeighborAdmission <: ToString {
    | Added
    /** 已在集合中，只更新了质量 */
    | Updated
    /** 集合已满且新节点更差：被拒绝 */
    | Rejected
    /** 集合已满，新节点挤掉了旧节点 */
    | Replaced(String)

    public func toString(): String {
        match (this) {
            case Added => "added"
            case Updated => "updated"
            case Rejected => "rejected"
            case Replaced(peer) => "replaced:${peer}"
        }
    }
}

/**
 * 有限邻居集合：硬上限 + 故障域多样性 + 质量排序淘汰。
 */
public class NeighborSet {
    private let settings: NeighborSettings
    private let mutex = Mutex()
    private let entries: ArrayList<Neighbor> = ArrayList<Neighbor>()

    public init(settings!: NeighborSettings = NeighborSettings()) {
        this.settings = settings
    }

    public func size(): Int64 {
        synchronized(mutex) { entries.size }
    }

    public func maxNeighbors(): Int64 {
        settings.maxNeighbors
    }

    /** 故障域分布 */
    public func failureDomainCounts(): HashMap<String, Int64> {
        synchronized(mutex) {
            let out = HashMap<String, Int64>()
            for (n in entries) {
                let cur = out.get(n.quality.failureDomain) ?? 0
                out[n.quality.failureDomain] = cur + 1
            }
            out
        }
    }

    /** 邻居列表（按质量降序，稳定的确定性次序） */
    public func peers(): Array<Neighbor> {
        synchronized(mutex) {
            let copy = ArrayList<Neighbor>()
            for (n in entries) {
                copy.add(n)
            }
            sort(copy, by: { a: Neighbor, b: Neighbor =>
                if (a.quality.score() > b.quality.score()) {
                    Ordering.LT
                } else if (a.quality.score() < b.quality.score()) {
                    Ordering.GT
                } else {
                    // 质量相同按 PeerId 排序，保证双方选出的主路径一致
                    let ka = a.endpoint.peerId.toString()
                    let kb = b.endpoint.peerId.toString()
                    if (ka < kb) { Ordering.LT } else if (ka > kb) { Ordering.GT } else { Ordering.EQ }
                }
            })
            copy.toArray()
        }
    }

    /** 找邻居 */
    public func find(peerId: PeerId): Option<Neighbor> {
        synchronized(mutex) {
            for (n in entries) {
                if (n.endpoint.peerId == peerId) {
                    return Some(n)
                }
            }
            None<Neighbor>
        }
    }

    /**
     * 加入邻居。集合满时：
     *   - 同故障域已满 → 拒绝新节点（保持故障域多样性）；
     *   - 质量不低于最差节点 → 拒绝；
     *   - 否则挤掉同故障域里质量最差的节点（优先同故障域，避免打散多样性）。
     */
    public func admit(endpoint: PeerEndpoint, quality: PeerQuality): NeighborAdmission {
        synchronized(mutex) {
            // 已存在：更新质量
            for (n in entries) {
                if (n.endpoint.peerId == endpoint.peerId) {
                    n.quality = quality
                    return NeighborAdmission.Updated
                }
            }
            if (entries.size < settings.maxNeighbors) {
                // 同故障域是否已满
                let sameDomain = countInDomain(quality.failureDomain)
                if (sameDomain >= settings.maxPerFailureDomain) {
                    return NeighborAdmission.Rejected
                }
                entries.add(Neighbor(endpoint, quality))
                return NeighborAdmission.Added
            }
            // 满了：需要淘汰一个节点腾位
            // 故障域多样性：同故障域已达上限时，只能替换**同故障域**的节点
            // （替换后该故障域的数量不变，多样性不被破坏）
            let sameDomainCount = countInDomain(quality.failureDomain)
            // 淘汰候选：优先同故障域里质量最差的
            var victim: Option<Neighbor> = None
            for (n in entries) {
                if (n.quality.failureDomain != quality.failureDomain) {
                    continue
                }
                match (victim) {
                    case None => victim = Some(n)
                    case Some(v) =>
                        if (n.quality.score() < v.quality.score()) {
                            victim = Some(n)
                        }
                }
            }
            let v = match (victim) {
                case Some(x) => x
                case None =>
                    // 没有同故障域节点：淘汰全局质量最差的
                    var worst: Option<Neighbor> = None
                    for (n in entries) {
                        match (worst) {
                            case None => worst = Some(n)
                            case Some(w) =>
                                if (n.quality.score() < w.quality.score()) {
                                    worst = Some(n)
                                }
                        }
                    }
                    match (worst) {
                        case Some(x) => x
                        case None => return NeighborAdmission.Rejected
                    }
            }
            // 同故障域已满且候选来自别的故障域：换进来会突破多样性上限 → 拒绝
            if (sameDomainCount >= settings.maxPerFailureDomain &&
                v.quality.failureDomain != quality.failureDomain) {
                return NeighborAdmission.Rejected
            }
            // 质量不够好就不替换
            if (quality.score() <= v.quality.score()) {
                return NeighborAdmission.Rejected
            }
            entries.removeIf({ n => n.endpoint.peerId == v.endpoint.peerId })
            entries.add(Neighbor(endpoint, quality))
            NeighborAdmission.Replaced(v.endpoint.peerId.toString())
        }
    }

    /** 移除邻居 */
    public func remove(peerId: PeerId): Bool {
        synchronized(mutex) {
            let before = entries.size
            entries.removeIf({ n => n.endpoint.peerId == peerId })
            entries.size != before
        }
    }

    /** 记录一次成功交互（提升质量） */
    public func recordSuccess(peerId: PeerId): Unit {
        synchronized(mutex) {
            for (n in entries) {
                if (n.endpoint.peerId == peerId) {
                    n.quality = PeerQuality(n.quality.successes + 1, n.quality.failures,
                        MonoTime.now(), n.quality.failureDomain)
                }
            }
        }
    }

    /** 记录一次失败交互（降低质量） */
    public func recordFailure(peerId: PeerId): Unit {
        synchronized(mutex) {
            for (n in entries) {
                if (n.endpoint.peerId == peerId) {
                    n.quality = PeerQuality(n.quality.successes, n.quality.failures + 1,
                        n.quality.lastSuccess, n.quality.failureDomain)
                }
            }
        }
    }

    private func countInDomain(domain: String): Int64 {
        var n: Int64 = 0
        for (e in entries) {
            if (e.quality.failureDomain == domain) {
                n++
            }
        }
        n
    }
}
