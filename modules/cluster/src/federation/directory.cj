/*
 * CActor Cluster.Federation - 多域目录与路由解析（W12，计划 §4.2 / §5 / §6.1）
 *
 * 计划原文：
 *   - "快照含 `domainId, epoch, revision, validUntil`，增量必须连续，丢版本重新分页拉取。
 *      路由 TTL 仅决定缓存有效期；写安全由持久端校验。"
 *   - "区域目录维护本区分片范围到域的映射；域内维护宿主和激活索引。
 *      禁止全局复制每个 Peer、Actor、路由或指标。"
 *   - 三种拓扑：`managed`（权威目录分区部署）/ `mesh`（无权威服务，最终一致）/
 *     `federated`（区域目录管信任和域归属，域内自治，区域之间多网关）。
 *
 * 本实现：
 *   - `DomainSummary` = 域摘要（域 id、区域、**epoch**、**revision**、**validUntil**、分区范围、网关地址）。
 *     目录**只存摘要**，不存每个 Peer / Actor / 路由；
 *   - `FederationDirectory` 维护 realm → region → domain 的摘要表，并支持
 *     **连续增量**（revision 必须连续，丢版本时要求重新分页拉取快照）；
 *   - `resolve(entity, minEpoch, deadline)` 返回 `Route` / `Moved` / `Unavailable`：
 *     **Moved 只接受授权的新代数**（epoch 必须 ≥ minEpoch），`Moved` 最多刷新 2 次后放弃；
 *   - 三种拓扑的差异体现在**目录权威性**上：`managed` 目录必须达成多数派才发新授权，
 *     `mesh` 没有权威目录（只能给出最终一致的已知路由），`federated` 区域目录之间用网关互信。
 *
 * 诚实说明：这是**目录与路由解析层**，不含共识算法；
 * "多数派"由上层提供（本实现只接受一个多数派判定结果）。
 */
package cactor_cluster.federation

import std.collection.*
import std.sort.*
import std.sync.*
import std.time.*
import cactor_foundation.network.{NetworkAddress}

/** 联邦拓扑模式（与 bootstrap 的 TopologyMode 对应，但属于 cluster 自己的语义） */
public enum FederationMode <: ToString & Equatable<FederationMode> {
    /** 中心化：权威目录分区部署，多副本共识 */
    | Managed
    /** 去中心化：多种子，无权威服务，只提供最终一致 */
    | Mesh
    /** 混合：区域目录管信任和域归属，域内自治，区域之间多网关 */
    | Federated

    public func toString(): String {
        match (this) {
            case Managed => "managed"
            case Mesh => "mesh"
            case Federated => "federated"
        }
    }

    public operator func ==(other: FederationMode): Bool {
        toString() == other.toString()
    }

    public operator func !=(other: FederationMode): Bool {
        !(this == other)
    }
}

/**
 * 域摘要：目录里对某个域的全部信息。
 *
 * 只包含**路由所需**的元数据——目录不复制域内的 Peer / Actor / 指标。
 */
public class DomainSummary {
    public let domainId: DomainId
    public let regionId: RegionId
    /** 路由代数：迁移换宿主时 +1（`Moved` 只接受更高的新代数） */
    public let epoch: Int64
    /** 摘要修订号：每次变更 +1（增量必须连续） */
    public let revision: Int64
    /** 有效期（墙钟毫秒）：过期后摘要不可信 */
    public let validUntil: Int64
    /** 本域持有的分区范围 */
    public let range: PartitionRange
    /** 边界网关地址（跨域消息经它转发） */
    public let gateway: NetworkAddress

    public init(domainId: DomainId, regionId: RegionId, epoch: Int64, revision: Int64, validUntil: Int64,
        range: PartitionRange, gateway: NetworkAddress) {
        if (epoch < 0) {
            throw IllegalArgumentException("epoch 不能为负: ${epoch}")
        }
        if (revision < 0) {
            throw IllegalArgumentException("revision 不能为负: ${revision}")
        }
        this.domainId = domainId
        this.regionId = regionId
        this.epoch = epoch
        this.revision = revision
        this.validUntil = validUntil
        this.range = range
        this.gateway = gateway
    }

    public func toString(): String {
        "DomainSummary(${domainId.value}@${regionId.value} e=${epoch} r=${revision} ${range})"
    }
}

/** 解析结果：一条可用路由 */
public class Route {
    public let domainId: DomainId
    public let regionId: RegionId
    public let epoch: Int64
    public let gateway: NetworkAddress
    public let range: PartitionRange

    public init(domainId: DomainId, regionId: RegionId, epoch: Int64, gateway: NetworkAddress,
        range: PartitionRange) {
        this.domainId = domainId
        this.regionId = regionId
        this.epoch = epoch
        this.gateway = gateway
        this.range = range
    }

    public func toString(): String {
        "Route(${domainId.value}@${regionId.value} e=${epoch} ${gateway.toString()})"
    }
}

/** 解析结论 */
public enum ResolveResult <: ToString {
    /** 找到了路由 */
    | Routed(Route)
    /** 实体已迁到别处：带上新代数，调用方最多刷新 2 次 */
    | Moved(DomainId, Int64)
    /** 不可用：给出原因 */
    | Unavailable(String)

    public func toString(): String {
        match (this) {
            case Routed(r) => "routed:${r.toString()}"
            case Moved(d, e) => "moved:${d.value}@${e}"
            case Unavailable(reason) => "unavailable:${reason}"
        }
    }
}

/** 增量结果：连续的一段摘要变更 */
public class DirectoryDelta {
    /** 本次增量覆盖的域 */
    public let changed: Array<DomainSummary>
    /** 增量起始修订号（含） */
    public let fromRevision: Int64
    /** 增量结束修订号（含） */
    public let toRevision: Int64

    public init(changed: Array<DomainSummary>, fromRevision: Int64, toRevision: Int64) {
        this.changed = changed
        this.fromRevision = fromRevision
        this.toRevision = toRevision
    }

    public func toString(): String {
        "DirectoryDelta(r${fromRevision}..r${toRevision} ${changed.size} 项)"
    }
}

/** 增量请求的结果 */
public enum DeltaResult <: ToString {
    /** 拿到连续增量 */
    | Delta(DirectoryDelta)
    /** 版本落后（丢版本）：必须重新分页拉取快照 */
    | SnapshotRequired(Int64)
    /** 没有更新 */
    | UpToDate

    public func toString(): String {
        match (this) {
            case Delta(d) => "delta:${d.toString()}"
            case SnapshotRequired(r) => "snapshot-required:${r}"
            case UpToDate => "up-to-date"
        }
    }
}

/** 目录参数 */
public struct DirectorySettings {
    /** 路由 TTL：摘要缓存的有效期（只影响缓存，不影响写安全） */
    public let routeTtl: Duration
    /** 实体所在分区总数（固定：改变它等价于换一套分区） */
    public let numberOfPartitions: Int64
    /** `Moved` 最多刷新几次（计划要求 2 次，耗尽返回明确错误） */
    public let maxMovedRefreshes: Int64

    public init(routeTtl!: Duration = Duration.minute * 5, numberOfPartitions!: Int64 = 64,
        maxMovedRefreshes!: Int64 = 2) {
        if (numberOfPartitions <= 0 || maxMovedRefreshes < 0) {
            throw IllegalArgumentException("非法目录参数")
        }
        this.routeTtl = routeTtl
        this.numberOfPartitions = numberOfPartitions
        this.maxMovedRefreshes = maxMovedRefreshes
    }
}

/**
 * 多域目录。
 *
 * - `managed`：目录是权威的，**失去多数派时禁止发新授权**（`quorumAvailable` 由上层注入判定）；
 * - `mesh`：没有权威目录，解析只能给出**已知**路由（最终一致），不保证最新；
 * - `federated`：区域目录之间用网关互信，域归属由区域目录裁定。
 */
/**
 * 迁出标记：某个域把一段分区交给了新域。
 *
 * 关键是**带上分区范围**：只有落在这段范围里的请求才返回 `Moved`，
 * 旧域的其它分区不受影响（计划 §6.3 "只迁移选中的分区"）。
 */
private class MovedEntry {
    public let fromDomain: String
    public let to: DomainId
    public let epoch: Int64
    public let range: PartitionRange

    public init(fromDomain: String, to: DomainId, epoch: Int64, range: PartitionRange) {
        this.fromDomain = fromDomain
        this.to = to
        this.epoch = epoch
        this.range = range
    }
}

public class FederationDirectory {
    private let mode: FederationMode
    private let settings: DirectorySettings
    private let mutex = Mutex()
    // 域 id → 摘要
    private let domains: HashMap<String, DomainSummary> = HashMap<String, DomainSummary>()
    // 分区号 → 当前持有该分区的摘要。resolve 走这张表，**不遍历全部域**
    // （计划 §6.1 "远程消息热路径不得遍历成员"）。
    private let byPartition: Array<Option<DomainSummary>>
    // 变更历史（用于取连续增量）
    private let history: ArrayList<DomainSummary> = ArrayList<DomainSummary>()
    private var revisionCounter: Int64 = 0
    // 已被标记为迁走的域 → 迁出范围、新域与新代数（用于 clearMoved 与迁移记录）
    private let movedFrom: HashMap<String, MovedEntry> = HashMap<String, MovedEntry>()
    // 分区号 → 该分区的迁出标记（resolve 直接查表，不遍历迁出域）
    private let movedByPartition: Array<Option<MovedEntry>>
    // 多数派判定（由上层注入；mesh 模式没有权威目录，不需要）
    private var quorumAvailable: () -> Bool = { => true }
    private let resolveCounter = AtomicInt64(0)
    private let movedCounter = AtomicInt64(0)
    private let unavailableCounter = AtomicInt64(0)

    public init(mode: FederationMode, settings!: DirectorySettings = DirectorySettings()) {
        this.mode = mode
        this.settings = settings
        this.byPartition = Array<Option<DomainSummary>>(settings.numberOfPartitions,
            repeat: None<DomainSummary>)
        this.movedByPartition = Array<Option<MovedEntry>>(settings.numberOfPartitions,
            repeat: None<MovedEntry>)
    }

    public func modeValue(): FederationMode {
        mode
    }

    public func resolveCount(): Int64 {
        resolveCounter.load()
    }

    public func movedCount(): Int64 {
        movedCounter.load()
    }

    public func unavailableCount(): Int64 {
        unavailableCounter.load()
    }

    /** 注入多数派判定（managed 模式：目录失去多数派时禁止发新授权） */
    public func setQuorumCheck(check: () -> Bool): Unit {
        synchronized(mutex) { quorumAvailable = check }
    }

    /**
     * 登记或更新一个域摘要。
     *
     * 只有**代数更高**的摘要才能覆盖旧摘要（防止旧代写入把路由回退）；
     * managed 模式下目录失去多数派时**拒绝发新授权**（返回 false），但已发出的授权仍有效。
     */
    public func publish(summary: DomainSummary): Bool {
        synchronized(mutex) {
            publishLocked(summary)
        }
    }

    /** 调用方已持有 mutex 时使用（供 applyMigration 复用同一套代次/多数派规则，避免嵌套加锁） */
    private func publishLocked(summary: DomainSummary): Bool {
        if (mode == FederationMode.Managed && !quorumAvailable()) {
            // 失去多数派：不发新授权（已发出的仍有效）
            return false
        }
        let key = summary.domainId.value
        match (domains.get(key)) {
            case Some(old) =>
                if (summary.epoch < old.epoch) {
                    // 旧代：拒绝（不回退路由）
                    return false
                }
                if (summary.epoch == old.epoch && summary.revision <= old.revision) {
                    // 同代且修订号不前进：无变更
                    return true
                }
                // 同域更新可能缩小范围：先把旧范围里指向本域的索引清掉，避免残留旧摘要
                clearPartitions(key, old.range)
            case None => ()
        }
        revisionCounter++
        let updated = DomainSummary(summary.domainId, summary.regionId, summary.epoch, revisionCounter,
            summary.validUntil, summary.range, summary.gateway)
        domains[key] = updated
        history.add(updated)
        indexPartitions(updated)
        true
    }

    /** 清掉某个域在给定范围内留下的分区索引（只清确实指向该域的项） */
    private func clearPartitions(domain: String, range: PartitionRange): Unit {
        let total = settings.numberOfPartitions
        let low = max(0, range.low)
        let high = min(total - 1, range.high)
        if (low > high) {
            return
        }
        for (p in low..(high + 1)) {
            match (byPartition[p]) {
                case Some(s) =>
                    if (s.domainId.value == domain) {
                        byPartition[p] = None<DomainSummary>
                    }
                case None => ()
            }
        }
    }

    /** 把摘要写进分区表：同一分区取"代数高 → 修订号高 → 域 id 小"的那个 */
    private func indexPartitions(summary: DomainSummary): Unit {
        let total = settings.numberOfPartitions
        let low = max(0, summary.range.low)
        let high = min(total - 1, summary.range.high)
        if (low > high) {
            // 范围完全落在分区空间之外：登记但不参与路由（配置错误由上层校验）
            return
        }
        for (p in low..(high + 1)) {
            match (byPartition[p]) {
                case None => byPartition[p] = Some(summary)
                case Some(current) => byPartition[p] = Some(better(current, summary))
            }
        }
    }

    /** 同一分区的两个候选：代数高的先；相同看修订号；再相同按域 id（确定性） */
    private func better(a: DomainSummary, b: DomainSummary): DomainSummary {
        if (a.domainId.value == b.domainId.value) {
            // 同域更新：用较新的那份
            return if (b.revision >= a.revision) { b } else { a }
        }
        if (b.epoch > a.epoch) {
            return b
        }
        if (b.epoch < a.epoch) {
            return a
        }
        if (b.revision > a.revision) {
            return b
        }
        if (b.revision < a.revision) {
            return a
        }
        // 完全并列：域 id 小的胜出（所有节点独立算出一致结果）
        return if (b.domainId.value < a.domainId.value) { b } else { a }
    }

    /** 标记一个域的分区迁到了别处（旧宿主在切换后对新请求返回 Moved） */
    public func markMoved(from: DomainId, to: DomainId, newEpoch: Int64,
        range!: PartitionRange = PartitionRange(0, Int64.Max)): Unit {
        synchronized(mutex) {
            setMovedLocked(from, MovedEntry(from.value, to, newEpoch, range))
        }
    }

    /** 调用方已持有 mutex：写入迁出标记并更新分区索引 */
    private func setMovedLocked(from: DomainId, entry: MovedEntry): Unit {
        match (movedFrom.get(from.value)) {
            case Some(old) => clearMovedRange(from.value, old.range)
            case None => ()
        }
        movedFrom[from.value] = entry
        let total = settings.numberOfPartitions
        let low = max(0, entry.range.low)
        let high = min(total - 1, entry.range.high)
        if (low <= high) {
            for (p in low..(high + 1)) {
                movedByPartition[p] = Some(entry)
            }
        }
    }

    /** 清掉某域在给定范围内留下的迁出索引（只清确实属于该域的项） */
    private func clearMovedRange(domain: String, range: PartitionRange): Unit {
        let total = settings.numberOfPartitions
        let low = max(0, range.low)
        let high = min(total - 1, range.high)
        if (low > high) {
            return
        }
        for (p in low..(high + 1)) {
            match (movedByPartition[p]) {
                case Some(e) =>
                    if (e.fromDomain == domain) {
                        movedByPartition[p] = None<MovedEntry>
                    }
                case None => ()
            }
        }
    }

    /**
     * 按域迁移落地：新域接管 `range`，旧域对该范围返回 `Moved`。
     *
     * 由迁移协调器在**切换完成**后调用（此时新域已恢复数据）。
     * 代数只增不减：`newEpoch` 必须大于旧摘要的代数，否则拒绝。
     *
     * @param gateway 新域的网关地址；缺省沿用旧域的网关（调用方通常显式给出）
     */
    public func applyMigration(from: DomainId, to: DomainId, range: PartitionRange, newEpoch: Int64,
        validUntil: Int64, gateway!: Option<NetworkAddress> = None<NetworkAddress>): Bool {
        synchronized(mutex) {
            let fromSummary = match (domains.get(from.value)) {
                case Some(s) => s
                case None => return false
            }
            if (newEpoch <= fromSummary.epoch) {
                // 代数没推进：拒绝（不回退路由）
                return false
            }
            let targetGateway = match (gateway) {
                case Some(g) => g
                case None => fromSummary.gateway
            }
            let summary = DomainSummary(to, fromSummary.regionId, newEpoch, 0, validUntil, range, targetGateway)
            if (!publishLocked(summary)) {
                return false
            }
            setMovedLocked(from, MovedEntry(from.value, to, newEpoch, range))
            true
        }
    }

    /** 取消迁出标记（迁回或迁移完成） */
    public func clearMoved(from: DomainId): Unit {
        synchronized(mutex) {
            match (movedFrom.get(from.value)) {
                case Some(entry) => clearMovedRange(from.value, entry.range)
                case None => ()
            }
            movedFrom.remove(from.value)
        }
    }

    /**
     * 解析一个实体的路由。
     *
     * @param key 实体键
     * @param minEpoch 调用方已知的最低代数（低于它的路由视为过期，需要刷新）
     * @param now 当前墙钟毫秒
     */
    public func resolve(key: EntityKey, minEpoch: Int64, now: Int64): ResolveResult {
        resolveCounter.fetchAdd(1)
        if (key.realm.value.isEmpty()) {
            unavailableCounter.fetchAdd(1)
            return ResolveResult.Unavailable("realm 为空")
        }
        let partition = partitionOf(key, settings.numberOfPartitions)
        synchronized(mutex) {
            // 先看这段分区有没有被标记迁走（O(1) 查表；只影响迁出范围，旧域其它分区照常服务）
            match (movedByPartition[partition]) {
                case Some(entry) =>
                    if (entry.epoch >= minEpoch) {
                        movedCounter.fetchAdd(1)
                        return ResolveResult.Moved(entry.to, entry.epoch)
                    }
                // 代数不够新：这是过期信息，不是有效的 Moved，继续看当前持有域
                case None => ()
            }
            // 直接查分区表（O(1)），不遍历全部域
            let summary = match (byPartition[partition]) {
                case Some(s) => s
                case None =>
                    unavailableCounter.fetchAdd(1)
                    return ResolveResult.Unavailable("没有域持有分区 ${partition}")
            }
            if (summary.validUntil > 0 && now >= summary.validUntil) {
                // 摘要过期：路由不可信（TTL 只影响缓存有效性，不影响写安全）
                unavailableCounter.fetchAdd(1)
                return ResolveResult.Unavailable("域 ${summary.domainId.value} 的摘要已过期")
            }
            if (summary.epoch < minEpoch) {
                // 代数落后于调用方已知：需要刷新（返回 Moved 语义，指向当前代）
                movedCounter.fetchAdd(1)
                return ResolveResult.Moved(summary.domainId, summary.epoch)
            }
            return ResolveResult.Routed(Route(summary.domainId, summary.regionId, summary.epoch,
                summary.gateway, summary.range))
        }
    }

    /**
     * 取连续增量。
     *
     * 增量必须连续：调用方给出 `sinceRevision`（它已经应用到的修订号），
     * 若目录的变更历史已经滚过了那个点，就**要求重新分页拉取快照**（不返回有洞的增量）。
     */
    public func delta(sinceRevision: Int64): DeltaResult {
        synchronized(mutex) {
            if (sinceRevision > revisionCounter) {
                // 调用方声称的修订号比目录还新：不可能，当作要快照
                return DeltaResult.SnapshotRequired(revisionCounter)
            }
            if (sinceRevision == revisionCounter) {
                return DeltaResult.UpToDate
            }
            // 找到 sinceRevision 之后的第一条变更
            var start = -1
            for (i in 0..history.size) {
                if (history[i].revision > sinceRevision) {
                    start = i
                    break
                }
            }
            if (start < 0) {
                // 历史已滚过：必须重新分页
                return DeltaResult.SnapshotRequired(revisionCounter)
            }
            let changed = ArrayList<DomainSummary>()
            for (i in start..history.size) {
                changed.add(history[i])
            }
            DeltaResult.Delta(DirectoryDelta(changed.toArray(), sinceRevision + 1, revisionCounter))
        }
    }

    /** 全量快照（分页拉取的来源） */
    public func snapshot(): Array<DomainSummary> {
        synchronized(mutex) {
            let out = ArrayList<DomainSummary>()
            for ((_, s) in domains) {
                out.add(s)
            }
            out.toArray()
        }
    }

    /** 当前修订号 */
    public func currentRevision(): Int64 {
        synchronized(mutex) { revisionCounter }
    }

    /** 域数量 */
    public func domainCount(): Int64 {
        synchronized(mutex) { domains.size }
    }

    /** 域摘要（按域 id 取） */
    public func domain(domainId: DomainId): Option<DomainSummary> {
        synchronized(mutex) { domains.get(domainId.value) }
    }

    /** 分区总数 */
    public func numberOfPartitions(): Int64 {
        settings.numberOfPartitions
    }
}
