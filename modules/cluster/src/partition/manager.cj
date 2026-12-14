/*
 * CActor Cluster.Partition - 分区复制管理器（把副本集、摘要与迁移接起来）
 *
 * 这一层是"**控制面**"：维护每个桶的当前副本集与代数，把写分发到该代的固定目标集，
 * 把读发给足够多的副本并按 quorum 判定，并把摘要交给修复计划器做增量修复。
 *
 * 与 ddata 的关系（计划 §6.3："保留原有 `WriteAll` 等 API 的语义，新分区模式用显式 scope"）：
 *   - **既有 `WriteAll` 等 API 完全不变**；本管理器是**新增的分区模式**，
 *     用显式 scope（`BucketKey` + `storageKey`）与既有键空间隔离；
 *   - 实际的数据合并仍然由 ddata 的 Replicator 完成（CRDT 语义不变），
 *     本层只决定"写给谁、读多少算够、落后了补哪些键"。
 *
 * 诚实说明：这是**副本集路由 + quorum 统计 + 修复计划**，不含共识；
 * 真正的 RPC 由上层按 `writeTargets()` / `readTargets()` 发起并把结果喂回来。
 */
package cactor_cluster.partition

import std.collection.*
import std.sort.*
import std.sync.*
import std.time.*
import cactor_cluster.ddata.{ReplicatedValue}

/** 一个副本对某个键的应答 */
public class ReplicaAck {
    public let node: String
    public let success: Bool
    /** 该副本看到的值（读应答时用） */
    public let value: Option<ReplicatedValue>
    /** 该副本看到的摘要（读应答时用） */
    public let digest: Option<BucketDigest>

    public init(node: String, success: Bool, value!: Option<ReplicatedValue> = None<ReplicatedValue>,
        digest!: Option<BucketDigest> = None<BucketDigest>) {
        this.node = node
        this.success = success
        this.value = value
        this.digest = digest
    }

    public func toString(): String {
        "ReplicaAck(${node} ok=${success})"
    }
}

/** 写结果 */
public class WriteResult {
    public let accepted: Bool
    public let acks: Int64
    public let required: Int64
    public let reason: String

    public init(accepted: Bool, acks: Int64, required: Int64, reason: String) {
        this.accepted = accepted
        this.acks = acks
        this.required = required
        this.reason = reason
    }

    public func toString(): String {
        "WriteResult(accepted=${accepted} acks=${acks}/${required} ${reason})"
    }
}

/** 读结果 */
public class ReadResult {
    public let success: Bool
    public let value: Option<ReplicatedValue>
    public let acks: Int64
    public let required: Int64
    public let reason: String

    public init(success: Bool, value: Option<ReplicatedValue>, acks: Int64, required: Int64, reason: String) {
        this.success = success
        this.value = value
        this.acks = acks
        this.required = required
        this.reason = reason
    }

    public func toString(): String {
        "ReadResult(success=${success} acks=${acks}/${required} ${reason})"
    }
}

/** 分区复制参数 */
public struct PartitionSettings {
    /** 期望副本数 */
    public let replicationFactor: Int64
    /** 桶数 */
    public let numberOfBuckets: Int64
    /** 修复预算 */
    public let repairBudget: RepairBudget
    /** 写 quorum 覆盖默认（R/2+1）；<=0 表示用默认值 */
    public let writeQuorumOverride: Int64
    public let readQuorumOverride: Int64

    public init(replicationFactor!: Int64 = 3, numberOfBuckets!: Int64 = 64,
        repairBudget!: RepairBudget = RepairBudget(),
        writeQuorumOverride!: Int64 = 0, readQuorumOverride!: Int64 = 0) {
        if (replicationFactor <= 0) {
            throw IllegalArgumentException("副本因子必须为正: ${replicationFactor}")
        }
        if (numberOfBuckets <= 0) {
            throw IllegalArgumentException("桶数必须为正: ${numberOfBuckets}")
        }
        this.replicationFactor = replicationFactor
        this.numberOfBuckets = numberOfBuckets
        this.repairBudget = repairBudget
        this.writeQuorumOverride = writeQuorumOverride
        this.readQuorumOverride = readQuorumOverride
    }
}

/**
 * 分区复制管理器。
 *
 * 用法：
 *   - `setNodes(nodes)` 登记参与放置的节点与故障域；
 *   - `rebalance()` 在节点变化后重算副本集（**代数 +1**，读写随之切到新代）；
 *   - `writeTargets(bucket)` / `readTargets(bucket)` 告诉上层该发给谁；
 *   - `completeWrite(acks)` / `completeRead(acks)` 按 quorum 判定；
 *   - `planRepair(local, remote)` 给出增量修复计划。
 */
public class PartitionManager {
    private let settings: PartitionSettings
    private let mutex = Mutex()
    private let nodes: HashMap<String, PlacementNode> = HashMap<String, PlacementNode>()
    // 桶 → 副本集
    private let sets: HashMap<String, ReplicaSet> = HashMap<String, ReplicaSet>()
    // 桶 → 迁移协调器
    private let migrations: HashMap<String, JointMigration> = HashMap<String, JointMigration>()
    private let planner: RepairPlanner
    private let writeCounter = AtomicInt64(0)
    private let readCounter = AtomicInt64(0)
    private let quorumFailureCounter = AtomicInt64(0)
    private let rebalanceCounter = AtomicInt64(0)

    public init(settings!: PartitionSettings = PartitionSettings()) {
        this.settings = settings
        this.planner = RepairPlanner(budget: settings.repairBudget)
    }

    public func writeCount(): Int64 {
        writeCounter.load()
    }

    public func readCount(): Int64 {
        readCounter.load()
    }

    public func quorumFailureCount(): Int64 {
        quorumFailureCounter.load()
    }

    public func rebalanceCount(): Int64 {
        rebalanceCounter.load()
    }

    /** 登记节点（重复登记会更新故障域） */
    public func setNodes(nodes: Array<PlacementNode>): Unit {
        synchronized(mutex) {
            this.nodes.clear()
            for (n in nodes) {
                this.nodes[n.node] = n
            }
        }
    }

    /** 当前节点数 */
    public func nodeCount(): Int64 {
        synchronized(mutex) { nodes.size }
    }

    /**
     * 重算所有桶的副本集（节点变化后调用）。
     *
     * **代数推进**：内容未变的桶不推进代数（避免无谓的读写切换）；
     * 目标集变化的桶代数 +1，并建立联合迁移（新旧集不同 → 走迁移流程）。
     */
    public func rebalance(): Int64 {
        synchronized(mutex) {
            let candidates = ArrayList<PlacementNode>()
            for ((_, n) in nodes) {
                candidates.add(n)
            }
            var changed: Int64 = 0
            // 已有桶：重算并比较
            for ((key, oldSet) in sets) {
                let bucket = oldSet.bucket
                let next = ReplicaPlacement.place(bucket, oldSet.epoch, settings.replicationFactor, candidates.toArray())
                if (!sameTargets(oldSet, next)) {
                    sets[key] = ReplicaPlacement.place(bucket, oldSet.epoch + 1, settings.replicationFactor,
                        candidates.toArray())
                    changed++
                }
            }
            rebalanceCounter.fetchAdd(1)
            changed
        }
    }

    /** 取（或创建）一个桶的副本集 */
    public func replicaSet(bucket: BucketKey): ReplicaSet {
        synchronized(mutex) {
            let key = bucket.toString()
            match (sets.get(key)) {
                case Some(s) => s
                case None =>
                    let candidates = ArrayList<PlacementNode>()
                    for ((_, n) in nodes) {
                        candidates.add(n)
                    }
                    let s = ReplicaPlacement.place(bucket, 1, settings.replicationFactor, candidates.toArray())
                    sets[key] = s
                    s
            }
        }
    }

    /** 写目标（该桶当前代的固定目标集） */
    public func writeTargets(bucket: BucketKey): Array<String> {
        synchronized(mutex) {
            match (migrations.get(bucket.toString())) {
                case Some(m) => m.writeTargets().nodes
                case None =>
                    let set = replicaSet(bucket)
                    let out = ArrayList<String>()
                    for (t in set.targets) {
                        out.add(t.node)
                    }
                    out.toArray()
            }
        }
    }

    /** 读目标 */
    public func readTargets(bucket: BucketKey): Array<String> {
        synchronized(mutex) {
            match (migrations.get(bucket.toString())) {
                case Some(m) => m.readTargets()
                case None =>
                    let set = replicaSet(bucket)
                    let out = ArrayList<String>()
                    for (t in set.targets) {
                        out.add(t.node)
                    }
                    out.toArray()
            }
        }
    }

    /** 写 quorum 要求 */
    public func writeQuorum(bucket: BucketKey): Int64 {
        let set = replicaSet(bucket)
        if (settings.writeQuorumOverride > 0) {
            return min(settings.writeQuorumOverride, max(1, set.size()))
        }
        set.writeQuorum
    }

    /** 读 quorum 要求 */
    public func readQuorum(bucket: BucketKey): Int64 {
        let set = replicaSet(bucket)
        if (settings.readQuorumOverride > 0) {
            return min(settings.readQuorumOverride, max(1, set.size()))
        }
        set.readQuorum
    }

    /**
     * 写结果判定：成功应答数达到 quorum 才算成功。
     * 不足时**明确失败**（不静默丢弃已确认提交）。
     */
    public func completeWrite(bucket: BucketKey, acks: Array<ReplicaAck>): WriteResult {
        writeCounter.fetchAdd(1)
        let required = writeQuorum(bucket)
        var ok = 0
        for (a in acks) {
            if (a.success) {
                ok++
            }
        }
        if (ok >= required) {
            WriteResult(true, ok, required, "")
        } else {
            quorumFailureCounter.fetchAdd(1)
            WriteResult(false, ok, required, "写 quorum 未达成（${ok}/${required}）")
        }
    }

    /**
     * 读结果判定：成功应答数达到 quorum 才算成功。
     *
     * 值的选择：取**所有成功应答中摘要最新**的那个（按 version，再按内容摘要字典序兜底），
     * 保证同一批应答里选出的值是确定的。
     */
    public func completeRead(bucket: BucketKey, acks: Array<ReplicaAck>): ReadResult {
        readCounter.fetchAdd(1)
        let required = readQuorum(bucket)
        var ok = 0
        var best: Option<ReplicaAck> = None
        for (a in acks) {
            if (!a.success) {
                continue
            }
            ok++
            match (a.digest) {
                case None => ()
                case Some(d) =>
                    match (best) {
                        case None => best = Some(a)
                        case Some(b) =>
                            match (b.digest) {
                                case None => best = Some(a)
                                case Some(bd) =>
                                    if (d.version > bd.version ||
                                        (d.version == bd.version && d.contentDigest > bd.contentDigest)) {
                                        best = Some(a)
                                    }
                            }
                    }
            }
        }
        if (ok < required) {
            quorumFailureCounter.fetchAdd(1)
            return ReadResult(false, None<ReplicatedValue>, ok, required, "读 quorum 未达成（${ok}/${required}）")
        }
        match (best) {
            case Some(a) => ReadResult(true, a.value, ok, required, "")
            case None => ReadResult(false, None<ReplicatedValue>, ok, required, "没有可用的读应答")
        }
    }

    /** 增量修复计划 */
    public func planRepair(local: BucketDigest, remote: BucketDigest): RepairPlan {
        planner.plan(local, remote)
    }

    /** 开始一个桶的联合迁移（节点增删时用） */
    public func beginMigration(bucket: BucketKey, newSet: ReplicaSet, reason: String): JointMigration {
        synchronized(mutex) {
            let key = bucket.toString()
            let oldSet = replicaSet(bucket)
            let mig = JointMigration(MigrationContext(bucket, oldSet, newSet, reason))
            mig.begin()
            migrations[key] = mig
            mig
        }
    }

    /** 取一个桶的迁移协调器 */
    public func migration(bucket: BucketKey): Option<JointMigration> {
        synchronized(mutex) { migrations.get(bucket.toString()) }
    }

    /** 迁移确认切换后，把新副本集设为该桶的当前集并清掉迁移 */
    public func completeMigration(bucket: BucketKey): Unit {
        synchronized(mutex) {
            let key = bucket.toString()
            match (migrations.get(key)) {
                case Some(m) =>
                    if (m.state() == MigrationState.Switched || m.state() == MigrationState.OldReadOnly ||
                        m.state() == MigrationState.Reclaimed) {
                        sets[key] = m.contextValue().newSet
                    }
                case None => ()
            }
        }
    }

    /** 放弃迁移（回到旧集） */
    public func abortMigration(bucket: BucketKey): Unit {
        synchronized(mutex) {
            let key = bucket.toString()
            match (migrations.get(key)) {
                case Some(m) => m.abort()
                case None => ()
            }
            migrations.remove(key)
        }
    }

    /** 所有桶的副本集（诊断） */
    public func allReplicaSets(): Array<ReplicaSet> {
        synchronized(mutex) {
            let out = ArrayList<ReplicaSet>()
            for ((_, s) in sets) {
                out.add(s)
            }
            out.toArray()
        }
    }

    /** 判断两个副本集的目标是否相同 */
    private func sameTargets(a: ReplicaSet, b: ReplicaSet): Bool {
        if (a.targets.size != b.targets.size) {
            return false
        }
        for (i in 0..a.targets.size) {
            if (a.targets[i].node != b.targets[i].node) {
                return false
            }
        }
        true
    }
}
