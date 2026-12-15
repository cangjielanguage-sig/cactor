/*
 * CActor Cluster.Partition - 分区复制：桶键、故障域放置、有界副本集（W11，计划 §6.3 多写 CRDT）
 *
 * 计划原文："按 `(tenant, namespace, bucket)` 映射到有限副本集，初值 RF=3，跨故障域放置。
 * 每个桶维护 `replicaSetEpoch`，读写 quorum 针对固定的该代目标。"
 *
 * 本实现：
 *   - `BucketKey(tenant, namespace, bucket)` 是**显式 scope**（计划要求："新分区模式用显式 scope"，
 *     不改变既有 `WriteAll` 等 API 的语义）；
 *   - 放置是**确定性的**：所有节点用同一份"节点 → 故障域"视图算出同一个副本集，
 *     不依赖节点加入顺序；
 *   - 副本集**有界**：恰好 RF 个目标（不足 RF 时如实返回不足，绝不悄悄放大），
 *     跨故障域放置（同一故障域尽量不承载两个副本）；
 *   - 每个桶维护 `replicaSetEpoch`：读写 quorum 针对**该代固定的目标集**，
 *     迁移换代会推进 epoch，不会让一半读写打到旧代、一半打到新代。
 *
 * 诚实说明：这是**副本集路由与 quorum 计算**，不实现共识；
 * quorum 统计由上层（真实 RPC）在每个副本上采集后喂进来。
 */
package cactor_cluster.partition

import std.collection.*
import std.sort.*
import std.sync.*
import cactor_cluster.membership.{stableHash, mixHash}

/**
 * 桶键：分区复制的显式 scope。
 * 同一个 (tenant, namespace) 下 bucket 的取值由调用方决定（本层只做映射与放置）。
 */
public struct BucketKey <: ToString & Equatable<BucketKey> {
    public let tenant: String
    public let namespace: String
    public let bucket: Int64

    public init(tenant: String, namespace: String, bucket: Int64) {
        if (tenant.isEmpty()) {
            throw IllegalArgumentException("租户不能为空")
        }
        if (namespace.isEmpty()) {
            throw IllegalArgumentException("命名空间不能为空")
        }
        if (bucket < 0) {
            throw IllegalArgumentException("桶号不能为负: ${bucket}")
        }
        this.tenant = tenant
        this.namespace = namespace
        this.bucket = bucket
    }

    /** 逻辑键在 ddata 里的完整键名（显式 scope，避免与其它键空间冲突） */
    public func storageKey(key: String): String {
        "partition/${tenant}/${namespace}/${bucket}/${key}"
    }

    public func toString(): String {
        "${tenant}/${namespace}/${bucket}"
    }

    public operator func ==(other: BucketKey): Bool {
        tenant == other.tenant && namespace == other.namespace && bucket == other.bucket
    }

    public operator func !=(other: BucketKey): Bool {
        !(this == other)
    }
}

/**
 * 桶的映射：把逻辑键映射到桶号。
 * 使用 cluster 分片的稳定哈希（跨进程、跨版本一致），桶数固定因此映射不随集群大小改变。
 */
public func bucketOf(key: String, tenant: String, namespace: String, numberOfBuckets: Int64): BucketKey {
    if (numberOfBuckets <= 0) {
        throw IllegalArgumentException("桶数必须为正: ${numberOfBuckets}")
    }
    // tenant 与 namespace 参与映射：不同租户的同名键落到不同桶
    let combined = "${tenant}|${namespace}|${key}"
    BucketKey(tenant, namespace, Int64(mixHash(stableHash(combined)) % UInt64(numberOfBuckets)))
}

/** 集群节点：参与放置的候选，带故障域 */
public class PlacementNode {
    public let node: String
    public let failureDomain: String

    public init(node: String, failureDomain: String) {
        this.node = node
        this.failureDomain = failureDomain
    }

    public func toString(): String {
        "${node}@${failureDomain}"
    }
}

/** 副本目标 */
public class ReplicaTarget {
    public let node: String
    public let failureDomain: String

    public init(node: String, failureDomain: String) {
        this.node = node
        this.failureDomain = failureDomain
    }

    public func toString(): String {
        "${node}@${failureDomain}"
    }
}

/**
 * 有界副本集：某个桶在某一代（epoch）的固定副本目标集。
 *
 * 不变量：
 *   - 目标数 ≤ RF（**有界**；节点不足时如实变少，不放大）；
 *   - 同一故障域内的副本数尽量少（跨故障域放置）；
 *   - 同一代内目标集**不可变**：迁移换代会推进 epoch 并产生新的副本集。
 */
public class ReplicaSet {
    public let bucket: BucketKey
    /** 副本集代数：迁移换代时 +1 */
    public let epoch: Int64
    /** 期望副本数（RF） */
    public let replicationFactor: Int64
    /** 本代的目标集（固定） */
    public let targets: Array<ReplicaTarget>
    /** 写 quorum：达到它才算写成功 */
    public let writeQuorum: Int64
    /** 读 quorum：达到它才算读成功 */
    public let readQuorum: Int64

    public init(bucket: BucketKey, epoch: Int64, replicationFactor: Int64, targets: Array<ReplicaTarget>) {
        if (replicationFactor <= 0) {
            throw IllegalArgumentException("副本因子必须为正: ${replicationFactor}")
        }
        if (targets.size > replicationFactor) {
            throw IllegalArgumentException("目标数 ${targets.size} 超过副本因子 ${replicationFactor}")
        }
        this.bucket = bucket
        this.epoch = epoch
        this.replicationFactor = replicationFactor
        this.targets = targets
        // quorum 按实际可用目标数计算：目标不足时相应降低，但仍要求"过半"
        var quorum = replicationFactor / 2 + 1
        if (quorum > targets.size) {
            quorum = targets.size
        }
        this.writeQuorum = quorum
        this.readQuorum = quorum
    }

    /** 目标数（可能小于 RF：节点不足时如实反映） */
    public func size(): Int64 {
        targets.size
    }

    /** 是否已达成期望副本数 */
    public func isFullyReplicated(): Bool {
        targets.size >= replicationFactor
    }

    /** 是否包含某节点 */
    public func contains(node: String): Bool {
        for (t in targets) {
            if (t.node == node) {
                return true
            }
        }
        false
    }

    /** 各故障域的副本数（诊断：验证跨故障域放置） */
    public func failureDomainCounts(): HashMap<String, Int64> {
        let out = HashMap<String, Int64>()
        for (t in targets) {
            let cur = out.get(t.failureDomain) ?? 0
            out[t.failureDomain] = cur + 1
        }
        out
    }

    /** 单故障域最多承载几个副本 */
    public func maxReplicasPerFailureDomain(): Int64 {
        var max: Int64 = 0
        for ((_, c) in failureDomainCounts()) {
            if (c > max) {
                max = c
            }
        }
        max
    }

    public func toString(): String {
        let sb = StringBuilder()
        sb.append("ReplicaSet(${bucket.toString()} epoch=${epoch} rf=${replicationFactor} [")
        for (t in targets) {
            sb.append("${t.node}@${t.failureDomain} ")
        }
        sb.append("])")
        sb.toString()
    }
}

/**
 * 放置器：把 RF 个副本跨故障域放置到候选节点上。
 *
 * 确定性：候选节点先按 (故障域, 节点名) 排序，故障域按轮转取，
 * 因此**所有节点独立算出同一个结果**（这是"读写 quorum 针对固定目标集"的前提）。
 */
public class ReplicaPlacement {
    /**
     * 为一个桶计算副本集。
     *
     * @param bucket 桶键
     * @param epoch 副本集代数
     * @param replicationFactor 期望副本数
     * @param candidates 候选节点（含故障域）
     */
    public static func place(bucket: BucketKey, epoch: Int64, replicationFactor: Int64,
        candidates: Array<PlacementNode>): ReplicaSet {
        if (replicationFactor <= 0) {
            throw IllegalArgumentException("副本因子必须为正: ${replicationFactor}")
        }
        // 按故障域分组，每组内按节点名排序（确定性）
        let byDomain = HashMap<String, ArrayList<String>>()
        let domains = ArrayList<String>()
        for (c in candidates) {
            match (byDomain.get(c.failureDomain)) {
                case Some(list) => list.add(c.node)
                case None =>
                    let list = ArrayList<String>()
                    list.add(c.node)
                    byDomain[c.failureDomain] = list
                    domains.add(c.failureDomain)
            }
        }
        let sortedDomains = domains.toArray()
        sort(sortedDomains)
        for ((domain, list) in byDomain) {
            let nodes = list.toArray()
            sort(nodes)
            byDomain[domain] = ArrayList<String>(nodes)
        }
        // 轮转取不同故障域，保证跨故障域放置。
        // 轮数上限是"单个故障域里的节点数"（不是故障域数）：故障域少时要在同一域内继续取，
        // 否则只有 1 个故障域时 RF=3 只会放下 1 个副本。
        var maxNodesPerDomain: Int64 = 0
        for ((_, list) in byDomain) {
            if (list.size > maxNodesPerDomain) {
                maxNodesPerDomain = list.size
            }
        }
        var targets = ArrayList<ReplicaTarget>()
        var round = 0
        while (targets.size < replicationFactor && round < maxNodesPerDomain) {
            for (d in sortedDomains) {
                if (targets.size >= replicationFactor) {
                    break
                }
                let list = byDomain.get(d) ?? ArrayList<String>()
                if (round < list.size) {
                    targets.add(ReplicaTarget(list[round], d))
                }
            }
            round++
        }
        ReplicaSet(bucket, epoch, replicationFactor, targets.toArray())
    }

    /**
     * 为一个桶计算**下一代**副本集：把要加入的节点加进来、要把移除的节点去掉。
     * 目标集仍是"跨故障域放置 + 有界"的规则。
     */
    public static func placeNext(bucket: BucketKey, epoch: Int64, replicationFactor: Int64,
        candidates: Array<PlacementNode>): ReplicaSet {
        place(bucket, epoch, replicationFactor, candidates)
    }
}
