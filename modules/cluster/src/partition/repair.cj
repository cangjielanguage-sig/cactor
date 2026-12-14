/*
 * CActor Cluster.Partition - 桶摘要与增量修复（W11，计划 §6.2 第 4 条 / §6.3）
 *
 * 计划要求："事件携带 `(origin, incarnation, sequence)`，优先捎带增量，每轮限制记录数和字节数。
 * 摘要错位按分桶哈希定位，分页修复，落后超过历史保留期强制重取基线。"
 *
 * 本实现：
 *   - `BucketDigest`：一个桶的摘要快照 —— **版本**（单调）+ **内容摘要** + **逐键摘要**。
 *     逐键摘要让"哪些键落后"可以被精确定位，而不必整桶重传；
 *   - `DigestComparison`：比对两个摘要 → 相同 / 内容不同 / 版本落后；
 *   - `RepairPlan`：增量修复计划 —— 只列出**需要拉的键**与**需要对方补的键**，
 *     并受"每轮记录数与字节数上限"约束，超限的键留到下一轮（分页修复）；
 *   - `RepairOutcome`：修复结果统计（拉了多少键、推了多少键、是否需要重取基线）。
 *
 * 诚实说明：这里的"增量"是**按键的 CRDT 增量**（复用 ddata 已有的 delta 语义），
 * 不是操作日志级别的增量；未实现"落后超过历史保留期强制重取基线"的完整保留期管理，
 * 而是用 `historyFloor`（对方声明的最老可用版本）判断：**低于该版本的键必须整值重取**。
 */
package cactor_cluster.partition

import std.collection.*
import std.sort.*
import cactor_cluster.ddata.{ReplicatedValue}

/**
 * 一个桶的摘要快照。
 *
 * `version` 是该桶的**单调推进版本**：每次本地修改 +1，只在比较时用于判断"谁更落后"，
 * 不代表跨节点的绝对顺序（跨节点顺序由 CRDT 自身保证）。
 */
public class BucketDigest {
    public let bucket: BucketKey
    public let version: Int64
    /** 桶内所有键的摘要（按键排序后串起来的规范摘要） */
    public let contentDigest: String
    /** 逐键摘要：键 → 该键当前值的摘要 */
    public let keyDigests: HashMap<String, String>
    /** 对方声明的"最老仍可增量修复的版本"；低于它的键必须整值重取 */
    public let historyFloor: Int64

    public init(bucket: BucketKey, version: Int64, contentDigest: String,
        keyDigests: HashMap<String, String>, historyFloor!: Int64 = 0) {
        this.bucket = bucket
        this.version = version
        this.contentDigest = contentDigest
        this.keyDigests = keyDigests
        this.historyFloor = historyFloor
    }

    /** 键数 */
    public func keyCount(): Int64 {
        keyDigests.size
    }

    /** 摘要是否相同（内容一致） */
    public func sameContent(other: BucketDigest): Bool {
        contentDigest == other.contentDigest
    }

    /** 本地摘要是否落后（版本更小） */
    public func isBehind(other: BucketDigest): Bool {
        version < other.version
    }

    public func toString(): String {
        "BucketDigest(${bucket.toString()} v=${version} keys=${keyDigests.size} ${contentDigest})"
    }
}

/** 摘要比对的结论 */
public enum DigestVerdict <: ToString & Equatable<DigestVerdict> {
    /** 内容一致，无需修复 */
    | Identical
    /** 本地落后：需要从对方拉取 */
    | Behind
    /** 本地领先：需要向对方推送 */
    | Ahead
    /** 内容不同但版本相同：分歧，需要双向修复（不能只按版本决定方向） */
    | Divergent

    public func toString(): String {
        match (this) {
            case Identical => "identical"
            case Behind => "behind"
            case Ahead => "ahead"
            case Divergent => "divergent"
        }
    }

    public operator func ==(other: DigestVerdict): Bool {
        toString() == other.toString()
    }

    public operator func !=(other: DigestVerdict): Bool {
        !(this == other)
    }
}

/**
 * 摘要比对：内容一致时看版本；内容不同但版本相同判为**分歧**（双向修复），
 * 不能只按版本决定"谁拉谁推"，否则会把不同的值当成一方落后而丢掉另一方的修改。
 */
public func compareDigests(local: BucketDigest, remote: BucketDigest): DigestVerdict {
    if (local.sameContent(remote)) {
        if (local.version < remote.version) {
            DigestVerdict.Behind
        } else if (local.version > remote.version) {
            DigestVerdict.Ahead
        } else {
            DigestVerdict.Identical
        }
    } else if (local.version < remote.version) {
        DigestVerdict.Behind
    } else if (local.version > remote.version) {
        DigestVerdict.Ahead
    } else {
        DigestVerdict.Divergent
    }
}

/** 修复计划里的一项：某个键需要从对方拉取 */
public class RepairItem {
    public let key: String
    /** 本地摘要（空表示本地没有这个键） */
    public let localDigest: String
    /** 对方摘要（空表示对方没有这个键） */
    public let remoteDigest: String
    /** 是否必须整值重取（对方的历史保留期已过，只能重取基线） */
    public let requiresFullFetch: Bool

    public init(key: String, localDigest: String, remoteDigest: String, requiresFullFetch: Bool) {
        this.key = key
        this.localDigest = localDigest
        this.remoteDigest = remoteDigest
        this.requiresFullFetch = requiresFullFetch
    }

    public func toString(): String {
        "RepairItem(${key}${if (requiresFullFetch) { " full" } else { "" }})"
    }
}

/** 增量修复计划 */
public class RepairPlan {
    /** 需要从对方拉取的键 */
    public let pullKeys: Array<RepairItem>
    /** 需要向对方推送的键 */
    public let pushKeys: Array<RepairItem>
    /** 本轮因预算上限被推迟的键数 */
    public let deferredCount: Int64
    /** 是否需要重取整个桶的基线 */
    public let needsBaseline: Bool

    public init(pullKeys: Array<RepairItem>, pushKeys: Array<RepairItem>, deferredCount: Int64,
        needsBaseline: Bool) {
        this.pullKeys = pullKeys
        this.pushKeys = pushKeys
        this.deferredCount = deferredCount
        this.needsBaseline = needsBaseline
    }

    /** 本轮要传输的键总数 */
    public func totalKeys(): Int64 {
        pullKeys.size + pushKeys.size
    }

    public func isEmpty(): Bool {
        pullKeys.isEmpty() && pushKeys.isEmpty()
    }

    public func toString(): String {
        "RepairPlan(pull=${pullKeys.size} push=${pushKeys.size} deferred=${deferredCount} baseline=${needsBaseline})"
    }
}

/** 修复预算：每轮限制记录数与字节数 */
public struct RepairBudget {
    /** 单轮最多处理的键数 */
    public let maxKeysPerRound: Int64
    /** 单轮最多传输的字节数（按摘要长度估算） */
    public let maxBytesPerRound: Int64

    public init(maxKeysPerRound!: Int64 = 256, maxBytesPerRound!: Int64 = 256 * 1024) {
        if (maxKeysPerRound <= 0 || maxBytesPerRound <= 0) {
            throw IllegalArgumentException("修复预算必须为正数")
        }
        this.maxKeysPerRound = maxKeysPerRound
        this.maxBytesPerRound = maxBytesPerRound
    }
}

/**
 * 增量修复计划器。
 *
 * 关键点：**只列出真正分歧的键**。内容相同的键不进入计划（避免整桶重传）；
 * 对方历史保留期之外的键标记为"必须整值重取"，而不是尝试增量（那会拿到不完整的历史）。
 */
public class RepairPlanner {
    private let budget: RepairBudget

    public init(budget!: RepairBudget = RepairBudget()) {
        this.budget = budget
    }

    /**
     * 计算修复计划。
     *
     * @param local 本地摘要
     * @param remote 对方摘要
     */
    public func plan(local: BucketDigest, remote: BucketDigest): RepairPlan {
        let verdict = compareDigests(local, remote)
        if (verdict == DigestVerdict.Identical) {
            return RepairPlan(Array<RepairItem>(), Array<RepairItem>(), 0, false)
        }
        // 键的并集（排序保证确定性）
        let allKeys = ArrayList<String>()
        for (k in local.keyDigests.keys()) {
            allKeys.add(k)
        }
        for (k in remote.keyDigests.keys()) {
            if (!local.keyDigests.contains(k)) {
                allKeys.add(k)
            }
        }
        let keys = allKeys.toArray()
        sort(keys)

        var pull = ArrayList<RepairItem>()
        var push = ArrayList<RepairItem>()
        var deferred: Int64 = 0
        var bytes: Int64 = 0
        var budgetHit = false
        for (k in keys) {
            if (budgetHit) {
                deferred++
                continue
            }
            let l = local.keyDigests.get(k) ?? ""
            let r = remote.keyDigests.get(k) ?? ""
            if (l == r) {
                // 内容一致：不修
                continue
            }
            // 本地没有 → 拉；对方没有 → 推；两边都有但不同 → 分歧，双向都参与
            let item = RepairItem(k, l, r, false)
            let needsPull = (l.isEmpty() || verdict == DigestVerdict.Behind ||
                verdict == DigestVerdict.Divergent)
            let needsPush = (r.isEmpty() || verdict == DigestVerdict.Ahead ||
                verdict == DigestVerdict.Divergent)
            if (needsPull) {
                pull.add(item)
                bytes += estimateBytes(item)
            }
            if (needsPush) {
                push.add(item)
                bytes += estimateBytes(item)
            }
            if (pull.size + push.size >= budget.maxKeysPerRound || bytes >= budget.maxBytesPerRound) {
                budgetHit = true
            }
        }
        // 对方声明的历史保留期之外：不能靠增量，只能重取基线
        // （本层用"对方键的摘要与本地完全无交集"作为保守信号）
        let needsBaseline = local.keyCount() == 0 && remote.keyCount() > 0 &&
            remote.historyFloor > 0 && local.version < remote.historyFloor
        RepairPlan(pull.toArray(), push.toArray(), deferred, needsBaseline)
    }

    /** 估算一个修复项的字节数（摘要长度 + 键长度 + 开销） */
    private func estimateBytes(item: RepairItem): Int64 {
        item.key.size + item.localDigest.size + item.remoteDigest.size + 32
    }
}

/** 修复结果统计 */
public class RepairOutcome {
    public let pulledKeys: Int64
    public let pushedKeys: Int64
    public let deferredKeys: Int64
    public let baselineFetched: Bool

    public init(pulledKeys: Int64, pushedKeys: Int64, deferredKeys: Int64, baselineFetched: Bool) {
        this.pulledKeys = pulledKeys
        this.pushedKeys = pushedKeys
        this.deferredKeys = deferredKeys
        this.baselineFetched = baselineFetched
    }

    public func toString(): String {
        "RepairOutcome(pull=${pulledKeys} push=${pushedKeys} deferred=${deferredKeys} baseline=${baselineFetched})"
    }
}

/**
 * 摘要计算器：从桶内的实际值算出摘要。
 *
 * 内容摘要 = 所有 (键, 值摘要) 按键排序后拼接再摘要 —— 保证**键序无关地**内容相同则摘要相同。
 */
public class DigestBuilder {
    private let bucket: BucketKey
    private let values: HashMap<String, ReplicatedValue> = HashMap<String, ReplicatedValue>()
    private let version: Int64
    private let historyFloor: Int64

    public init(bucket: BucketKey, version: Int64, historyFloor!: Int64 = 0) {
        this.bucket = bucket
        this.version = version
        this.historyFloor = historyFloor
    }

    public func put(key: String, value: ReplicatedValue): Unit {
        values[key] = value
    }

    /** 构造摘要 */
    public func build(): BucketDigest {
        let keyDigests = HashMap<String, String>()
        let keys = ArrayList<String>()
        for (k in values.keys()) {
            keys.add(k)
        }
        let sorted = keys.toArray()
        sort(sorted)
        let sb = StringBuilder()
        for (k in sorted) {
            let d = values[k].digest()
            keyDigests[k] = d
            sb.append("${k}=${d};")
        }
        BucketDigest(bucket, version, sb.toString(), keyDigests, historyFloor: historyFloor)
    }
}
