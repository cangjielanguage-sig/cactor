/*
 * CActor Ops - 本地副本预热与排空控制器（计划 20261212 §10.1 第 5 条 / 20261213 §7 W17）
 *
 * 计划要求："先预热再切路由，缩容前拒绝新激活并完成排空。"
 * 本文件把 `Autoscaler` 的**决策建议**接到真实本地副本生命周期上（不调用任何云 API）：
 *   - 副本状态：Warming（已创建、尚未接流量）→ Active（预热完成、可接新激活）→
 *     Draining（已停止接新激活、等待在途完成）→ Removed；
 *   - 扩容：`beginScaleOut(targetTotal)` 创建 Warming 副本，只有 `activateReplica(id)` 之后
 *     的 Active 副本才被 `submit` 路由到（先预热再切路由）；`completeScaleOut` 前必须没有
 *     Warming 残留（预热失败的副本通过 `discardWarming` 移除，不会接流量）；
 *   - 缩容：`beginScaleIn(count)` 选择在途最少的活跃副本进入 Draining，并**全局拒绝新激活**
 *     （`submit` 抛 `DrainingException`）；`completeScaleIn` 只有在被缩副本在途为 0 时才移除
 *     副本并提交 Autoscaler（超时抛 `DrainTimeoutException`，保持 Draining 等待重试）；
 *   - 路由：`submit` 在 Active 副本里选在途最少者（同值按 id 确定性），真实并发执行任务并在
 *     完成后归还计数；无活跃副本抛 `NoActiveReplicaException`；
 *   - 背压：`shouldThrottle(inputs)` 表示下游信用耗尽（此时 Autoscaler 也会拒绝扩容，先限流）。
 * 单进程本地模型；多副本跨进程/跨机部署由应用将副本映射到实际进程或分片。
 */
package cactor_ops

import std.collection.*
import std.sync.*
import std.time.*

/** 副本生命周期状态 */
public enum ReplicaState <: ToString & Equatable<ReplicaState> {
    | Warming
    | Active
    | Draining
    | Removed

    public func toString(): String {
        match (this) {
            case Warming => "warming"
            case Active => "active"
            case Draining => "draining"
            case Removed => "removed"
        }
    }

    public operator func ==(other: ReplicaState): Bool {
        toString() == other.toString()
    }

    public operator func !=(other: ReplicaState): Bool {
        !(this == other)
    }
}

/** 无可用活跃副本 */
public class NoActiveReplicaException <: OpsException {
    public init() {
        super("没有可用的活跃副本（副本可能仍在预热或被排空）")
    }

    public init(message: String) {
        super(message)
    }
}

/** 缩容排空中拒绝新激活 */
public class DrainingException <: OpsException {
    public init() {
        super("缩容排空中：拒绝新激活，等待在途任务完成")
    }

    public init(message: String) {
        super(message)
    }
}

/** 预热未完成时不能完成扩容（不能把 Warming 副本当 Active 接流量） */
public class WarmupPendingException <: OpsException {
    public init(message: String) {
        super(message)
    }
}

/** 排空等待超时（副本仍在 Draining，在途未归零） */
public class DrainTimeoutException <: OpsException {
    public init(message: String) {
        super(message)
    }
}

/** 副本状态快照（只读） */
public class ReplicaSnapshot <: ToString {
    public let id: String
    public let state: ReplicaState
    public let inFlight: Int64
    public let completed: Int64
    public let activatedAt: Int64

    public init(id: String, state: ReplicaState, inFlight: Int64, completed: Int64, activatedAt: Int64) {
        this.id = id
        this.state = state
        this.inFlight = inFlight
        this.completed = completed
        this.activatedAt = activatedAt
    }

    public func toString(): String {
        "Replica(${id} ${state.toString()} inflight=${inFlight} done=${completed})"
    }
}

class ReplicaInfo {
    let id: String
    init(id: String) {
        this.id = id
    }
    var state: ReplicaState = ReplicaState.Warming
    var inFlight: Int64 = 0
    var completed: Int64 = 0
    var activatedAt: Int64 = 0
}

/** 本地副本控制器（预热 → 切路由 → 排空） */
public class ScalingController <: ToString {
    private let policy: ScalePolicy
    private let autoscaler: Autoscaler
    private let clock: () -> Int64
    private let mutex = Mutex()
    private let idleCond: Condition
    private let replicas = HashMap<String, ReplicaInfo>()
    private let order = ArrayList<String>()
    private var nextReplicaSeq: Int64 = 0
    private var scalingIn: Bool = false
    private var totalCompleted: Int64 = 0
    private var totalFailed: Int64 = 0
    private var warmFailures: Int64 = 0
    private var activations: Int64 = 0

    /**
     * @param initialReplicas 初始创建的副本数（初始状态为 Warming，需显式 activateReplica 后才接流量）
     * @param clock 注入时间（毫秒），用于 activate/drain 时间戳
     */
    public init(policy: ScalePolicy, initialReplicas: Int64, clock!: () -> Int64 = { => 0 }) {
        if (initialReplicas < policy.minReplicas || initialReplicas > policy.maxReplicas) {
            throw OpsException("初始副本数 ${initialReplicas} 超出策略范围")
        }
        this.policy = policy
        this.autoscaler = Autoscaler(policy, initialReplicas)
        this.clock = clock
        this.idleCond = synchronized(mutex) { mutex.condition() }
        for (_ in 0..initialReplicas) {
            createLocked()
        }
    }

    private func createLocked(): String {
        let id = "replica-${nextReplicaSeq}"
        nextReplicaSeq++
        replicas[id] = ReplicaInfo(id)
        order.add(id)
        id
    }

    private func now(): Int64 {
        clock()
    }

    /** 当前全部副本（按 id 排序，确定性） */
    public func snapshot(): Array<ReplicaSnapshot> {
        synchronized(mutex) {
            let ids = order.toArray()
            for (i in 1..ids.size) {
                let cur = ids[i]
                var j = i - 1
                while (j >= 0 && ids[j] > cur) {
                    ids[j + 1] = ids[j]
                    j--
                }
                ids[j + 1] = cur
            }
            let out = ArrayList<ReplicaSnapshot>()
            for (id in ids) {
                let info = replicas.get(id).getOrThrow()
                if (info.state != ReplicaState.Removed) {
                    out.add(ReplicaSnapshot(info.id, info.state, info.inFlight, info.completed, info.activatedAt))
                }
            }
            out.toArray()
        }
    }

    public func replicateCount(state: ReplicaState): Int64 {
        synchronized(mutex) {
            var n: Int64 = 0
            for ((_, info) in replicas) {
                if (info.state == state) {
                    n++
                }
            }
            n
        }
    }

    public func activeCount(): Int64 {
        replicateCount(ReplicaState.Active)
    }

    public func warmingCount(): Int64 {
        replicateCount(ReplicaState.Warming)
    }

    public func drainingCount(): Int64 {
        replicateCount(ReplicaState.Draining)
    }

    /** 是否处于缩容排空事务中（期间拒绝新激活） */
    public func isDraining(): Bool {
        synchronized(mutex) { scalingIn }
    }

    /** 预热完成的副本切换到 Active（只有 Active 才接新激活） */
    public func activateReplica(id: String): Unit {
        synchronized(mutex) {
            let info = match (replicas.get(id)) {
                case Some(r) => r
                case None => throw OpsException("副本 ${id} 不存在")
            }
            if (info.state != ReplicaState.Warming) {
                throw OpsException("副本 ${id} 当前 ${info.state.toString()}，只有 Warming 可激活")
            }
            info.state = ReplicaState.Active
            info.activatedAt = now()
            activations++
        }
    }

    /** 预热失败：丢弃 Warming 副本（移除且不会接流量） */
    public func discardWarming(id: String, reason: String): Unit {
        synchronized(mutex) {
            let info = match (replicas.get(id)) {
                case Some(r) => r
                case None => throw OpsException("副本 ${id} 不存在")
            }
            if (info.state != ReplicaState.Warming) {
                throw OpsException("副本 ${id} 当前 ${info.state.toString()}，只有 Warming 可丢弃")
            }
            info.state = ReplicaState.Removed
            warmFailures++
            let _ = reason
        }
    }

    /** 开始扩容：创建 Warming 副本直到活跃+预热总数达到 targetTotal（尚不接流量） */
    public func beginScaleOut(targetTotal: Int64): Array<String> {
        synchronized(mutex) {
            if (scalingIn || drainingCountLocked() > 0) {
                throw DrainingException("缩容排空中不能同时扩容")
            }
            let active = countLocked(ReplicaState.Active)
            let warming = countLocked(ReplicaState.Warming)
            if (targetTotal <= active + warming) {
                throw OpsException("目标副本数 ${targetTotal} 不大于当前活跃+预热副本数 ${active + warming}")
            }
            if (targetTotal > policy.maxReplicas) {
                throw OpsException("目标副本数 ${targetTotal} 超过策略上限 ${policy.maxReplicas}")
            }
            let created = ArrayList<String>()
            while (active + warming + created.size < targetTotal) {
                created.add(createLocked())
            }
            created.toArray()
        }
    }

    /** 完成扩容：要求没有 Warming 残留（全部已激活或已丢弃），并提交 Autoscaler 统计 */
    public func completeScaleOut(nowMillis!: Int64 = -1): Unit {
        synchronized(mutex) {
            if (scalingIn) {
                throw DrainingException("缩容排空中不能完成扩容")
            }
            let warming = countLocked(ReplicaState.Warming)
            if (warming > 0) {
                throw WarmupPendingException("仍有 ${warming} 个 Warming 副本未激活（先预热或丢弃后再切路由）")
            }
            let active = countLocked(ReplicaState.Active)
            let current = autoscaler.replicas()
            if (active > current) {
                let ts = if (nowMillis >= 0) { nowMillis } else { now() }
                autoscaler.commit(ScaleDecision(ScaleAction.ScaleOut, active, "scale-out 预热完成"), ts)
            }
        }
    }

    /** 开始缩容：选择在途最少的活跃副本进入 Draining，并拒绝所有新激活 */
    public func beginScaleIn(count: Int64): Array<String> {
        synchronized (mutex) {
            if (scalingIn || countLocked(ReplicaState.Draining) > 0) {
                throw DrainingException("已有缩容排空事务在进行")
            }
            if (count <= 0) {
                throw OpsException("缩容副本数必须为正: ${count}")
            }
            let active = countLocked(ReplicaState.Active)
            let removable = min(count, active - policy.minReplicas)
            if (removable <= 0) {
                throw OpsException("已达最小副本数 ${policy.minReplicas}，不能缩容")
            }
            let candidates = ArrayList<ReplicaInfo>()
            for (id in order) {
                let info = replicas.get(id).getOrThrow()
                if (info.state == ReplicaState.Active) {
                    candidates.add(info)
                }
            }
            let arr = candidates.toArray()
            for (i in 1..arr.size) {
                let cur = arr[i]
                var j = i - 1
                while (j >= 0 && (arr[j].inFlight > cur.inFlight ||
                    (arr[j].inFlight == cur.inFlight && arr[j].id > cur.id))) {
                    arr[j + 1] = arr[j]
                    j--
                }
                arr[j + 1] = cur
            }
            let picked = ArrayList<String>()
            for (i in 0..removable) {
                arr[i].state = ReplicaState.Draining
                picked.add(arr[i].id)
            }
            scalingIn = true
            picked.toArray()
        }
    }

    /**
     * 完成缩容：等待所有 Draining 副本在途为 0 后移除并提交 Autoscaler。
     * @param timeoutMs 0 表示立即检查不等待；否则最多等待指定毫秒，超时抛 DrainTimeoutException 且保持 Draining
     */
    public func completeScaleIn(timeoutMs!: Int64 = 0, nowMillis!: Int64 = -1): Array<String> {
        synchronized(mutex) {
            if (!scalingIn && countLocked(ReplicaState.Draining) == 0) {
                throw OpsException("没有进行中的缩容排空事务")
            }
            let deadline = MonoTime.now() + Duration.millisecond * timeoutMs
            while (true) {
                var pending: Int64 = 0
                for ((_, info) in replicas) {
                    if (info.state == ReplicaState.Draining && info.inFlight > 0) {
                        pending += info.inFlight
                    }
                }
                if (pending == 0) {
                    break
                }
                let remaining = deadline - MonoTime.now()
                if (timeoutMs <= 0 || remaining <= Duration.Zero) {
                    throw DrainTimeoutException("仍有 ${pending} 个在途任务未完成，等待排空后重试")
                }
                idleCond.wait(timeout: remaining)
            }
            let removed = ArrayList<String>()
            for (id in order) {
                let info = replicas.get(id).getOrThrow()
                if (info.state == ReplicaState.Draining) {
                    info.state = ReplicaState.Removed
                    removed.add(id)
                }
            }
            scalingIn = false
            let active = countLocked(ReplicaState.Active)
            let current = autoscaler.replicas()
            if (active < current) {
                let ts = if (nowMillis >= 0) { nowMillis } else { now() }
                autoscaler.commit(ScaleDecision(ScaleAction.ScaleIn, active, "scale-in 排空完成",
                    drainFirst: true), ts)
            }
            removed.toArray()
        }
    }

    /**
     * 提交一个激活任务：只路由到 Active 副本（在途最少者），真实并发执行并跟踪在途计数。
     * 缩容排空事务期间拒绝新激活（`DrainingException`）；无 Active 副本抛 `NoActiveReplicaException`。
     * @return 选中的副本 id
     */
    public func submit(work: () -> Unit): String {
        let (replicaId, info) = synchronized(mutex) {
            if (scalingIn || countLocked(ReplicaState.Draining) > 0) {
                throw DrainingException()
            }
            var best: Option<ReplicaInfo> = None<ReplicaInfo>
            for (id in order) {
                let r = replicas.get(id).getOrThrow()
                if (r.state != ReplicaState.Active) {
                    continue
                }
                match (best) {
                    case None => best = Some(r)
                    case Some(cur) =>
                        if (r.inFlight < cur.inFlight || (r.inFlight == cur.inFlight && r.id < cur.id)) {
                            best = Some(r)
                        }
                }
            }
            let picked = match (best) {
                case Some(r) => r
                case None => throw NoActiveReplicaException()
            }
            picked.inFlight++
            (picked.id, picked)
        }
        let target = info
        let task = work
        spawn {
            var failed = false
            try {
                task()
            } catch (_: Exception) {
                failed = true
            }
            synchronized(mutex) {
                if (target.inFlight > 0) {
                    target.inFlight--
                }
                if (failed) {
                    totalFailed++
                } else {
                    target.completed++
                    totalCompleted++
                }
                idleCond.notifyAll()
            }
            ()
        }
        replicaId
    }

    /** 等待全部副本在途任务归零；超时返回 false */
    public func awaitIdle(timeoutMs: Int64): Bool {
        let deadline = MonoTime.now() + Duration.millisecond * timeoutMs
        var idle = false
        synchronized(mutex) {
            while (true) {
                var pending: Int64 = 0
                for ((_, info) in replicas) {
                    if (info.state != ReplicaState.Removed) {
                        pending += info.inFlight
                    }
                }
                if (pending == 0) {
                    idle = true
                    break
                }
                let remaining = deadline - MonoTime.now()
                if (remaining <= Duration.Zero) {
                    idle = false
                    break
                }
                idleCond.wait(timeout: remaining)
            }
        }
        idle
    }

    /** 下游信用耗尽时为 true：先限流，不扩容放大压力（与 Autoscaler 决策一致） */
    public func shouldThrottle(inputs: ScaleInputs): Bool {
        inputs.downstreamCreditAvailable == 0
    }

    /** 用 Autoscaler 产出建议（不修改副本，调用方可按 beginScaleIn/ScaleOut 执行） */
    public func propose(inputs: ScaleInputs): ScaleDecision {
        autoscaler.propose(inputs)
    }

    public func stats(): Array<Int64> {
        synchronized(mutex) {
            let auto = autoscaler.stats()
            [activations, totalCompleted, totalFailed, warmFailures, auto[1], auto[2], auto[3]]
        }
    }

    private func countLocked(state: ReplicaState): Int64 {
        var n: Int64 = 0
        for ((_, info) in replicas) {
            if (info.state == state) {
                n++
            }
        }
        n
    }

    private func drainingCountLocked(): Int64 {
        countLocked(ReplicaState.Draining)
    }

    public func toString(): String {
        "ScalingController(active=${activeCount()} warming=${warmingCount()} draining=${drainingCount()})"
    }
}
