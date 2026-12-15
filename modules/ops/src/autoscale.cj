/*
 * CActor Ops - 自动伸缩/背压反馈信号（计划 20261212 §10.1 第 5 条 / 20261213 §7）
 *
 * "自动扩缩容按排队年龄、服务耗时、可用内存、下游信用与 GPU 排队共同判断；
 *  分片迁移限并发、带宽和冷却期。先预热再切路由，缩容前拒绝新激活并完成排空。
 *  下游已饱和时先限流，避免扩容放大压力。"
 *
 * 本文件只产出**决策建议**（不调用任何云 API、不直接改副本数）：
 *   - 下游信用耗尽（`downstreamCreditAvailable == 0`）时**禁止扩容**（先限流，不放大）；
 *   - 扩容触发：排队年龄 > targetQueueAgeMs 或 p99 时延 > targetLatencyUs 或 GPU 队列 > 目标；
 *     达到 triggerRatio（默认 1.2）才扩，带滞回与扩容冷却；
 *   - 缩容前置：排队/时延/GPU 队列都低于 scaleDownRatio（默认 0.5）且内存水位 < lowWatermark，
 *     带缩容冷却，并标注 `drainFirst=true`（调用方必须先拒绝新激活并排空再减少副本）；
 *   - 内存压力（used/limit >= highWatermark）触发扩容（先缓解，但同样受下游饱和限制）；
 *   - 目标副本数钳制在 [minReplicas, maxReplicas]，单步最多加减 maxStep。
 */
package cactor_ops

import std.sync.*

/** 伸缩动作 */
public enum ScaleAction <: ToString & Equatable<ScaleAction> {
    | ScaleOut
    | ScaleIn
    | NoChange

    public func toString(): String {
        match (this) {
            case ScaleOut => "scale-out"
            case ScaleIn => "scale-in"
            case NoChange => "no-change"
        }
    }

    public operator func ==(other: ScaleAction): Bool {
        toString() == other.toString()
    }

    public operator func !=(other: ScaleAction): Bool {
        !(this == other)
    }
}

/** 伸缩策略 */
public class ScalePolicy <: ToString {
    public let minReplicas: Int64
    public let maxReplicas: Int64
    public let targetQueueAgeMs: Int64
    public let targetLatencyUs: Int64
    public let targetGpuQueue: Int64
    public let highMemoryRatio: Float64
    public let lowMemoryRatio: Float64
    public let triggerRatio: Float64
    public let scaleDownRatio: Float64
    public let scaleUpCooldownMs: Int64
    public let scaleDownCooldownMs: Int64
    public let maxStep: Int64

    public init(minReplicas!: Int64 = 1, maxReplicas!: Int64 = 16, targetQueueAgeMs!: Int64 = 100,
        targetLatencyUs!: Int64 = 20_000, targetGpuQueue!: Int64 = 2, highMemoryRatio!: Float64 = 0.85,
        lowMemoryRatio!: Float64 = 0.5, triggerRatio!: Float64 = 1.2, scaleDownRatio!: Float64 = 0.5,
        scaleUpCooldownMs!: Int64 = 1000, scaleDownCooldownMs!: Int64 = 5000, maxStep!: Int64 = 2) {
        if (minReplicas <= 0 || maxReplicas < minReplicas) {
            throw OpsException("副本数范围非法: [${minReplicas}, ${maxReplicas}]")
        }
        if (targetQueueAgeMs <= 0 || targetLatencyUs <= 0 || targetGpuQueue < 0) {
            throw OpsException("目标阈值非法")
        }
        if (highMemoryRatio <= 0.0 || highMemoryRatio > 1.0 || lowMemoryRatio <= 0.0 ||
            lowMemoryRatio >= highMemoryRatio) {
            throw OpsException("内存水位非法")
        }
        if (triggerRatio <= 1.0 || scaleDownRatio <= 0.0 || scaleDownRatio >= 1.0) {
            throw OpsException("比率阈值非法：triggerRatio 须 > 1，scaleDownRatio 须在 (0,1)")
        }
        if (scaleUpCooldownMs < 0 || scaleDownCooldownMs < 0 || maxStep <= 0) {
            throw OpsException("冷却期/步长非法")
        }
        this.minReplicas = minReplicas
        this.maxReplicas = maxReplicas
        this.targetQueueAgeMs = targetQueueAgeMs
        this.targetLatencyUs = targetLatencyUs
        this.targetGpuQueue = targetGpuQueue
        this.highMemoryRatio = highMemoryRatio
        this.lowMemoryRatio = lowMemoryRatio
        this.triggerRatio = triggerRatio
        this.scaleDownRatio = scaleDownRatio
        this.scaleUpCooldownMs = scaleUpCooldownMs
        this.scaleDownCooldownMs = scaleDownCooldownMs
        this.maxStep = maxStep
    }

    public func toString(): String {
        "ScalePolicy([${minReplicas},${maxReplicas}] q=${targetQueueAgeMs}ms lat=${targetLatencyUs}us)"
    }
}

/** 当前观测输入（由指标/运行时采集后传入） */
public class ScaleInputs <: ToString {
    public let currentReplicas: Int64
    public let queueAgeMs: Int64
    public let latencyP99Us: Int64
    public let memoryUsedBytes: Int64
    public let memoryLimitBytes: Int64
    public let downstreamCreditAvailable: Int64
    public let gpuQueueDepth: Int64
    public let nowMillis: Int64

    public init(currentReplicas: Int64, queueAgeMs: Int64, latencyP99Us: Int64,
        memoryUsedBytes!: Int64 = 0, memoryLimitBytes!: Int64 = 1,
        downstreamCreditAvailable!: Int64 = 1, gpuQueueDepth!: Int64 = 0, nowMillis!: Int64 = 0) {
        if (currentReplicas < 0 || queueAgeMs < 0 || latencyP99Us < 0) {
            throw OpsException("伸缩输入不能为负")
        }
        if (memoryLimitBytes <= 0 || memoryUsedBytes < 0 || memoryUsedBytes > memoryLimitBytes) {
            throw OpsException("内存观测非法: used=${memoryUsedBytes} limit=${memoryLimitBytes}")
        }
        if (downstreamCreditAvailable < 0 || gpuQueueDepth < 0) {
            throw OpsException("信用/GPU 队列不能为负")
        }
        this.currentReplicas = currentReplicas
        this.queueAgeMs = queueAgeMs
        this.latencyP99Us = latencyP99Us
        this.memoryUsedBytes = memoryUsedBytes
        this.memoryLimitBytes = memoryLimitBytes
        this.downstreamCreditAvailable = downstreamCreditAvailable
        this.gpuQueueDepth = gpuQueueDepth
        this.nowMillis = nowMillis
    }

    public func memoryRatio(): Float64 {
        Float64(memoryUsedBytes) / Float64(memoryLimitBytes)
    }

    public func toString(): String {
        "ScaleInputs(replicas=${currentReplicas} queue=${queueAgeMs}ms p99=${latencyP99Us}us mem=${memoryUsedBytes}/${memoryLimitBytes} credit=${downstreamCreditAvailable} gpuQ=${gpuQueueDepth})"
    }
}

/** 伸缩决策 */
public class ScaleDecision <: ToString {
    public let action: ScaleAction
    public let desiredReplicas: Int64
    public let reason: String
    public let drainFirst: Bool
    public let blockedBySaturation: Bool

    public init(action: ScaleAction, desiredReplicas: Int64, reason: String,
        drainFirst!: Bool = false, blockedBySaturation!: Bool = false) {
        this.action = action
        this.desiredReplicas = desiredReplicas
        this.reason = reason
        this.drainFirst = drainFirst
        this.blockedBySaturation = blockedBySaturation
    }

    public func toString(): String {
        "ScaleDecision(${action.toString()} -> ${desiredReplicas} ${reason}${if (drainFirst) { " drain-first" } else { "" }}${if (blockedBySaturation) { " saturation-blocked" } else { "" }})"
    }
}

/**
 * 有状态伸缩器：记录上次扩/缩时间用于冷却期；`propose` 纯计算决策，`commit` 由调用方在
 * 实际完成伸缩（扩容预热路由 / 缩容排空）后调用以推进状态与冷却计时。
 */
public class Autoscaler <: ToString {
    private let policy: ScalePolicy
    private let mutex = Mutex()
    private var currentReplicas: Int64
    private var lastScaleUpAt: Int64 = -1_000_000_000_000
    private var lastScaleDownAt: Int64 = -1_000_000_000_000
    private var decisions: Int64 = 0
    private var scaleUps: Int64 = 0
    private var scaleDowns: Int64 = 0
    private var blocked: Int64 = 0

    public init(policy: ScalePolicy, initialReplicas: Int64) {
        if (initialReplicas < policy.minReplicas || initialReplicas > policy.maxReplicas) {
            throw OpsException("初始副本数 ${initialReplicas} 超出策略范围")
        }
        this.policy = policy
        this.currentReplicas = initialReplicas
    }

    public func replicas(): Int64 {
        synchronized(mutex) { currentReplicas }
    }

    public func policyValue(): ScalePolicy {
        policy
    }

    /** 计算建议（不修改副本数也不消耗冷却期，便于先观察再执行） */
    public func propose(inputs: ScaleInputs): ScaleDecision {
        synchronized(mutex) {
            decisions++
            if (inputs.currentReplicas != currentReplicas) {
                // 用输入里的当前副本数作为基准更贴合外部观测；冷却状态仍用本实例
                let _ = inputs.currentReplicas
            }
            let cur = inputs.currentReplicas
            let saturated = inputs.downstreamCreditAvailable == 0
            let qRatio = Float64(inputs.queueAgeMs) / Float64(policy.targetQueueAgeMs)
            let latRatio = Float64(inputs.latencyP99Us) / Float64(policy.targetLatencyUs)
            let gpuPressure = if (policy.targetGpuQueue > 0) {
                Float64(inputs.gpuQueueDepth) / Float64(policy.targetGpuQueue)
            } else {
                if (inputs.gpuQueueDepth > 0) { 2.0 } else { 0.0 }
            }
            let memRatio = inputs.memoryRatio()
            let demand = max(max(qRatio, latRatio), gpuPressure)
            let wantOut = demand >= policy.triggerRatio || memRatio >= policy.highMemoryRatio
            if (wantOut) {
                if (cur >= policy.maxReplicas) {
                    return ScaleDecision(ScaleAction.NoChange, cur, "已达最大副本数",
                        blockedBySaturation: saturated)
                }
                if (saturated) {
                    blocked++
                    return ScaleDecision(ScaleAction.NoChange, cur,
                        "下游信用耗尽：先限流，禁止扩容放大压力", blockedBySaturation: true)
                }
                if (inputs.nowMillis - lastScaleUpAt < policy.scaleUpCooldownMs) {
                    return ScaleDecision(ScaleAction.NoChange, cur, "扩容冷却期内")
                }
                let step = min(policy.maxStep, policy.maxReplicas - cur)
                return ScaleDecision(ScaleAction.ScaleOut, cur + step,
                    "需求比 ${demand} / 内存水位 ${memRatio}")
            }
            // 缩容：所有信号都低于 scaleDownRatio 且内存低于低水位
            let wantIn = demand < policy.scaleDownRatio && memRatio < policy.lowMemoryRatio
            if (wantIn) {
                if (cur <= policy.minReplicas) {
                    return ScaleDecision(ScaleAction.NoChange, cur, "已达最小副本数")
                }
                if (inputs.nowMillis - lastScaleDownAt < policy.scaleDownCooldownMs) {
                    return ScaleDecision(ScaleAction.NoChange, cur, "缩容冷却期内")
                }
                let step = min(policy.maxStep, cur - policy.minReplicas)
                return ScaleDecision(ScaleAction.ScaleIn, cur - step,
                    "需求比 ${demand} 低于缩容阈值 / 内存水位 ${memRatio}", drainFirst: true)
            }
            ScaleDecision(ScaleAction.NoChange, cur, "处于滞回区间（需求比 ${demand}）")
        }
    }

    /**
     * 实际执行决策后调用：更新副本数与冷却计时。
     * 缩容动作要求调用方已先完成排空（`drainFirst`），这里只校验副本数合法。
     */
    public func commit(decision: ScaleDecision, nowMillis: Int64): Unit {
        synchronized(mutex) {
            if (decision.action == ScaleAction.NoChange) {
                return
            }
            if (decision.desiredReplicas < policy.minReplicas || decision.desiredReplicas > policy.maxReplicas) {
                throw OpsException("决策目标副本数 ${decision.desiredReplicas} 超出策略范围")
            }
            if (decision.action == ScaleAction.ScaleOut) {
                if (decision.desiredReplicas > currentReplicas) {
                    currentReplicas = decision.desiredReplicas
                    lastScaleUpAt = nowMillis
                    scaleUps++
                }
            } else {
                if (decision.desiredReplicas < currentReplicas) {
                    currentReplicas = decision.desiredReplicas
                    lastScaleDownAt = nowMillis
                    scaleDowns++
                }
            }
        }
    }

    public func stats(): Array<Int64> {
        synchronized(mutex) {
            [decisions, scaleUps, scaleDowns, blocked]
        }
    }

    public func toString(): String {
        "Autoscaler(replicas=${replicas()} ${policy.toString()})"
    }
}
