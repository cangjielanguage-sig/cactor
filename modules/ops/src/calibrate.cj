/*
 * CActor Ops - 自动伸缩阈值容量校准（计划 20261213 §7 W17 / 20261212 §10.1）
 *
 * `Autoscaler` 的 `targetLatencyUs` / `triggerRatio` / `scaleDownRatio` 等阈值若靠拍脑袋设定，
 * 要么永远不扩容，要么在正常波动时频繁抖动。本文件提供**纯函数**校准：
 *   - 输入是同一真实负载下的两组 p99 时延样本（基线并发与过载并发）；
 *   - 先算各自中位数与噪声带（中位数绝对偏差 MAD，抗单个调度尖峰）；中位数差必须为正，
 *     且满足「差 > 2 × 噪声带」或「过载组最小样本 > 基线组最大样本（两组不重叠）」之一
 *     才算 `separationOk`（与同环境对照基准同一思路：不把噪声当信号）；
 *   - 选 `targetLatencyUs` 使基线落在滞回区间（需求比 < triggerRatio）、过载可触发扩容
 *     （需求比 >= triggerRatio），并在可能时把基线抬到中位数；
 *   - 缩容阈值是 `targetLatencyUs * scaleDownRatio`，输出可直接构造 `ScalePolicy`。
 *
 * 本函数不访问网络/磁盘，也不调用任何云 API；真实样本由 `tools/w17_calibrate.py`
 * 从本机跨进程基准（`tools/w17_bench.py`）采集后注入。
 */
package cactor_ops

import std.sort.*

/**
 * 校准结果：包含中位数、噪声带、判定布尔与可直接用于 `Autoscaler` 的 `ScalePolicy`。
 * 采样数、噪声与是否可区分全部来自输入样本，不做放大或外推。
 */
public class LatencyCalibration <: ToString {
    public let baselineSampleCount: Int64
    public let overloadSampleCount: Int64
    public let baselineMedianUs: Int64
    public let overloadMedianUs: Int64
    public let noiseBandUs: Int64
    public let overloadRatio: Float64
    public let separationOk: Bool
    public let targetLatencyUs: Int64
    public let scaleDownThresholdUs: Int64
    public let baselineNoChange: Bool
    public let overloadTriggers: Bool
    public let policy: ScalePolicy

    public init(baselineSampleCount: Int64, overloadSampleCount: Int64, baselineMedianUs: Int64,
        overloadMedianUs: Int64, noiseBandUs: Int64, overloadRatio: Float64, separationOk: Bool,
        targetLatencyUs: Int64, scaleDownThresholdUs: Int64, baselineNoChange: Bool,
        overloadTriggers: Bool, policy: ScalePolicy) {
        this.baselineSampleCount = baselineSampleCount
        this.overloadSampleCount = overloadSampleCount
        this.baselineMedianUs = baselineMedianUs
        this.overloadMedianUs = overloadMedianUs
        this.noiseBandUs = noiseBandUs
        this.overloadRatio = overloadRatio
        this.separationOk = separationOk
        this.targetLatencyUs = targetLatencyUs
        this.scaleDownThresholdUs = scaleDownThresholdUs
        this.baselineNoChange = baselineNoChange
        this.overloadTriggers = overloadTriggers
        this.policy = policy
    }

    public func toString(): String {
        "LatencyCalibration(baseline=${baselineMedianUs}us overload=${overloadMedianUs}us noise=${noiseBandUs}us " +
        "target=${targetLatencyUs}us trigger=${policy.triggerRatio} down=${policy.scaleDownRatio} " +
        "separationOk=${separationOk})"
    }
}

func sortedMedian(samples: Array<Int64>): Int64 {
    let sorted = samples.clone()
    sort(sorted)
    let n = sorted.size
    if (n % 2 == 1) {
        sorted[n / 2]
    } else {
        (sorted[n / 2 - 1] + sorted[n / 2]) / 2
    }
}

func minOf(samples: Array<Int64>): Int64 {
    var m = samples[0]
    for (x in samples) {
        if (x < m) {
            m = x
        }
    }
    m
}

func maxOf(samples: Array<Int64>): Int64 {
    var m = samples[0]
    for (x in samples) {
        if (x > m) {
            m = x
        }
    }
    m
}

/** 中位数绝对偏差（MAD）：比最大偏差更抗单个调度尖峰，用于噪声带。 */
func medianAbsDeviation(samples: Array<Int64>, center: Int64): Int64 {
    let deviations = Array<Int64>(samples.size, {i => if (samples[i] >= center) { samples[i] - center } else { center - samples[i] }})
    sortedMedian(deviations)
}

/**
 * 由基线/过载 p99 样本校准延迟阈值并生成伸缩策略。
 *
 * 样本必须为正数（微秒）；空样本或非法样本抛 `OpsException`。
 * 当基线样本与过载样本的差不超过双方噪声带 2 倍时 `separationOk=false`，
 * 但策略仍按实测中位数给出（调用方应拒绝把不可区分的测量当作容量结论）。
 */
public func calibrateLatencyScalePolicy(baselineP99Samples: Array<Int64>,
    overloadP99Samples: Array<Int64>, minReplicas!: Int64 = 1, maxReplicas!: Int64 = 16,
    targetQueueAgeMs!: Int64 = 100, targetGpuQueue!: Int64 = 2, highMemoryRatio!: Float64 = 0.85,
    lowMemoryRatio!: Float64 = 0.5, triggerRatio!: Float64 = 1.2, scaleDownRatio!: Float64 = 0.5,
    scaleUpCooldownMs!: Int64 = 1000, scaleDownCooldownMs!: Int64 = 5000,
    maxStep!: Int64 = 2): LatencyCalibration {
    if (baselineP99Samples.isEmpty() || overloadP99Samples.isEmpty()) {
        throw OpsException("校准样本不能为空")
    }
    for (s in baselineP99Samples) {
        if (s <= 0) {
            throw OpsException("基线样本必须为正数: ${s}")
        }
    }
    for (s in overloadP99Samples) {
        if (s <= 0) {
            throw OpsException("过载样本必须为正数: ${s}")
        }
    }
    if (triggerRatio <= 1.0 || scaleDownRatio <= 0.0 || scaleDownRatio >= 1.0) {
        throw OpsException("校准比率非法：triggerRatio 须 > 1，scaleDownRatio 须在 (0,1)")
    }

    let baselineMedian = sortedMedian(baselineP99Samples)
    let overloadMedian = sortedMedian(overloadP99Samples)
    let noise = max(medianAbsDeviation(baselineP99Samples, baselineMedian),
        medianAbsDeviation(overloadP99Samples, overloadMedian))
    let delta = overloadMedian - baselineMedian
    // 可区分性两条口径任一成立：① 中位数差距 > 2×MAD 噪声带；② 两组样本完全不重叠
    // （过载最小样本仍严格大于基线最大样本——高负载尾部波动大但方向一致时仍可判定）。
    let separationOk = delta > 0 && (delta > 2 * noise || minOf(overloadP99Samples) > maxOf(baselineP99Samples))
    let overloadRatio = Float64(overloadMedian) / Float64(baselineMedian)

    // 选阈值 t 使基线 ratio < triggerRatio 且过载 ratio >= triggerRatio：
    //   baseline / triggerRatio < t <= overload / triggerRatio
    // 区间非空时取满足条件且尽量接近基线中位数的整数；区间为空则退回基线中位数。
    var target = max(1, baselineMedian)
    let maxTargetForOverload = Int64(Float64(overloadMedian) / triggerRatio)
    let minTargetForBaseline = Int64(Float64(baselineMedian) / triggerRatio) + 1
    if (maxTargetForOverload >= minTargetForBaseline && maxTargetForOverload < target && maxTargetForOverload > 0) {
        target = maxTargetForOverload
    }
    if (target <= 0) {
        target = 1
    }
    let baselineDemand = Float64(baselineMedian) / Float64(target)
    let overloadDemand = Float64(overloadMedian) / Float64(target)
    let baselineNoChange = baselineDemand < triggerRatio
    let overloadTriggers = overloadDemand >= triggerRatio
    let scaleDownThreshold = max(1, Int64(Float64(target) * scaleDownRatio))

    let policy = ScalePolicy(minReplicas: minReplicas, maxReplicas: maxReplicas,
        targetQueueAgeMs: targetQueueAgeMs, targetLatencyUs: target, targetGpuQueue: targetGpuQueue,
        highMemoryRatio: highMemoryRatio, lowMemoryRatio: lowMemoryRatio, triggerRatio: triggerRatio,
        scaleDownRatio: scaleDownRatio, scaleUpCooldownMs: scaleUpCooldownMs,
        scaleDownCooldownMs: scaleDownCooldownMs, maxStep: maxStep)
    LatencyCalibration(baselineP99Samples.size, overloadP99Samples.size, baselineMedian,
        overloadMedian, noise, overloadRatio, separationOk, target, scaleDownThreshold,
        baselineNoChange, overloadTriggers, policy)
}
