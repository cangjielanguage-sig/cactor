/*
 * CActor - W17 自动伸缩阈值容量校准测试（计划 20261213 §7 W17 / 20261212 §10.1）
 *
 * 验证 `calibrateLatencyScalePolicy` 的纯测量口径：
 *   - 中位数、噪声带与可区分性判定（差距必须超过双方噪声带 2 倍）；
 *   - 校准出的 targetLatencyUs 让基线落在滞回区间、过载可触发扩容；
 *   - 小差距样本下选择下压阈值以保留“基线不扩、过载必扩”；
 *   - 不可区分时如实标记 separationOk=false；
 *   - 非法样本/比率/副本范围被拒绝；自定义策略旋钮原样保留。
 */
package cactor_tests.unit.ops

import std.unittest.*
import std.unittest.testmacro.*
import cactor_ops.*

@Test
class W17CalibrateTest {
    @TestCase
    public func calibrationDecidesWithMeasuredSamples(): Unit {
        let cal = calibrateLatencyScalePolicy([80, 82, 78, 81], [150, 160, 155, 170])
        @Expect(cal.baselineMedianUs, 80)
        @Expect(cal.overloadMedianUs, 157)
        @Expect(cal.noiseBandUs, 5)
        @Expect(cal.separationOk, true)
        @Expect(cal.targetLatencyUs, 80)
        @Expect(cal.scaleDownThresholdUs, 40)
        @Expect(cal.baselineNoChange, true)
        @Expect(cal.overloadTriggers, true)
        @Expect(cal.policy.targetLatencyUs, 80)
        @Expect(cal.policy.triggerRatio, 1.2)

        let scaler = Autoscaler(cal.policy, 2)
        let base = scaler.propose(ScaleInputs(2, 0, 80, memoryUsedBytes: 100, memoryLimitBytes: 1000,
            nowMillis: 1000))
        @Expect(base.action, ScaleAction.NoChange)
        let overload = scaler.propose(ScaleInputs(2, 0, 157, memoryUsedBytes: 100, memoryLimitBytes: 1000,
            nowMillis: 1000))
        @Expect(overload.action, ScaleAction.ScaleOut)
        @Expect(overload.desiredReplicas, 4)
        let low = scaler.propose(ScaleInputs(2, 0, 10, memoryUsedBytes: 100, memoryLimitBytes: 1000,
            nowMillis: 1000))
        @Expect(low.action, ScaleAction.ScaleIn)
        @Expect(low.drainFirst, true)
        @Expect(low.desiredReplicas, 1)
        let saturated = scaler.propose(ScaleInputs(2, 0, 157, memoryUsedBytes: 100,
            memoryLimitBytes: 1000, downstreamCreditAvailable: 0, nowMillis: 1000))
        @Expect(saturated.action, ScaleAction.NoChange)
        @Expect(saturated.blockedBySaturation, true)
    }

    @TestCase
    public func calibrationLowersTargetForSmallGap(): Unit {
        let cal = calibrateLatencyScalePolicy([100, 100, 100], [110, 110, 110])
        @Expect(cal.baselineMedianUs, 100)
        @Expect(cal.overloadMedianUs, 110)
        @Expect(cal.noiseBandUs, 0)
        @Expect(cal.separationOk, true)
        @Expect(cal.targetLatencyUs, 91)
        @Expect(cal.scaleDownThresholdUs, 45)
        @Expect(cal.baselineNoChange, true)
        @Expect(cal.overloadTriggers, true)
    }

    @TestCase
    public func wideOverloadDistributionStillSeparable(): Unit {
        // 过载尾部波动大（MAD 大）但所有过载样本都严格高于基线最大样本：仍可区分
        let cal = calibrateLatencyScalePolicy([99, 100, 101], [500, 2000, 4000])
        @Expect(cal.baselineMedianUs, 100)
        @Expect(cal.overloadMedianUs, 2000)
        @Expect(cal.separationOk, true)
        @Expect(cal.baselineNoChange, true)
        @Expect(cal.overloadTriggers, true)
    }

    @TestCase
    public func noiseBandUnseparableIsReported(): Unit {
        let cal = calibrateLatencyScalePolicy([100, 120, 95, 110], [108, 125, 102, 118])
        @Expect(cal.baselineMedianUs, 105)
        @Expect(cal.overloadMedianUs, 113)
        @Expect(cal.noiseBandUs, 8)
        @Expect(cal.separationOk, false)
        @Expect(cal.baselineNoChange, true)
        // 即便不可区分，策略仍按实测值构造且不虚报分离成立
        @Expect(cal.overloadTriggers, true)
    }

    @TestCase
    public func invalidInputsRejected(): Unit {
        var emptyBaseline = false
        try {
            let _ = calibrateLatencyScalePolicy([], [100])
        } catch (e: OpsException) {
            emptyBaseline = true
        }
        @Expect(emptyBaseline, true)
        var emptyOverload = false
        try {
            let _ = calibrateLatencyScalePolicy([100], [])
        } catch (e: OpsException) {
            emptyOverload = true
        }
        @Expect(emptyOverload, true)
        var nonPositive = false
        try {
            let _ = calibrateLatencyScalePolicy([100, 0], [200])
        } catch (e: OpsException) {
            nonPositive = true
        }
        @Expect(nonPositive, true)
        var badTrigger = false
        try {
            let _ = calibrateLatencyScalePolicy([100], [200], triggerRatio: 1.0)
        } catch (e: OpsException) {
            badTrigger = true
        }
        @Expect(badTrigger, true)
        var badDown = false
        try {
            let _ = calibrateLatencyScalePolicy([100], [200], scaleDownRatio: 1.0)
        } catch (e: OpsException) {
            badDown = true
        }
        @Expect(badDown, true)
        var badReplicas = false
        try {
            let _ = calibrateLatencyScalePolicy([100], [200], minReplicas: 0)
        } catch (e: OpsException) {
            badReplicas = true
        }
        @Expect(badReplicas, true)
    }

    @TestCase
    public func customKnobsPreserved(): Unit {
        let cal = calibrateLatencyScalePolicy([200], [400], minReplicas: 2, maxReplicas: 8,
            targetQueueAgeMs: 250, targetGpuQueue: 4, highMemoryRatio: 0.9, lowMemoryRatio: 0.4,
            triggerRatio: 1.5, scaleDownRatio: 0.4, scaleUpCooldownMs: 3000,
            scaleDownCooldownMs: 9000, maxStep: 1)
        @Expect(cal.baselineMedianUs, 200)
        @Expect(cal.overloadMedianUs, 400)
        @Expect(cal.targetLatencyUs, 200)
        @Expect(cal.scaleDownThresholdUs, 80)
        @Expect(cal.separationOk, true)
        @Expect(cal.baselineNoChange, true)
        @Expect(cal.overloadTriggers, true)
        @Expect(cal.policy.minReplicas, 2)
        @Expect(cal.policy.maxReplicas, 8)
        @Expect(cal.policy.targetQueueAgeMs, 250)
        @Expect(cal.policy.targetGpuQueue, 4)
        @Expect(cal.policy.highMemoryRatio, 0.9)
        @Expect(cal.policy.lowMemoryRatio, 0.4)
        @Expect(cal.policy.triggerRatio, 1.5)
        @Expect(cal.policy.scaleDownRatio, 0.4)
        @Expect(cal.policy.scaleUpCooldownMs, 3000)
        @Expect(cal.policy.scaleDownCooldownMs, 9000)
        @Expect(cal.policy.maxStep, 1)
    }
}
