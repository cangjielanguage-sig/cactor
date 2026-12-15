/*
 * CActor - W17 本地预热/排空控制器与指标-trace 关联测试（计划 20261212 §10.1 / §10.3）
 *
 * 验证：
 *   - ScalingController：Warming 副本不接流量，只有 Active 接激活；扩容必须全部预热完成；
 *     预热失败可丢弃且不留 Warming 残留；缩容选择在途最少副本进入 Draining 并**全局拒绝新激活**；
 *     在途未归零时排空超时保持 Draining，归零后完成移除并提交 Autoscaler；
 *     背压/限流信号与 Autoscaler 一致；
 *   - OpsRecorder/TraceContext：一次调用同时写受控指标（固定四维）、租户有界桶与脱敏 trace 样本；
 *     导出不泄漏原始 tenant 与 traceId；错误/慢必采、按 traceId 查询、字段脱敏、跨信任域必须重新校验。
 */
package cactor_tests.unit.ops

import std.collection.*
import std.sync.*
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_ops.*

/** 可阻塞的任务闸门：让测试精确控制副本在途任务何时完成 */
class Gate {
    let lock = Mutex()
    let cond: Condition
    var released = false

    init() {
        this.cond = synchronized(lock) { lock.condition() }
    }

    func wait(): Unit {
        synchronized(lock) {
            while (!released) {
                cond.wait()
            }
        }
    }

    func release(): Unit {
        synchronized(lock) {
            released = true
            cond.notifyAll()
        }
    }
}

@Test
public class ScalingControllerTest {
    private func policy(): ScalePolicy {
        ScalePolicy(minReplicas: 1, maxReplicas: 5, targetQueueAgeMs: 100, targetLatencyUs: 1000,
            scaleUpCooldownMs: 1000, scaleDownCooldownMs: 2000, maxStep: 2)
    }

    @TestCase
    public func warmingReplicasDoNotTakeTrafficUntilActivated(): Unit {
        let c = ScalingController(policy(), 1, clock: { => 1000 })
        @Expect(c.activeCount(), 0)
        @Expect(c.warmingCount(), 1)
        // 初始 Warming 副本不接新激活
        var noActive = false
        try {
            let _ = c.submit({ => () })
        } catch (e: NoActiveReplicaException) {
            noActive = true
        }
        @Expect(noActive, true)
        // 扩容创建 Warming 副本，但尚未接流量
        let created = c.beginScaleOut(3)
        @Expect(created.size, 2)
        @Expect(c.warmingCount(), 3)
        @Expect(c.activeCount(), 0)
        // 存在 Warming 残留时不能完成扩容（先预热再切路由）
        var pending = false
        try {
            c.completeScaleOut()
        } catch (e: WarmupPendingException) {
            pending = true
        }
        @Expect(pending, true)
        // 激活一个副本：流量只进该 Active
        let stateBefore = c.snapshot()
        let firstWarming = stateBefore[0]
        @Expect(firstWarming.state, ReplicaState.Warming)
        c.activateReplica(firstWarming.id)
        @Expect(c.activeCount(), 1)
        let gate = Gate()
        let chosen = c.submit({ => gate.wait() })
        @Expect(chosen, firstWarming.id)
        gate.release()
        @Expect(c.awaitIdle(2000), true)
        // 丢弃预热失败副本，再激活其余
        let all = c.snapshot()
        var discarded = 0
        for (s in all) {
            if (s.state == ReplicaState.Warming) {
                if (discarded == 0) {
                    c.discardWarming(s.id, "warmup timeout")
                    discarded++
                } else {
                    c.activateReplica(s.id)
                }
            }
        }
        @Expect(c.warmingCount(), 0)
        @Expect(c.activeCount(), 2)
        c.completeScaleOut(nowMillis: 2000)
        @Expect(c.stats()[3], 1) // warmFailures
        @Expect(c.stats()[4], 1) // scaleUp 统计
        let _ = all
        // 激活/丢弃状态前置校验
        var badActivate = false
        try {
            c.activateReplica(all[0].id) // 已 Active
        } catch (e: OpsException) {
            badActivate = true
        }
        @Expect(badActivate, true)
        var badDiscard = false
        try {
            c.discardWarming(firstWarming.id, "late")
        } catch (e: OpsException) {
            badDiscard = true
        }
        @Expect(badDiscard, true)
        var badUnknown = false
        try {
            c.activateReplica("ghost")
        } catch (e: OpsException) {
            badUnknown = true
        }
        @Expect(badUnknown, true)
    }

    @TestCase
    public func scaleInDrainsAndRejectsNewActivations(): Unit {
        let c = ScalingController(policy(), 3, clock: { => 1000 })
        for (s in c.snapshot()) {
            c.activateReplica(s.id)
        }
        @Expect(c.activeCount(), 3)
        // 路由均衡：3 个副本分到不同任务（在途最少优先，相等按 id）
        let gates = [Gate(), Gate(), Gate()]
        let r0 = c.submit({ => gates[0].wait() })
        let r1 = c.submit({ => gates[1].wait() })
        let r2 = c.submit({ => gates[2].wait() })
        @Expect([r0, r1, r2].size, 3)
        @Expect(r0 == r1, false)
        @Expect(r1 == r2, false)
        // 全部释放前选择在途数最少的副本缩容；这里三个都在途=1，按 id 最小排序
        let draining = c.beginScaleIn(1)
        @Expect(draining.size, 1)
        @Expect(c.isDraining(), true)
        // 缩容排空中拒绝所有新激活
        var rejected = false
        try {
            let _ = c.submit({ => () })
        } catch (e: DrainingException) {
            rejected = true
        }
        @Expect(rejected, true)
        // 排空事务进行中不能同时扩容或再开缩容
        var noScaleOut = false
        try {
            let _ = c.beginScaleOut(4)
        } catch (e: DrainingException) {
            noScaleOut = true
        }
        @Expect(noScaleOut, true)
        var noSecond = false
        try {
            let _ = c.beginScaleIn(1)
        } catch (e: DrainingException) {
            noSecond = true
        }
        @Expect(noSecond, true)
        // 被缩副本仍有在途任务：立即完成缩容必须超时并保持 Draining
        var timeout = false
        try {
            let _ = c.completeScaleIn()
        } catch (e: DrainTimeoutException) {
            timeout = true
        }
        @Expect(timeout, true)
        @Expect(c.isDraining(), true)
        @Expect(c.drainingCount(), 1)
        // 若有在途任务在该副本上则等待释放；释放全部后完成缩容
        gates[0].release()
        gates[1].release()
        gates[2].release()
        @Expect(c.awaitIdle(3000), true)
        let removed = c.completeScaleIn(timeoutMs: 2000, nowMillis: 4000)
        @Expect(removed.size, 1)
        @Expect(c.isDraining(), false)
        @Expect(c.drainingCount(), 0)
        @Expect(c.activeCount(), 2)
        @Expect(c.stats()[5], 1) // scaleDown 统计
        // 缩容后恢复正常激活
        let g2 = Gate()
        let routed = c.submit({ => g2.wait() })
        @Expect(routed.isEmpty(), false)
        g2.release()
        @Expect(c.awaitIdle(2000), true)
        // 低优先级/最少在途选择：路由会把新任务放到空闲副本
        let s = c.stats()
        @Expect(s[1], 4) // totalCompleted（3 个门 + 1 个后续）
    }

    @TestCase
    public func validatesInputsAndExposesThrottleAndProposal(): Unit {
        let c = ScalingController(policy(), 1, clock: { => 0 })
        c.activateReplica("replica-0")
        // 无在途时缩容到最小副本：已达最小拒绝
        var minReached = false
        try {
            let _ = c.beginScaleIn(1)
        } catch (e: OpsException) {
            minReached = true
        }
        @Expect(minReached, true)
        // 目标不高于当前：拒绝
        var noop = false
        try {
            let _ = c.beginScaleOut(1)
        } catch (e: OpsException) {
            noop = true
        }
        @Expect(noop, true)
        // 超上限拒绝
        var over = false
        try {
            let _ = c.beginScaleOut(99)
        } catch (e: OpsException) {
            over = true
        }
        @Expect(over, true)
        // 缩容计数非正拒绝与无事务完成拒绝
        var notPositive = false
        try {
            let _ = c.beginScaleIn(0)
        } catch (e: OpsException) {
            notPositive = true
        }
        @Expect(notPositive, true)
        var noTxn = false
        try {
            let _ = c.completeScaleIn()
        } catch (e: OpsException) {
            noTxn = true
        }
        @Expect(noTxn, true)
        // 初始副本范围校验
        var badInit = false
        try {
            let _ = ScalingController(policy(), 0)
        } catch (e: OpsException) {
            badInit = true
        }
        @Expect(badInit, true)
        // 下游信用耗尽：throttle=true 且 Autoscaler 拒绝扩容
        let lowCredit = ScaleInputs(1, 500, 5000, downstreamCreditAvailable: 0, nowMillis: 10)
        @Expect(c.shouldThrottle(lowCredit), true)
        let decision = c.propose(lowCredit)
        @Expect(decision.action, ScaleAction.NoChange)
        @Expect(decision.blockedBySaturation, true)
        let healthy = ScaleInputs(1, 10, 10, downstreamCreditAvailable: 5, nowMillis: 10)
        @Expect(c.shouldThrottle(healthy), false)
    }
}

@Test
public class OpsRecorderTest {
    @TestCase
    public func associatesMetricsTenantBucketsAndRedactedTraces(): Unit {
        let recorder = OpsRecorder(capacity: 64, slowThresholdUs: 1000, maxTenantBuckets: 2)
        let labels = MetricLabels(region: "cn-east", role: "worker", mode: "federated", result: "ok")
        let ctx = TraceContext("trace-a", "tenant-alpha", "region-a")
        // 错误调用：必采、字段脱敏；指标计数 + 租户桶计数（含 errors）
        let fields = HashMap<String, String>()
        fields["prompt"] = "SECRET PROMPT TEXT"
        fields["token"] = "tok-secret"
        fields["args"] = "{\"password\":\"p\"}"
        fields["stage.note"] = "keep-me"
        @Expect(recorder.recordContext(ctx, OpsMetric.ModelCalls, labels, TraceStage.ModelOrTool,
            "model.complete", "error", 50, fields: fields, nowMillis: 100), true)
        // 慢调用：必采
        @Expect(recorder.recordCall("trace-a", "tenant-alpha", OpsMetric.ToolCalls, labels,
            TraceStage.ModelOrTool, "tool.call", "ok", 5000, nowMillis: 110), true)
        // 正常快调用：按确定性采样（不保证保留）；指标与租户计数仍计入
        let kept = recorder.recordCall("trace-quick", "tenant-alpha", OpsMetric.RunsStarted, labels,
            TraceStage.Ingress, "run.create", "ok", 5, nowMillis: 120)
        @Expect(recorder.metricsValue().counterValue(OpsMetric.ModelCalls, labels), 1)
        @Expect(recorder.metricsValue().counterValue(OpsMetric.ToolCalls, labels), 1)
        @Expect(recorder.metricsValue().counterValue(OpsMetric.RunsStarted, labels), 1)
        @Expect(recorder.metricsValue().counterValue(OpsMetric.RunsCompleted, labels), 0)
        @Expect(recorder.rollupValue().value("tenant-alpha", "calls"), 3)
        @Expect(recorder.rollupValue().value("tenant-alpha", "errors"), 1)
        // 按关联 ID 查询单次调用：同一 traceId 两阶段均可见，且敏感字段被脱敏
        let trace = recorder.lookup("trace-a")
        @Expect(trace.size, 2)
        @Expect(trace[0].stage, TraceStage.ModelOrTool)
        @Expect(trace[0].sampledReason, "error")
        @Expect(trace[0].fields.get("prompt").getOrThrow().startsWith("sha256:"), true)
        @Expect(trace[0].fields.get("prompt").getOrThrow().contains("SECRET"), false)
        @Expect(trace[0].fields.get("token").getOrThrow().contains("tok-secret"), false)
        @Expect(trace[0].fields.get("args").getOrThrow().startsWith("sha256:"), true)
        @Expect(trace[0].fields.get("stage.note").getOrThrow(), "keep-me")
        @Expect(trace[1].sampledReason, "slow")
        @Expect(trace[1].durationUs, 5000)
        // 导出文本：含指标与租户桶标签，不含原始 tenant 与 traceId
        let exported = recorder.exportText()
        @Expect(exported.contains("cactor_model_calls_total"), true)
        @Expect(exported.contains("cactor_tenant_calls{tenant_bucket=\"t-0\"} 3"), true)
        @Expect(exported.contains("cactor_tenant_errors{tenant_bucket=\"t-0\"} 1"), true)
        @Expect(exported.contains("tenant-alpha"), false)
        @Expect(exported.contains("trace-a"), false)
        @Expect(recorder.tenantBuckets().containsRawTenant(exported), false)
        // 第三个租户折叠到 overflow
        let _ = recorder.recordCall("trace-b", "tenant-beta", OpsMetric.RunsCompleted, labels,
            TraceStage.Process, "run.complete", "ok", 10, nowMillis: 130)
        let _ = recorder.recordCall("trace-c", "tenant-gamma", OpsMetric.RunsCompleted, labels,
            TraceStage.Process, "run.complete", "ok", 10, nowMillis: 131)
        let exported2 = recorder.exportText()
        @Expect(exported2.contains("tenant_bucket=\"overflow\""), true)
        @Expect(exported2.contains("tenant-gamma"), false)
        @Expect(recorder.tenantBuckets().bucketCount(), 2)
        // 参数校验与维度拒绝
        var badTrace = false
        try {
            let _ = recorder.recordCall("", "tenant-alpha", OpsMetric.ModelCalls, labels, TraceStage.Ingress,
                "op", "ok", 1)
        } catch (e: OpsException) {
            badTrace = true
        }
        @Expect(badTrace, true)
        var badTenant = false
        try {
            let _ = recorder.recordCall("t", "", OpsMetric.ModelCalls, labels, TraceStage.Ingress, "op", "ok", 1)
        } catch (e: OpsException) {
            badTenant = true
        }
        @Expect(badTenant, true)
        var badDuration = false
        try {
            let _ = recorder.recordCall("t", "tenant-alpha", OpsMetric.ModelCalls, labels, TraceStage.Ingress,
                "op", "ok", -1)
        } catch (e: OpsException) {
            badDuration = true
        }
        @Expect(badDuration, true)
        var badLabel = false
        try {
            let _ = recorder.recordCall("t", "tenant-alpha", OpsMetric.ModelCalls,
                MetricLabels(region: "run/123"), TraceStage.Ingress, "op", "ok", 1)
        } catch (e: OpsException) {
            badLabel = true
        }
        @Expect(badLabel, true)
    }

    @TestCase
    public func crossTrustDomainHopRequiresRevalidation(): Unit {
        let ctx = TraceContext("trace-1", "tenant-a", "region-a")
        @Expect(ctx.trustDomain(), "region-a")
        @Expect(ctx.revalidationCount(), 0)
        // 同域跳转无需重新校验
        ctx.hop("region-a", false)
        @Expect(ctx.hopCount(), 1)
        @Expect(ctx.revalidationCount(), 0)
        // 跨域未校验：拒绝且不改变域
        var rejected = false
        try {
            ctx.hop("region-b", false)
        } catch (e: CrossTrustDomainException) {
            rejected = true
        }
        @Expect(rejected, true)
        @Expect(ctx.trustDomain(), "region-a")
        // 跨域显式重新校验：通过并计数
        ctx.hop("region-b", true)
        @Expect(ctx.trustDomain(), "region-b")
        @Expect(ctx.revalidationCount(), 1)
        @Expect(ctx.hopCount(), 2)
        // 子上下文继承 traceId/tenant 与当前域
        let child = ctx.childForDomain("region-c")
        @Expect(child.traceId, "trace-1")
        @Expect(child.tenant, "tenant-a")
        @Expect(child.trustDomain(), "region-b")
        // 非法输入
        var badTrace = false
        try {
            let _ = TraceContext("", "t", "d")
        } catch (e: OpsException) {
            badTrace = true
        }
        @Expect(badTrace, true)
        var badDomain = false
        try {
            let _ = TraceContext("t", "t", "")
        } catch (e: OpsException) {
            badDomain = true
        }
        @Expect(badDomain, true)
        var badHop = false
        try {
            ctx.hop("", true)
        } catch (e: OpsException) {
            badHop = true
        }
        @Expect(badHop, true)
    }
}
