/*
 * CActor - W17 性能与运营原语测试（计划 docs/plan/20261213.md §7 / 20261212 §10.3）
 *
 * 覆盖：
 *   1. 指标：受控指标族、维度校验（拒绝非法字符）、标签组合上限（无限基数防护）、
 *      租户分桶聚合（导出不含原始 tenant）、直方图、确定性 Prometheus 导出；
 *   2. Trace：错误/慢必采、确定性采样、有界环形容量与丢弃统计、字段脱敏（提示/令牌只留摘要）、
 *      按 traceId 查询单次调用；
 *   3. 健康：组件独立状态与聚合规则（required/optional/degraded）、证书到期三档、JSON 确定性；
 *   4. 伸缩：排队/时延/内存触发扩容、滞回、冷却、最大/最小副本、下游饱和禁止扩容、
 *      缩容要求 drainFirst、commit 统计；
 *   5. 发布清单：确定性文本与摘要、严格解析、逐产物核对（缺失/大小/摘要/多余）。
 */
package cactor_tests.unit.ops

import std.collection.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_foundation.hashing.{sha256, toHex}
import cactor_ops.*

func repeatChar(c: String, n: Int64): String {
    let sb = StringBuilder()
    for (_ in 0..n) {
        sb.append(c)
    }
    sb.toString()
}

@Test
public class OpsMetricsTest {
    @TestCase
    public func boundedCardinalityAndLabelValidation(): Unit {
        let m = OpsMetrics()
        let ok = MetricLabels(region: "cn-east", role: "gateway", mode: "federated", result: "ok")
        m.add(OpsMetric.Connections, ok, delta: 2)
        m.add(OpsMetric.Connections, ok, delta: 3)
        @Expect(m.counterValue(OpsMetric.Connections, ok), 5)
        m.set(OpsMetric.TaskQueueDepth, ok, 7)
        @Expect(m.gaugeValue(OpsMetric.TaskQueueDepth, ok), 7)
        // 维度值只允许字母数字 _ - . 且长度 1..32；runId/actorPath/PeerId/原始 tenant 不能作为标签值
        func badLabel(region: String): Unit {
            var rejected = false
            try {
                let _ = MetricLabels(region: region)
            } catch (e: OpsException) {
                rejected = true
            }
            @Expect(rejected, true)
        }
        badLabel("")
        badLabel(repeatChar("a", 33))
        badLabel("user/42")
        badLabel("run-3bcc|charge")
        badLabel("tenant one")
        badLabel("中文")
        // 指标族是受控集合（名称固定）
        @Expect(OpsMetric.Connections.metricName(), "cactor_connections_total")
        @Expect(OpsMetric.Connections.isContinuous(), false)
        @Expect(OpsMetric.DirectoryLatency.isContinuous(), true)
        @Expect(OpsMetric.RunsStarted != OpsMetric.RunsFailed, true)
        // 非正增量/负观测拒绝
        var badDelta = false
        try {
            m.add(OpsMetric.ToolCalls, ok, delta: 0)
        } catch (e: OpsException) {
            badDelta = true
        }
        @Expect(badDelta, true)
        var badObs = false
        try {
            m.observe(OpsMetric.DirectoryLatency, ok, -1)
        } catch (e: OpsException) {
            badObs = true
        }
        @Expect(badObs, true)
    }

    @TestCase
    public func exportIsDeterministicAndBounded(): Unit {
        let m = OpsMetrics()
        let a = MetricLabels(region: "r1", role: "worker", mode: "managed", result: "ok")
        let b = MetricLabels(region: "r2", role: "worker", mode: "managed", result: "error")
        m.add(OpsMetric.RunsStarted, a, delta: 3)
        m.add(OpsMetric.RunsFailed, b, delta: 1)
        m.observe(OpsMetric.DirectoryLatency, a, 250)
        m.observe(OpsMetric.DirectoryLatency, a, 5000)
        let text1 = m.exportPrometheus()
        let text2 = m.exportPrometheus()
        @Expect(text1, text2)
        @Expect(text1.contains("# TYPE cactor_runs_started_total counter"), true)
        @Expect(text1.contains("cactor_runs_started_total{region=\"r1\",role=\"worker\",mode=\"managed\",result=\"ok\"} 3"), true)
        @Expect(text1.contains("# TYPE cactor_directory_latency_us histogram"), true)
        @Expect(text1.contains("cactor_directory_latency_us_count{region=\"r1\",role=\"worker\",mode=\"managed\",result=\"ok\"} 2"), true)
        // 标签组合上限：超过 4096 种组合被拒绝（防止无限基数）
        var hitLimit = false
        for (i in 0..5000) {
            try {
                let l = MetricLabels(region: "r-${i}", role: "worker", mode: "managed", result: "ok")
                m.add(OpsMetric.RunsStarted, l)
            } catch (e: OpsException) {
                hitLimit = true
                break
            }
        }
        @Expect(hitLimit, true)
        // 租户分桶：超过上限折叠到 overflow，导出不含原始 tenant 字符串
        let buckets = TenantBuckets(maxBuckets: 2)
        let rollup = TenantRollup(buckets)
        rollup.increment("tenant-alpha", "runs_started", delta: 2)
        rollup.increment("tenant-beta", "runs_started")
        rollup.increment("tenant-gamma", "runs_started")
        @Expect(buckets.bucketOf("tenant-alpha"), "t-0")
        @Expect(buckets.bucketOf("tenant-beta"), "t-1")
        @Expect(buckets.bucketOf("tenant-gamma"), "overflow")
        @Expect(rollup.value("tenant-alpha", "runs_started"), 2)
        @Expect(rollup.value("tenant-gamma", "runs_started"), 1)
        let exported = rollup.render()
        @Expect(exported.contains("tenant_bucket=\"t-0\""), true)
        @Expect(exported.contains("tenant_bucket=\"overflow\""), true)
        @Expect(exported.contains("tenant-alpha"), false)
        @Expect(buckets.containsRawTenant(exported), false)
        var badBucket = false
        try {
            rollup.increment("tenant-alpha", "runs_started", delta: 0)
        } catch (e: OpsException) {
            badBucket = true
        }
        @Expect(badBucket, true)
    }
}

@Test
public class TraceSamplerTest {
    @TestCase
    public func samplesErrorsAndSlowCallsWithRedaction(): Unit {
        let sampler = TraceSampler(capacity: 4, slowThresholdUs: 1000)
        let fields = HashMap<String, String>()
        fields["prompt"] = "SECRET PROMPT TEXT"
        fields["token"] = "tok-super-secret"
        fields["args"] = "{\"password\":\"x\"}"
        fields["region"] = "cn-east"
        fields["long"] = repeatChar("a", 300)
        // 错误必采：字段脱敏，提示/令牌变摘要，长值截断
        @Expect(sampler.record("trace-err", "resolve", TraceStage.Resolve, "error", 10,
            fields: fields, nowMillis: 100), true)
        let found = sampler.find("trace-err")
        @Expect(found.size, 1)
        @Expect(found[0].sampledReason, "error")
        @Expect(found[0].fields.get("prompt").getOrThrow().startsWith("sha256:"), true)
        @Expect(found[0].fields.get("prompt").getOrThrow().contains("SECRET PROMPT"), false)
        @Expect(found[0].fields.get("token").getOrThrow().contains("tok-super-secret"), false)
        @Expect(found[0].fields.get("region").getOrThrow(), "cn-east")
        @Expect(found[0].fields.get("long").getOrThrow().size <= 132, true)
        // 慢请求必采
        @Expect(sampler.record("trace-slow", "process", TraceStage.Process, "ok", 2000, nowMillis: 101), true)
        @Expect(sampler.find("trace-slow").size, 1)
        @Expect(sampler.find("trace-slow")[0].sampledReason, "slow")
        @Expect(sampler.retainedErrors(), 1)
        @Expect(sampler.retainedSlow(), 1)
        // 正常请求按确定性采样：同一 ID 结果稳定，且不会全采
        var sampled = 0
        for (i in 0..200) {
            let tid = "trace-${i}"
            let first = sampler.record(tid, "ingress", TraceStage.Ingress, "ok", 10)
            let second = TraceSampler(capacity: 16, slowThresholdUs: 1000).
                record(tid, "ingress", TraceStage.Ingress, "ok", 10)
            @Expect(first, second)
            if (first) {
                sampled++
            }
        }
        @Expect(sampled > 0, true)
        @Expect(sampled < 200, true)
        // 有界容量：超过容量丢弃最旧并累计 dropped
        let small = TraceSampler(capacity: 2, slowThresholdUs: 1000)
        for (i in 0..5) {
            @Expect(small.record("e-${i}", "op", TraceStage.Persist, "error", 1), true)
        }
        @Expect(small.retainedCount(), 2)
        @Expect(small.droppedCount(), 3)
        @Expect(small.find("e-0").size, 0)
        @Expect(small.find("e-4").size, 1)
        @Expect(small.totalSeen(), 5)
        // 参数校验
        var badTrace = false
        try {
            let _ = sampler.record("", "op", TraceStage.Ingress, "ok", 1)
        } catch (e: OpsException) {
            badTrace = true
        }
        @Expect(badTrace, true)
        var badDur = false
        try {
            let _ = sampler.record("t", "op", TraceStage.Ingress, "ok", -1)
        } catch (e: OpsException) {
            badDur = true
        }
        @Expect(badDur, true)
        // 各阶段名称固定可读
        @Expect(TraceStage.ModelOrTool.toString(), "model/tool")
        @Expect(TraceStage.Ingress != TraceStage.Stream, true)
    }
}

@Test
public class HealthRegistryTest {
    @TestCase
    public func componentsAreIndependentAndAggregateExplicitly(): Unit {
        let reg = HealthRegistry()
        reg.markHealthy("transport", 10)
        reg.markHealthy("directory", 10)
        reg.report("object-store", HealthStatus.Unhealthy, "connection refused", 10, required: false)
        let report = reg.overall()
        // 可选组件故障 → 整体 Degraded，其它组件仍可查且各自状态独立
        @Expect(report.overall, HealthStatus.Degraded)
        @Expect(report.component("transport").getOrThrow().status, HealthStatus.Healthy)
        @Expect(report.component("object-store").getOrThrow().status, HealthStatus.Unhealthy)
        @Expect(report.components.size, 3)
        // 关键组件故障 → 整体 Unhealthy
        reg.report("control-plane", HealthStatus.Unhealthy, "quorum lost", 11)
        @Expect(reg.overall().overall, HealthStatus.Unhealthy)
        // 恢复关键组件 → 回到 Degraded（对象存储仍坏）
        reg.markHealthy("control-plane", 12)
        @Expect(reg.overall().overall, HealthStatus.Degraded)
        // 任一 Degraded → 整体至少 Degraded
        reg.markHealthy("object-store", 13)
        @Expect(reg.overall().overall, HealthStatus.Healthy)
        reg.report("directory", HealthStatus.Degraded, "stale summary", 14)
        @Expect(reg.overall().overall, HealthStatus.Degraded)
        // 渲染 JSON：确定性、含所有组件
        let json = reg.overall().renderJson()
        @Expect(json.startsWith("{\"overall\":\"degraded\",\"components\":["), true)
        @Expect(json.contains("\"directory\""), true)
        @Expect(json.contains("\"control-plane\""), true)
        @Expect(json.contains("\"required\":true"), true)
        @Expect(reg.overall().renderJson(), json)
        // 不同组件健康互不覆盖：单独查对象存储仍为它的状态
        reg.markUnhealthy("object-store", "disk full", 20, required: false)
        @Expect(reg.componentHealth("object-store").getOrThrow().detail, "disk full")
        @Expect(reg.componentHealth("directory").getOrThrow().status, HealthStatus.Degraded)
    }

    @TestCase
    public func certificateExpiryGuardReportsThreeStates(): Unit {
        // 在 1000 秒到期，警戒窗口 100 秒
        let guard = CertificateExpiryGuard("tls", "node-a", 1_000_000, warnWindowMillis: 100_000)
        @Expect(guard.evaluate(0).status, HealthStatus.Healthy)
        @Expect(guard.evaluate(899_999).status, HealthStatus.Healthy)
        // 剩余 50 秒：Degraded（警戒）
        @Expect(guard.evaluate(950_000).status, HealthStatus.Degraded)
        // 到期：Unhealthy
        @Expect(guard.evaluate(1_000_000).status, HealthStatus.Unhealthy)
        @Expect(guard.evaluate(1_500_000).status, HealthStatus.Unhealthy)
        // 写入注册表：证书到期让整体 Degraded/Unhealthy
        let reg = HealthRegistry()
        guard.reportInto(reg, 950_000)
        @Expect(reg.overall().overall, HealthStatus.Degraded)
        guard.reportInto(reg, 1_000_000)
        @Expect(reg.overall().overall, HealthStatus.Unhealthy)
        var bad = false
        try {
            let _ = CertificateExpiryGuard("", "s", 1)
        } catch (e: OpsException) {
            bad = true
        }
        @Expect(bad, true)
    }
}

@Test
public class AutoscalerTest {
    private func input(replicas: Int64, queueMs!: Int64 = 0, latencyUs!: Int64 = 0, memUsed!: Int64 = 0,
        memLimit!: Int64 = 1000, credit!: Int64 = 10, gpuQueue!: Int64 = 0, now!: Int64 = 0): ScaleInputs {
        ScaleInputs(replicas, queueMs, latencyUs, memoryUsedBytes: memUsed, memoryLimitBytes: memLimit,
            downstreamCreditAvailable: credit, gpuQueueDepth: gpuQueue, nowMillis: now)
    }

    @TestCase
    public func scalesOutWithCooldownAndSaturationBlock(): Unit {
        let policy = ScalePolicy(minReplicas: 1, maxReplicas: 5, targetQueueAgeMs: 100, targetLatencyUs: 1000,
            scaleUpCooldownMs: 1000, scaleDownCooldownMs: 2000, maxStep: 2)
        let scaler = Autoscaler(policy, 1)
        // 负载正常：不动作
        @Expect(scaler.propose(input(1, queueMs: 20, latencyUs: 100, now: 0)).action, ScaleAction.NoChange)
        // 排队年龄超阈值（ratio 1.5 ≥ 1.2）→ 扩 2（受 maxStep 限制）
        let d1 = scaler.propose(input(1, queueMs: 150, now: 100))
        @Expect(d1.action, ScaleAction.ScaleOut)
        @Expect(d1.desiredReplicas, 3)
        scaler.commit(d1, 100)
        @Expect(scaler.replicas(), 3)
        // 冷却期内：不再扩
        let d2 = scaler.propose(input(3, queueMs: 500, now: 300))
        @Expect(d2.action, ScaleAction.NoChange)
        @Expect(d2.reason.contains("冷却"), true)
        // 冷却结束：继续扩但不超过 maxReplicas=5
        let d3 = scaler.propose(input(3, latencyUs: 2000, now: 2000))
        @Expect(d3.action, ScaleAction.ScaleOut)
        @Expect(d3.desiredReplicas, 5)
        scaler.commit(d3, 2000)
        @Expect(scaler.replicas(), 5)
        // 已达最大：不再扩
        let d4 = scaler.propose(input(5, queueMs: 999, now: 4000))
        @Expect(d4.action, ScaleAction.NoChange)
        @Expect(d4.reason.contains("最大"), true)
        // 下游信用耗尽：即使过载也禁止扩容（先限流），并标记 blockedBySaturation
        let policy2 = ScalePolicy(minReplicas: 1, maxReplicas: 10, targetQueueAgeMs: 100, targetLatencyUs: 1000,
            scaleUpCooldownMs: 0)
        let scaler2 = Autoscaler(policy2, 2)
        let blocked = scaler2.propose(input(2, queueMs: 500, credit: 0, now: 10))
        @Expect(blocked.action, ScaleAction.NoChange)
        @Expect(blocked.blockedBySaturation, true)
        @Expect(blocked.reason.contains("信用"), true)
        @Expect(scaler2.stats()[3], 1) // blocked 计数
        // GPU 队列超目标也触发扩容（信用恢复后）
        let gpu = scaler2.propose(input(2, gpuQueue: 5, credit: 5, now: 20))
        @Expect(gpu.action, ScaleAction.ScaleOut)
        // 内存高水位触发扩容
        let mem = scaler2.propose(input(2, memUsed: 900, memLimit: 1000, now: 30))
        @Expect(mem.action, ScaleAction.ScaleOut)
    }

    @TestCase
    public func scaleInRequiresLowLoadCooldownAndDrainFlag(): Unit {
        let policy = ScalePolicy(minReplicas: 1, maxReplicas: 8, targetQueueAgeMs: 100, targetLatencyUs: 1000,
            highMemoryRatio: 0.85, lowMemoryRatio: 0.5, scaleDownRatio: 0.5, triggerRatio: 1.2,
            scaleUpCooldownMs: 100, scaleDownCooldownMs: 1000, maxStep: 2)
        let scaler = Autoscaler(policy, 6)
        // 低负载（ratio 0.2 < 0.5）且内存低于低水位 → 缩 2，标注 drainFirst
        let d1 = scaler.propose(input(6, queueMs: 20, latencyUs: 100, memUsed: 200, memLimit: 1000, now: 100))
        @Expect(d1.action, ScaleAction.ScaleIn)
        @Expect(d1.desiredReplicas, 4)
        @Expect(d1.drainFirst, true)
        scaler.commit(d1, 100)
        @Expect(scaler.replicas(), 4)
        // 缩容冷却期内不缩
        let d2 = scaler.propose(input(4, queueMs: 10, latencyUs: 10, memUsed: 100, memLimit: 1000, now: 500))
        @Expect(d2.action, ScaleAction.NoChange)
        @Expect(d2.reason.contains("缩容冷却"), true)
        // 滞回区间（ratio 0.8 既不扩也不缩）
        let d3 = scaler.propose(input(4, queueMs: 80, memUsed: 100, memLimit: 1000, now: 5000))
        @Expect(d3.action, ScaleAction.NoChange)
        @Expect(d3.reason.contains("滞回"), true)
        // 内存高于低水位（0.6）时即使排队低也不缩
        let d4 = scaler.propose(input(4, queueMs: 10, memUsed: 600, memLimit: 1000, now: 5000))
        @Expect(d4.action, ScaleAction.NoChange)
        // 冷却结束且最低到 1：6→4→2→1（单步不超过 maxStep 且不低于 minReplicas）
        let d5 = scaler.propose(input(4, queueMs: 10, memUsed: 100, memLimit: 1000, now: 5000))
        @Expect(d5.action, ScaleAction.ScaleIn)
        @Expect(d5.desiredReplicas, 2)
        scaler.commit(d5, 5000)
        let d6 = scaler.propose(input(2, queueMs: 10, memUsed: 100, memLimit: 1000, now: 10000))
        @Expect(d6.desiredReplicas, 1)
        scaler.commit(d6, 10000)
        // 已达最小：不缩
        let d7 = scaler.propose(input(1, queueMs: 0, memUsed: 10, memLimit: 1000, now: 20000))
        @Expect(d7.action, ScaleAction.NoChange)
        @Expect(d7.reason.contains("最小"), true)
        @Expect(scaler.stats()[2], 3) // scaleDowns: 6→4→2→1
        // 非法决策/输入拒绝
        var badCommit = false
        try {
            scaler.commit(ScaleDecision(ScaleAction.ScaleOut, 99, "bad"), 20000)
        } catch (e: OpsException) {
            badCommit = true
        }
        @Expect(badCommit, true)
        var badPolicy = false
        try {
            let _ = ScalePolicy(minReplicas: 3, maxReplicas: 2)
        } catch (e: OpsException) {
            badPolicy = true
        }
        @Expect(badPolicy, true)
        var badInput = false
        try {
            let _ = ScaleInputs(1, 0, 0, memoryUsedBytes: 2000, memoryLimitBytes: 1000)
        } catch (e: OpsException) {
            badInput = true
        }
        @Expect(badInput, true)
    }
}

@Test
public class ReleaseManifestTest {
    @TestCase
    public func manifestCanonicalDigestAndVerify(): Unit {
        let bin = "cactor".toArray()
        let docs = "docs".toArray()
        let artifacts = [
            ReleaseArtifact("cactor", "binary", Int64(bin.size), toHex(sha256(bin))),
            ReleaseArtifact("docs.tar", "docs", Int64(docs.size), toHex(sha256(docs)))
        ]
        let manifest = ReleaseManifest("1.3.0", "abc1234", "2026-12-15T10:00:00Z", "darwin-arm64", "cjc 1.2.0",
            artifacts)
        let text = manifest.canonicalText()
        @Expect(text.contains("version=1.3.0"), true)
        @Expect(text.contains("artifact=cactor|binary|${bin.size}|${toHex(sha256(bin))}"), true)
        @Expect(manifest.digest(), toHex(sha256(text.toArray())))
        @Expect(manifest.digest().size, 64)
        // 解析往返：文本、摘要一致
        let parsed = ReleaseManifest.parse(text)
        @Expect(parsed.version, "1.3.0")
        @Expect(parsed.artifacts.size, 2)
        @Expect(parsed.canonicalText(), text)
        @Expect(parsed.digest(), manifest.digest())
        // 产物顺序无关：逆序构造摘要一致
        let reversed = ReleaseManifest("1.3.0", "abc1234", "2026-12-15T10:00:00Z", "darwin-arm64", "cjc 1.2.0",
            [artifacts[1], artifacts[0]])
        @Expect(reversed.digest(), manifest.digest())
        // 核对：一致时无问题
        @Expect(manifest.verify(artifacts).size, 0)
        // 核对：缺失、大小不符、摘要不符、多余产物都能指出
        let tampered = [
            ReleaseArtifact("cactor", "binary", Int64(bin.size), toHex(sha256("tampered".toArray()))),
            ReleaseArtifact("extra.bin", "extra", 1, toHex(sha256([1u8])))
        ]
        let problems = manifest.verify(tampered)
        var hasMissing = false
        var hasDigest = false
        var hasExtra = false
        for (p in problems) {
            if (p.contains("缺少产物 docs.tar")) { hasMissing = true }
            if (p.contains("摘要不符")) { hasDigest = true }
            if (p.contains("多余产物 extra.bin")) { hasExtra = true }
        }
        @Expect(hasMissing, true)
        @Expect(hasDigest, true)
        @Expect(hasExtra, true)
        // 严格解析/构造校验
        func badText(t: String): Unit {
            var rejected = false
            try {
                let _ = ReleaseManifest.parse(t)
            } catch (e: OpsException) {
                rejected = true
            }
            @Expect(rejected, true)
        }
        badText("version=1.0\n")
        badText("manifest=2\nversion=1\ncommit=c\nbuildTime=t\nplatform=p\ncompiler=x\n")
        badText("manifest=1\nversion=1\ncommit=c\nbuildTime=t\nplatform=p\ncompiler=x\nartifact=a|b|notnum|${toHex(sha256(bin))}\n")
        badText("manifest=1\nversion=1\ncommit=c\nbuildTime=t\nplatform=p\ncompiler=x\nunknown=1\n")
        badText("manifest=1\nversion=1\ncommit=c\nbuildTime=t\nplatform=p\ncompiler=x\n")
        func badBuild(build: () -> Unit): Unit {
            var rejected = false
            try {
                build()
            } catch (e: OpsException) {
                rejected = true
            }
            @Expect(rejected, true)
        }
        badBuild({ => let _ = ReleaseArtifact("a/b", "binary", 1, toHex(sha256(bin))) })
        badBuild({ => let _ = ReleaseArtifact("a", "binary", -1, toHex(sha256(bin))) })
        badBuild({ => let _ = ReleaseArtifact("a", "binary", 1, "short") })
        badBuild({ => let _ = ReleaseManifest("1", "c", "t", "p", "x", []) })
        badBuild({ => let _ = ReleaseManifest("1", "c", "t", "p", "x", [artifacts[0], ReleaseArtifact(
            "cactor", "binary", 1, toHex(sha256(bin)))]) })
    }
}
