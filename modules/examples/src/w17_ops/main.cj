/*
 * CActor - W17 运营原语自检（计划 20261213 §7）
 *
 * 演示有界基数指标、租户分桶、脱敏 Trace 采样、健康检查与伸缩信号、发布清单核对。
 * 无云服务、无外部 tracing 后端、无网络。通过打印「w17_ops：通过」并退出 0。
 */
package cactor_examples.w17_ops

import std.collection.*
import std.convert.*
import cactor_foundation.hashing.{sha256, toHex}
import cactor_ops.*

func check<T>(actual: T, expected: T): Unit where T <: Equatable<T> & ToString {
    if (actual != expected) {
        throw Exception("自检失败：期望 ${expected}，实际 ${actual}")
    }
}

func parseSampleCsv(text: String): Array<Int64> {
    let out = ArrayList<Int64>()
    for (p in text.split(",")) {
        let t = p.trimAscii()
        if (!t.isEmpty()) {
            out.add(Int64.parse(t))
        }
    }
    out.toArray()
}

/** `w17_ops calibrate <triggerRatio> <scaleDownRatio> <baselineCsv> <overloadCsv>`：
 *  用调用方注入的真实 p99 样本校准伸缩阈值，并打印实际 Autoscaler 决策供工具断言。
 */
func runCalibration(args: Array<String>): Int64 {
    if (args.size < 5) {
        eprintln("用法: w17_ops calibrate <triggerRatio> <scaleDownRatio> <baselineCsv> <overloadCsv>")
        return 2
    }
    let triggerRatio = Float64.parse(args[1].trimAscii())
    let scaleDownRatio = Float64.parse(args[2].trimAscii())
    let baseline = parseSampleCsv(args[3])
    let overload = parseSampleCsv(args[4])
    let cal = calibrateLatencyScalePolicy(baseline, overload, triggerRatio: triggerRatio,
        scaleDownRatio: scaleDownRatio)
    let scaler = Autoscaler(cal.policy, 2)
    let base = scaler.propose(ScaleInputs(2, 0, cal.baselineMedianUs, memoryUsedBytes: 100,
        memoryLimitBytes: 1000, nowMillis: 1000))
    let over = scaler.propose(ScaleInputs(2, 0, cal.overloadMedianUs, memoryUsedBytes: 100,
        memoryLimitBytes: 1000, nowMillis: 1000))
    let lowLatency = max(1, cal.scaleDownThresholdUs / 2)
    let low = scaler.propose(ScaleInputs(2, 0, lowLatency, memoryUsedBytes: 100,
        memoryLimitBytes: 1000, nowMillis: 1000))
    let sat = scaler.propose(ScaleInputs(2, 0, cal.overloadMedianUs, memoryUsedBytes: 100,
        memoryLimitBytes: 1000, downstreamCreditAvailable: 0, nowMillis: 1000))
    println("CALIBRATE baselineMedian=${cal.baselineMedianUs} overloadMedian=${cal.overloadMedianUs} " +
        "noiseBand=${cal.noiseBandUs} overloadRatio=${cal.overloadRatio} separationOk=${cal.separationOk} " +
        "targetLatency=${cal.targetLatencyUs} scaleDownThreshold=${cal.scaleDownThresholdUs} " +
        "baselineNoChange=${base.action == ScaleAction.NoChange} " +
        "overloadScaleOut=${over.action == ScaleAction.ScaleOut} " +
        "overloadDesired=${over.desiredReplicas} " +
        "lowScaleIn=${low.action == ScaleAction.ScaleIn && low.drainFirst} " +
        "saturatedBlocked=${sat.action == ScaleAction.NoChange && sat.blockedBySaturation}")
    0
}

main(args: Array<String>): Int64 {
    if (args.size >= 1 && args[0] == "calibrate") {
        return runCalibration(args)
    }
    // 1) 有界基数指标 + 租户分桶
    let metrics = OpsMetrics()
    let labels = MetricLabels(region: "cn-east", role: "gateway", mode: "federated", result: "ok")
    metrics.add(OpsMetric.RunsStarted, labels, delta: 2)
    metrics.add(OpsMetric.RunsCompleted, labels, delta: 1)
    metrics.observe(OpsMetric.DirectoryLatency, labels, 420)
    let exported = metrics.exportPrometheus()
    check(exported.contains("cactor_runs_started_total"), true)
    check(metrics.counterValue(OpsMetric.RunsStarted, labels), 2)
    let buckets = TenantBuckets(maxBuckets: 2)
    let rollup = TenantRollup(buckets)
    rollup.increment("tenant-alpha", "runs_started", delta: 3)
    rollup.increment("tenant-beta", "runs_started")
    rollup.increment("tenant-gamma", "runs_started")
    let tenantText = rollup.render()
    check(buckets.containsRawTenant(tenantText), false)
    check(tenantText.contains("tenant_bucket=\"overflow\""), true)
    println("METRICS combos=${metrics.labelCombinationCount()} exportBytes=${exported.size} tenantNoLeak=${!buckets.containsRawTenant(tenantText)}")

    // 2) Trace 采样与脱敏
    let sampler = TraceSampler(capacity: 8, slowThresholdUs: 1000)
    let fields = HashMap<String, String>()
    fields["prompt"] = "SECRET PROMPT"
    fields["token"] = "secret-token"
    fields["region"] = "cn-east"
    check(sampler.record("trace-1", "resolve", TraceStage.Resolve, "error", 12, fields: fields), true)
    check(sampler.record("trace-1", "stream", TraceStage.Stream, "ok", 5000), true)
    let found = sampler.find("trace-1")
    check(found.size, 2)
    check(found[0].fields.get("prompt").getOrThrow().contains("SECRET"), false)
    check(found[0].fields.get("prompt").getOrThrow().startsWith("sha256:"), true)
    println("TRACE entries=${found.size} reasons=${found[0].sampledReason}/${found[1].sampledReason} promptRedacted=true")

    // 3) 健康检查
    let health = HealthRegistry()
    health.markHealthy("transport", 10)
    health.report("object-store", HealthStatus.Unhealthy, "connection refused", 10, required: false)
    check(health.overall().overall, HealthStatus.Degraded)
    let guard = CertificateExpiryGuard("tls", "node-a", 1_000_000, warnWindowMillis: 100_000)
    guard.reportInto(health, 950_000)
    check(health.componentHealth("tls").getOrThrow().status, HealthStatus.Degraded)
    let json = health.overall().renderJson()
    check(json.contains("\"overall\":\"degraded\""), true)
    println("HEALTH overall=${health.overall().overall.toString()} tls=${health.componentHealth("tls").getOrThrow().status.toString()} jsonBytes=${json.size}")

    // 4) 伸缩信号
    let policy = ScalePolicy(minReplicas: 1, maxReplicas: 5, targetQueueAgeMs: 100, targetLatencyUs: 1000,
        scaleUpCooldownMs: 1000, scaleDownCooldownMs: 2000, maxStep: 2)
    let scaler = Autoscaler(policy, 1)
    let out = scaler.propose(ScaleInputs(1, 150, 10, nowMillis: 100))
    check(out.action, ScaleAction.ScaleOut)
    check(out.desiredReplicas, 3)
    scaler.commit(out, 100)
    let blocked = scaler.propose(ScaleInputs(3, 500, 10, downstreamCreditAvailable: 0, nowMillis: 5000))
    check(blocked.blockedBySaturation, true)
    check(blocked.action, ScaleAction.NoChange)
    let down = scaler.propose(ScaleInputs(3, 10, 10, memoryUsedBytes: 100, memoryLimitBytes: 1000, nowMillis: 5000))
    check(down.action, ScaleAction.ScaleIn)
    check(down.drainFirst, true)
    println("SCALE out=${out.desiredReplicas} saturatedBlocked=${blocked.blockedBySaturation} down=${down.desiredReplicas} drainFirst=${down.drainFirst}")
    // 4b) 本地副本预热与排空控制器
    let ctrl = ScalingController(policy, 1, clock: { => 1000 })
    var blockedWarming = false
    try {
        let _ = ctrl.submit({ => () })
    } catch (e: NoActiveReplicaException) {
        blockedWarming = true
    }
    ctrl.activateReplica("replica-0")
    let created = ctrl.beginScaleOut(3)
    var warmingPending = false
    try {
        ctrl.completeScaleOut()
    } catch (e: WarmupPendingException) {
        warmingPending = true
    }
    for (id in created) {
        ctrl.activateReplica(id)
    }
    ctrl.completeScaleOut(nowMillis: 2000)
    let chosen = ctrl.submit({ => () })
    check(ctrl.awaitIdle(2000), true)
    let draining = ctrl.beginScaleIn(1)
    check(ctrl.awaitIdle(2000), true)
    var drainingRejected = false
    try {
        let _ = ctrl.submit({ => () })
    } catch (e: DrainingException) {
        drainingRejected = true
    }
    let removed = ctrl.completeScaleIn(timeoutMs: 1000, nowMillis: 4000)
    check(blockedWarming, true)
    check(warmingPending, true)
    check(chosen.isEmpty(), false)
    check(drainingRejected, true)
    check(draining.size, 1)
    check(removed.size, 1)
    println("CTRL warmingBlocked=${blockedWarming} warmupPending=${warmingPending} active=${ctrl.activeCount()} drainingRejected=${drainingRejected} drained=${removed.size}")

    // 4c) 指标与 trace 关联（脱敏、租户桶、按 traceId 查询、跨信任域重新校验）
    let recorder = OpsRecorder(capacity: 32, slowThresholdUs: 1000, maxTenantBuckets: 2)
    let ctx = TraceContext("trace-w17", "tenant-alpha", "region-a")
    let traceFields = HashMap<String, String>()
    traceFields["prompt"] = "SECRET PROMPT"
    traceFields["token"] = "secret-token"
    traceFields["stage.note"] = "keep"
    let sampled = recorder.recordContext(ctx, OpsMetric.ModelCalls, labels, TraceStage.ModelOrTool,
        "model.complete", "error", 40, fields: traceFields, nowMillis: 100)
    let recFound = recorder.lookup("trace-w17")
    var crossRejected = false
    try {
        ctx.hop("region-b", false)
    } catch (e: CrossTrustDomainException) {
        crossRejected = true
    }
    ctx.hop("region-b", true)
    let recText = recorder.exportText()
    check(sampled, true)
    check(recFound.size, 1)
    check(recFound[0].fields.get("prompt").getOrThrow().contains("SECRET"), false)
    check(crossRejected, true)
    check(ctx.revalidationCount(), 1)
    check(recText.contains("cactor_model_calls_total"), true)
    check(recText.contains("tenant-alpha"), false)
    check(recText.contains("trace-w17"), false)
    println("RECORD traceEntries=${recFound.size} promptRedacted=${!recFound[0].fields.get("prompt").getOrThrow().contains("SECRET")} crossTrustRejected=${crossRejected} revalidations=${ctx.revalidationCount()} tenantNoLeak=${!recText.contains("tenant-alpha")}")

    // 5) 发布清单
    let binDigest = toHex(sha256("binary".toArray()))
    let artifact = ReleaseArtifact("cactor", "binary", 6, binDigest)
    let manifest = ReleaseManifest("1.3.0", "abc1234", "2026-12-15T10:00:00Z", "darwin-arm64", "cjc 1.2.0",
        [artifact])
    let text = manifest.canonicalText()
    let parsed = ReleaseManifest.parse(text)
    check(parsed.digest(), manifest.digest())
    check(manifest.verify([artifact]).size, 0)
    let bad = manifest.verify([ReleaseArtifact("cactor", "binary", 6, toHex(sha256("other".toArray())))])
    check(bad.size, 1)
    println("RELEASE version=${parsed.version} digest=${manifest.digest()[0..12]} verifiedProblems=${bad.size}")
    println("w17_ops：通过")
    0
}
