/*
 * CActor Ops - 指标与 tracing 关联记录器（计划 20261213 §7 W17 / 20261212 §10.3）
 *
 * 计划要求：
 *   - "Trace 连接 ingress → resolve → enqueue → process → persist → model/tool → stream。
 *      跨信任域重新校验上下文。对错误与慢请求保留受控样本。... 敏感内容脱敏，支持按关联 ID 查单次调用。"
 *   - "指标与 tracing 关联（只记录必要摘要、脱敏、按租户聚合而非无限基数标签）"
 *
 * `OpsRecorder` 把一次调用的观测同时写入：
 *   1. `OpsMetrics`：受控指标族 + 固定四维标签（区域/角色/模式/结果），无 runId/tenant/PeerId 标签；
 *   2. `TenantRollup`：按租户有界桶聚合（调用数/错误数，导出不出现原始 tenant）；
 *   3. `TraceSampler`：错误/慢必采、正常确定性采样、字段经 `Redactor` 脱敏，可按 traceId 查单次调用。
 *
 * `TraceContext` 携带 traceId/tenant/信任域，跨信任域 `hop` 必须显式 revalidate=true，
 * 否则抛 `CrossTrustDomainException`（不把上游上下文静默带入新域）。
 */
package cactor_ops

import std.collection.*
import std.sync.*

/** 跨信任域时未重新校验上下文 */
public class CrossTrustDomainException <: OpsException {
    public init(message: String) {
        super(message)
    }
}

/** 调用级上下文：traceId 与 tenant 用于关联，不进入指标标签 */
public class TraceContext <: ToString {
    public let traceId: String
    public let tenant: String
    private let mutex = Mutex()
    private var domainValue: String
    private var revalidations: Int64 = 0
    private var hops: Int64 = 0

    public init(traceId: String, tenant: String, trustDomain: String) {
        if (traceId.isEmpty()) {
            throw OpsException("traceId 不能为空")
        }
        if (tenant.isEmpty()) {
            throw OpsException("tenant 不能为空")
        }
        if (trustDomain.isEmpty()) {
            throw OpsException("trustDomain 不能为空")
        }
        this.traceId = traceId
        this.tenant = tenant
        this.domainValue = trustDomain
    }

    /** 当前信任域 */
    public func trustDomain(): String {
        synchronized(mutex) { domainValue }
    }

    /** 跨域匀速计数（重新校验次数） */
    public func revalidationCount(): Int64 {
        synchronized(mutex) { revalidations }
    }

    public func hopCount(): Int64 {
        synchronized(mutex) { hops }
    }

    /**
     * 进入下一跳的信任域：同域无需校验；跨域必须 `revalidated=true`，
     * 否则抛 `CrossTrustDomainException`。不得把上游令牌/上下文原样带入新域。
     */
    public func hop(newDomain: String, revalidated: Bool): Unit {
        if (newDomain.isEmpty()) {
            throw OpsException("目标信任域不能为空")
        }
        synchronized(mutex) {
            if (newDomain != domainValue) {
                if (!revalidated) {
                    throw CrossTrustDomainException(
                        "从信任域 ${domainValue} 进入 ${newDomain} 前必须重新校验上下文")
                }
                revalidations++
                domainValue = newDomain
            }
            hops++
        }
    }

    /** 子上下文（同一 traceId 与 tenant，可进入新信任域；用于跨域委托） */
    public func childForDomain(newDomain: String): TraceContext {
        let child = TraceContext(traceId, tenant, synchronized(mutex) { domainValue })
        child
    }

    public func toString(): String {
        "TraceContext(${traceId} tenant=${tenant} domain=${trustDomain()} revalidated=${revalidationCount()})"
    }
}

/**
 * 记录器：一次调用同时写入指标、租户聚合与脱敏 trace 样本。
 * 指标标签只接受 `MetricLabels` 固定四维；租户原始字符串只用于查桶，绝不进入导出行。
 */
public class OpsRecorder <: ToString {
    private let metrics: OpsMetrics
    private let sampler: TraceSampler
    private let buckets: TenantBuckets
    private let rollup: TenantRollup

    public init(capacity!: Int64 = 1024, slowThresholdUs!: Int64 = 50_000, sampleEvery!: Int64 = 100,
        maxTenantBuckets!: Int64 = 64, redactor!: Redactor = Redactor()) {
        this.metrics = OpsMetrics()
        this.sampler = TraceSampler(capacity: capacity, slowThresholdUs: slowThresholdUs,
            sampleEvery: sampleEvery, redactor: redactor)
        this.buckets = TenantBuckets(maxBuckets: maxTenantBuckets)
        this.rollup = TenantRollup(this.buckets)
    }

    public func metricsValue(): OpsMetrics {
        metrics
    }

    public func samplerValue(): TraceSampler {
        sampler
    }

    public func rollupValue(): TenantRollup {
        rollup
    }

    public func tenantBuckets(): TenantBuckets {
        buckets
    }

    /**
     * 记录一次调用。
     * @param metric 受控指标族；`DirectoryLatency` 按直方图观测，其它按计数器 +1
     * @param fields 调用字段（敏感键由采样器内 Redactor 脱敏为 sha256 摘要）
     * @param context 可选 TraceContext：同一 traceId 的不同阶段调用可共用
     * @return 是否被 trace 采样保留（指标与租户聚合总是计入）
     */
    public func recordCall(traceId: String, tenant: String, metric: OpsMetric, labels: MetricLabels,
        stage: TraceStage, operation: String, result: String, durationUs: Int64,
        fields!: HashMap<String, String> = HashMap<String, String>(), nowMillis!: Int64 = 0): Bool {
        if (traceId.isEmpty()) {
            throw OpsException("traceId 不能为空")
        }
        if (tenant.isEmpty()) {
            throw OpsException("tenant 不能为空")
        }
        if (durationUs < 0) {
            throw OpsException("durationUs 不能为负")
        }
        // 指标：固定四维标签 + 受控指标族
        if (metric == OpsMetric.DirectoryLatency) {
            metrics.observe(metric, labels, durationUs)
        } else {
            metrics.add(metric, labels, delta: 1)
        }
        // 租户聚合：只进有界桶，导出不含原始 tenant
        let _ = buckets.bucketOf(tenant)
        rollup.increment(tenant, "calls")
        if (result != "ok") {
            rollup.increment(tenant, "errors")
        }
        // trace：错误/慢必采，字段脱敏；只记录必要摘要
        sampler.record(traceId, operation, stage, result, durationUs, fields: fields, nowMillis: nowMillis)
    }

    /** 使用上下文记录（traceId/tenant 取自上下文） */
    public func recordContext(context: TraceContext, metric: OpsMetric, labels: MetricLabels,
        stage: TraceStage, operation: String, result: String, durationUs: Int64,
        fields!: HashMap<String, String> = HashMap<String, String>(), nowMillis!: Int64 = 0): Bool {
        recordCall(context.traceId, context.tenant, metric, labels, stage, operation, result, durationUs,
            fields: fields, nowMillis: nowMillis)
    }

    /** 按关联 ID 查单次调用保留的样本（按记录顺序） */
    public func lookup(traceId: String): Array<TraceEntry> {
        sampler.find(traceId)
    }

    /** 导出 Prometheus 指标文本 + 租户桶聚合（确定性排序；不含原始 tenant 与 traceId） */
    public func exportText(): String {
        let sb = StringBuilder()
        sb.append(metrics.exportPrometheus())
        sb.append(rollup.render())
        sb.toString()
    }

    public func toString(): String {
        "OpsRecorder(labels=${metrics.labelCombinationCount()} tenants=${buckets.bucketCount()})"
    }
}
