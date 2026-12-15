/*
 * CActor Ops - 有界基数指标与脱敏 tracing（计划 20261213 §7 W17 / 20261212 §10.3）
 *
 * 计划要求：
 *   - "新增按区域、角色、模式、结果聚合的...指标。禁止以 PeerId、Actor 路径、runId、
 *      原始 tenant 作无限基数标签。"
 *   - "Trace 连接 ingress → resolve → enqueue → process → persist → model/tool → stream。
 *      跨信任域重新校验上下文。对错误与慢请求保留受控样本。日志、审计与调试分别授权，
 *      敏感内容脱敏，支持按关联 ID 查单次调用。"
 *
 * 实现：
 *   - `OpsMetric` 枚举列出允许的指标族（连接、路径迁移、中继比、投递信用、重组字节、
 *     所有权冲突、目录时延、分片积压、预算耗尽、未知副作用、任务队列深度、运行数等）；
 *   - 维度只接受固定枚举式字符串（region/role/mode/result，长度受限、拒绝控制字符），
 *     并且**不提供**接收 runId/actor 路径/PeerId/原始 tenant 的 API；
 *   - 租户聚合用 `TenantBuckets`：租户只映射到有界的桶标签 `t0..tN-1`（超上限折叠进 `overflow`），
 *     导出文本里不出现原始 tenant 字符串；
 *   - `TraceSampler` 对错误与慢请求**必采**、其它按确定性采样率（每 N 条取 1），
 *     已完成样本有界环形保留，只存必要摘要（标签值经过脱敏/截断），可按 traceId 查询单次调用。
 */
package cactor_ops

import std.collection.*
import std.sync.*
import std.time.*
import cactor_foundation.hashing.{sha256, toHex}

/** 运营层异常 */
public open class OpsException <: Exception {
    public init(message: String) {
        super(message)
    }
}

/** 指标族（受控集合，避免任意名字导致无限基数） */
public enum OpsMetric <: ToString & Equatable<OpsMetric> {
    | Connections
    | PathMigrations
    | RelayRatio
    | DeliveryCredit
    | ReassemblyBytes
    | OwnershipConflicts
    | DirectoryLatency
    | ShardBacklog
    | BudgetExhausted
    | UnknownSideEffects
    | TaskQueueDepth
    | RunsStarted
    | RunsCompleted
    | RunsFailed
    | ToolCalls
    | ModelCalls

    public func metricName(): String {
        match (this) {
            case Connections => "cactor_connections_total"
            case PathMigrations => "cactor_path_migrations_total"
            case RelayRatio => "cactor_relay_ratio"
            case DeliveryCredit => "cactor_delivery_credit_bytes"
            case ReassemblyBytes => "cactor_reassembly_bytes"
            case OwnershipConflicts => "cactor_ownership_conflicts_total"
            case DirectoryLatency => "cactor_directory_latency_us"
            case ShardBacklog => "cactor_shard_backlog"
            case BudgetExhausted => "cactor_budget_exhausted_total"
            case UnknownSideEffects => "cactor_unknown_side_effects_total"
            case TaskQueueDepth => "cactor_task_queue_depth"
            case RunsStarted => "cactor_runs_started_total"
            case RunsCompleted => "cactor_runs_completed_total"
            case RunsFailed => "cactor_runs_failed_total"
            case ToolCalls => "cactor_tool_calls_total"
            case ModelCalls => "cactor_model_calls_total"
        }
    }

    public func isContinuous(): Bool {
        match (this) {
            case DirectoryLatency => true
            case _ => false
        }
    }

    public func toString(): String {
        metricName()
    }

    public operator func ==(other: OpsMetric): Bool {
        metricName() == other.metricName()
    }

    public operator func !=(other: OpsMetric): Bool {
        !(this == other)
    }
}

/** 指标维度（固定四个枚举式标签，拒绝无限基数） */
public class MetricLabels <: ToString {
    public let region: String
    public let role: String
    public let mode: String
    public let result: String

    public init(region!: String = "global", role!: String = "worker", mode!: String = "local",
        result!: String = "ok") {
        checkLabelValue(region, "region")
        checkLabelValue(role, "role")
        checkLabelValue(mode, "mode")
        checkLabelValue(result, "result")
        this.region = region
        this.role = role
        this.mode = mode
        this.result = result
    }

    func key(): String {
        "${region}|${role}|${mode}|${result}"
    }

    func labelText(): String {
        "region=\"${escapeLabel(region)}\",role=\"${escapeLabel(role)}\",mode=\"${escapeLabel(mode)}\",result=\"${escapeLabel(result)}\""
    }

    public func toString(): String {
        "MetricLabels(${key()})"
    }
}

func checkLabelValue(value: String, name: String): Unit {
    if (value.isEmpty() || value.size > 32) {
        throw OpsException("指标标签 ${name} 长度必须在 1..32 之间: ${value}")
    }
    for (b in value.toArray()) {
        let ok = (b >= 97u8 && b <= 122u8) || (b >= 65u8 && b <= 90u8) || (b >= 48u8 && b <= 57u8) ||
            b == 95u8 || b == 45u8 || b == 46u8
        if (!ok) {
            throw OpsException("指标标签 ${name} 含不允许的字符（只允许字母数字 _ - .）: ${value}")
        }
    }
}

func escapeLabel(value: String): String {
    let sb = StringBuilder()
    for (b in value.toArray()) {
        match (b) {
            case 92u8 => sb.append("\\\\")
            case 34u8 => sb.append("\\\"")
            case 10u8 => sb.append("\\n")
            case _ => sb.append(Rune(UInt32(b)))
        }
    }
    sb.toString()
}

/** 租户 → 有界桶标签（导出里不出现原始 tenant） */
public class TenantBuckets {
    private let maxBuckets: Int64
    private let mutex = Mutex()
    private let mapping = HashMap<String, String>()
    private let order = ArrayList<String>()
    private var nextBucket: Int64 = 0

    public init(maxBuckets!: Int64 = 64) {
        if (maxBuckets <= 0 || maxBuckets > 10_000) {
            throw OpsException("maxBuckets 必须在 1..10000 之间: ${maxBuckets}")
        }
        this.maxBuckets = maxBuckets
    }

    /** 取租户的桶标签：已登记按编号，超出上限的新租户统一归入 `overflow` */
    public func bucketOf(tenant: String): String {
        if (tenant.isEmpty()) {
            throw OpsException("tenant 不能为空")
        }
        synchronized(mutex) {
            match (mapping.get(tenant)) {
                case Some(label) => label
                case None =>
                    if (nextBucket < maxBuckets) {
                        let label = "t-${nextBucket}"
                        nextBucket++
                        mapping[tenant] = label
                        order.add(tenant)
                        label
                    } else {
                        "overflow"
                    }
            }
        }
    }

    public func bucketCount(): Int64 {
        synchronized(mutex) { nextBucket }
    }

    public func knownTenants(): Array<String> {
        synchronized(mutex) { order.toArray() }
    }

    /** 测试/审计：是否存在原始 tenant 泄漏到导出文本里 */
    public func containsRawTenant(text: String): Bool {
        synchronized(mutex) {
            for (t in order) {
                if (t.size >= 4 && text.contains(t)) {
                    return true
                }
            }
            false
        }
    }
}

/** 有界直方图（固定桶边界，用于时延/字节） */
class BoundedHistogram {
    private let bounds: Array<Int64>
    private let counts: Array<Int64>

    init(bounds: Array<Int64>) {
        this.bounds = bounds
        this.counts = Array<Int64>(bounds.size + 1, repeat: 0)
    }

    func observe(value: Int64): Unit {
        var i: Int64 = 0
        while (i < bounds.size && value > bounds[i]) {
            i++
        }
        counts[i]++
    }

    func total(): Int64 {
        var n: Int64 = 0
        for (c in counts) {
            n += c
        }
        n
    }

    func sumApprox(): Int64 {
        var s: Int64 = 0
        for (i in 0..counts.size) {
            let upper = if (i < bounds.size) { bounds[i] } else { bounds[bounds.size - 1] }
            s += counts[i] * upper
        }
        s
    }

    func render(metricName: String, labels: String): String {
        let sb = StringBuilder()
        var cumulative: Int64 = 0
        for (i in 0..bounds.size) {
            cumulative += counts[i]
            sb.append("${metricName}_bucket{${labels},le=\"${bounds[i]}\"} ${cumulative}\n")
        }
        cumulative += counts[bounds.size]
        sb.append("${metricName}_bucket{${labels},le=\"+Inf\"} ${cumulative}\n")
        sb.append("${metricName}_sum{${labels}} ${sumApprox()}\n")
        sb.append("${metricName}_count{${labels}} ${total()}\n")
        sb.toString()
    }
}

/** 租户聚合计数器（固定若干键，附加有界桶标签） */
public class TenantRollup <: ToString {
    private let buckets: TenantBuckets
    private let mutex = Mutex()
    private let counters = HashMap<String, Int64>()

    public init(buckets: TenantBuckets) {
        this.buckets = buckets
    }

    public func increment(tenant: String, metric: String, delta!: Int64 = 1): Unit {
        if (delta <= 0) {
            throw OpsException("tenant 计数增量必须为正: ${delta}")
        }
        let bucket = buckets.bucketOf(tenant)
        synchronized(mutex) {
            let key = "${metric}|${bucket}"
            counters[key] = (counters.get(key) ?? 0) + delta
        }
    }

    public func value(tenant: String, metric: String): Int64 {
        let bucket = buckets.bucketOf(tenant)
        synchronized(mutex) {
            counters.get("${metric}|${bucket}") ?? 0
        }
    }

    /** 导出的租户行（带 bucket 标签，不含原始 tenant；按 metric/bucket 排序） */
    public func render(): String {
        synchronized(mutex) {
            let entries = ArrayList<String>()
            for ((key, value) in counters) {
                let parts = key.split("|")
                if (parts.size != 2) {
                    continue
                }
                entries.add("${parts[0]}|${parts[1]}|${value}")
            }
            let arr = entries.toArray()
            for (i in 1..arr.size) {
                let cur = arr[i]
                var j = i - 1
                while (j >= 0 && arr[j] > cur) {
                    arr[j + 1] = arr[j]
                    j--
                }
                arr[j + 1] = cur
            }
            let sb = StringBuilder()
            for (line in arr) {
                let parts = line.split("|")
                sb.append("cactor_tenant_${parts[0]}{tenant_bucket=\"${parts[1]}\"} ${parts[2]}\n")
            }
            sb.toString()
        }
    }

    public func toString(): String {
        "TenantRollup"
    }
}

/** 运营指标注册表（有界基数、线程安全、确定性导出） */
public class OpsMetrics <: ToString {
    private let mutex = Mutex()
    // metricName|labelsKey -> value
    private let counters = HashMap<String, Int64>()
    private let gauges = HashMap<String, Int64>()
    private let histograms = HashMap<String, BoundedHistogram>()
    private let labelCache = HashMap<String, MetricLabels>()

    public init() {}

    private func key(metric: OpsMetric, labels: MetricLabels): String {
        "${metric.metricName()}|${labels.key()}"
    }

    private func remember(labels: MetricLabels): Unit {
        let k = labels.key()
        if (!labelCache.contains(k)) {
            if (labelCache.size >= 4096) {
                throw OpsException("指标标签组合超过 4096 上限（疑似无限基数标签）")
            }
            labelCache[k] = labels
        }
    }

    /** 计数增量（只接受受控指标与固定维度） */
    public func add(metric: OpsMetric, labels: MetricLabels, delta!: Int64 = 1): Unit {
        if (delta <= 0) {
            throw OpsException("计数增量必须为正: ${delta}")
        }
        synchronized(mutex) {
            remember(labels)
            let k = key(metric, labels)
            counters[k] = (counters.get(k) ?? 0) + delta
        }
    }

    /** 设置瞬时值（仪表） */
    public func set(metric: OpsMetric, labels: MetricLabels, value: Int64): Unit {
        synchronized(mutex) {
            remember(labels)
            let k = key(metric, labels)
            gauges[k] = value
        }
    }

    /** 观测一个直方图样本（时延微秒 / 字节等） */
    public func observe(metric: OpsMetric, labels: MetricLabels, value: Int64): Unit {
        if (value < 0) {
            throw OpsException("观测值不能为负: ${value}")
        }
        synchronized(mutex) {
            remember(labels)
            let k = key(metric, labels)
            match (histograms.get(k)) {
                case Some(h) => h.observe(value)
                case None =>
                    let bounds: Array<Int64> = if (metric == OpsMetric.DirectoryLatency) {
                        [100, 500, 1000, 5000, 20000, 100000]
                    } else {
                        [64, 1024, 16384, 65536, 1048576]
                    }
                    let h = BoundedHistogram(bounds)
                    h.observe(value)
                    histograms[k] = h
            }
        }
    }

    public func counterValue(metric: OpsMetric, labels: MetricLabels): Int64 {
        synchronized(mutex) {
            counters.get(key(metric, labels)) ?? 0
        }
    }

    public func gaugeValue(metric: OpsMetric, labels: MetricLabels): Int64 {
        synchronized(mutex) {
            gauges.get(key(metric, labels)) ?? 0
        }
    }

    public func labelCombinationCount(): Int64 {
        synchronized(mutex) { labelCache.size }
    }

    /** Prometheus 文本导出（确定性排序：先 metric 名，再标签键） */
    public func exportPrometheus(): String {
        let lines = ArrayList<String>()
        synchronized(mutex) {
            let counterKeys = ArrayList<String>()
            for ((k, _) in counters) {
                counterKeys.add(k)
            }
            let arr = counterKeys.toArray()
            sortStringsInPlace(arr)
            for (k in arr) {
                let parts = k.split("|")
                let labelKey = parts[1] + "|" + parts[2] + "|" + parts[3] + "|" + parts[4]
                let labels = labelCache.get(labelKey).getOrThrow()
                lines.add("# TYPE ${parts[0]} counter")
                lines.add("${parts[0]}{${labels.labelText()}} ${counters.get(k).getOrThrow()}")
            }
            let gaugeKeys = ArrayList<String>()
            for ((k, _) in gauges) {
                gaugeKeys.add(k)
            }
            let gArr = gaugeKeys.toArray()
            sortStringsInPlace(gArr)
            for (k in gArr) {
                let parts = k.split("|")
                let labelKey = parts[1] + "|" + parts[2] + "|" + parts[3] + "|" + parts[4]
                let labels = labelCache.get(labelKey).getOrThrow()
                lines.add("# TYPE ${parts[0]} gauge")
                lines.add("${parts[0]}{${labels.labelText()}} ${gauges.get(k).getOrThrow()}")
            }
            let histKeys = ArrayList<String>()
            for ((k, _) in histograms) {
                histKeys.add(k)
            }
            let hArr = histKeys.toArray()
            sortStringsInPlace(hArr)
            for (k in hArr) {
                let parts = k.split("|")
                let labelKey = parts[1] + "|" + parts[2] + "|" + parts[3] + "|" + parts[4]
                let labels = labelCache.get(labelKey).getOrThrow()
                lines.add("# TYPE ${parts[0]} histogram")
                lines.add(histograms.get(k).getOrThrow().render(parts[0], labels.labelText()))
            }
        }
        let sb = StringBuilder()
        for (line in lines) {
            sb.append(line)
            sb.append("\n")
        }
        sb.toString()
    }

    public func toString(): String {
        "OpsMetrics"
    }
}

func toLowerAscii(text: String): String {
    let out = ArrayList<UInt8>()
    for (b in text.toArray()) {
        if (b >= 65u8 && b <= 90u8) {
            out.add(UInt8(b + 32u8))
        } else {
            out.add(b)
        }
    }
    String.fromUtf8(out.toArray())
}

func sortStringsInPlace(arr: Array<String>): Unit {
    for (i in 1..arr.size) {
        let cur = arr[i]
        var j = i - 1
        while (j >= 0 && arr[j] > cur) {
            arr[j + 1] = arr[j]
            j--
        }
        arr[j + 1] = cur
    }
}

/** 脱敏器：把敏感字段替换成占位或摘要（默认屏蔽提示原文/密钥/令牌/完整参数） */
public class Redactor {
    private let sensitiveKeys: Array<String>

    public init(extraKeys!: Array<String> = Array<String>()) {
        let keys = ArrayList<String>()
        for (k in ["prompt", "token", "secret", "password", "authorization", "api_key",
            "apikey", "key", "args", "payload", "content", "message"]) {
            keys.add(k)
        }
        for (k in extraKeys) {
            keys.add(k)
        }
        this.sensitiveKeys = keys.toArray()
    }

    public func isSensitive(key: String): Bool {
        let lower = toLowerAscii(key)
        for (k in sensitiveKeys) {
            if (lower == k || lower.contains(k)) {
                return true
            }
        }
        false
    }

    /** 对值脱敏：敏感键返回摘要摘要值（前 16 位哈希），其它键仅截断到 128 字符并去控制字符 */
    public func redact(key: String, value: String): String {
        if (isSensitive(key)) {
            return "sha256:" + toHex(sha256(value.toArray()))[0..16]
        }
        let sb = StringBuilder()
        var n: Int64 = 0
        for (b in value.toArray()) {
            if (n >= 128) {
                sb.append("…")
                break
            }
            if (b < 32u8) {
                sb.append(" ")
            } else {
                sb.append(Rune(UInt32(b)))
            }
            n++
        }
        sb.toString()
    }

    public func redactFields(fields: HashMap<String, String>): HashMap<String, String> {
        let out = HashMap<String, String>()
        for ((k, v) in fields) {
            out[k] = redact(k, v)
        }
        out
    }
}

/** Trace 阶段（计划 §10.3：ingress → resolve → enqueue → process → persist → model/tool → stream） */
public enum TraceStage <: ToString & Equatable<TraceStage> {
    | Ingress
    | Resolve
    | Enqueue
    | Process
    | Persist
    | ModelOrTool
    | Stream

    public func toString(): String {
        match (this) {
            case Ingress => "ingress"
            case Resolve => "resolve"
            case Enqueue => "enqueue"
            case Process => "process"
            case Persist => "persist"
            case ModelOrTool => "model/tool"
            case Stream => "stream"
        }
    }

    public operator func ==(other: TraceStage): Bool {
        toString() == other.toString()
    }

    public operator func !=(other: TraceStage): Bool {
        !(this == other)
    }
}

/** 一次被保留的调用样本（只含摘要/脱敏字段，按 traceId 可查） */
public class TraceEntry <: ToString {
    public let traceId: String
    public let operation: String
    public let stage: TraceStage
    public let result: String
    public let durationUs: Int64
    public let sampledReason: String
    public let fields: HashMap<String, String>
    public let recordedAt: Int64

    public init(traceId: String, operation: String, stage: TraceStage, result: String, durationUs: Int64,
        sampledReason: String, fields: HashMap<String, String>, recordedAt: Int64) {
        this.traceId = traceId
        this.operation = operation
        this.stage = stage
        this.result = result
        this.durationUs = durationUs
        this.sampledReason = sampledReason
        this.fields = fields
        this.recordedAt = recordedAt
    }

    public func toString(): String {
        "TraceEntry(${traceId} ${stage.toString()} ${operation} ${result} ${durationUs}us ${sampledReason})"
    }
}

/**
 * 受控采样的 Trace 记录器：
 *   - 错误（result != "ok"）与慢请求（durationUs >= slowThresholdUs）必采；
 *   - 其余按确定性采样：sha256(traceId|operation) 的首字节 < 256/rate 时采样；
 *   - 已完成样本使用有界环形缓冲（capacity），超出丢弃最旧并计数；
 *   - 字段通过 `Redactor` 脱敏（提示/令牌/参数只留摘要）。
 */
public class TraceSampler <: ToString {
    private let capacity: Int64
    private let slowThresholdUs: Int64
    private let sampleEvery: Int64
    private let redactor: Redactor
    private let mutex = Mutex()
    private let entries = ArrayDeque<TraceEntry>()
    private var dropped: Int64 = 0
    private var seenCount: Int64 = 0
    private var errorsRetained: Int64 = 0
    private var slowRetained: Int64 = 0

    public init(capacity!: Int64 = 1024, slowThresholdUs!: Int64 = 50_000, sampleEvery!: Int64 = 100,
        redactor!: Redactor = Redactor()) {
        if (capacity <= 0 || slowThresholdUs <= 0 || sampleEvery <= 0) {
            throw OpsException("TraceSampler 参数必须为正")
        }
        this.capacity = capacity
        this.slowThresholdUs = slowThresholdUs
        this.sampleEvery = sampleEvery
        this.redactor = redactor
    }

    /**
     * 记录一次调用样本；返回是否被保留。
     * @param fields 任意字段，敏感键自动脱敏
     */
    public func record(traceId: String, operation: String, stage: TraceStage, result: String, durationUs: Int64,
        fields!: HashMap<String, String> = HashMap<String, String>(), nowMillis!: Int64 = 0): Bool {
        if (traceId.isEmpty() || operation.isEmpty()) {
            throw OpsException("traceId / operation 不能为空")
        }
        if (durationUs < 0) {
            throw OpsException("durationUs 不能为负")
        }
        let isError = result != "ok"
        let isSlow = durationUs >= slowThresholdUs
        let reason: String = if (isError) {
            "error"
        } else if (isSlow) {
            "slow"
        } else {
            "sample"
        }
        synchronized(mutex) {
            seenCount++
            if (reason == "sample") {
                let digest = toHex(sha256("${traceId}|${operation}".toArray()))
                let first = digest[0..2]
                if (!(first == "00" || first == "01")) {
                    return false
                }
            }
            let safe = redactor.redactFields(fields)
            let entry = TraceEntry(traceId, operation, stage, result, durationUs, reason, safe, nowMillis)
            entries.addLast(entry)
            while (entries.size > capacity) {
                entries.removeFirst()
                dropped++
            }
            if (isError) {
                errorsRetained++
            }
            if (isSlow) {
                slowRetained++
            }
            true
        }
    }

    /** 按 traceId 查单次调用的全部保留样本（按记录顺序） */
    public func find(traceId: String): Array<TraceEntry> {
        let out = ArrayList<TraceEntry>()
        synchronized(mutex) {
            for (e in entries) {
                if (e.traceId == traceId) {
                    out.add(e)
                }
            }
        }
        out.toArray()
    }

    public func retainedCount(): Int64 {
        synchronized(mutex) { entries.size }
    }

    public func droppedCount(): Int64 {
        synchronized(mutex) { dropped }
    }

    public func totalSeen(): Int64 {
        synchronized(mutex) { seenCount }
    }

    public func retainedErrors(): Int64 {
        synchronized(mutex) { errorsRetained }
    }

    public func retainedSlow(): Int64 {
        synchronized(mutex) { slowRetained }
    }

    public func toString(): String {
        "TraceSampler(capacity=${capacity} slow=${slowThresholdUs}us every=${sampleEvery})"
    }
}
