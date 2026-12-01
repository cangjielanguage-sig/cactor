/*
 * Copyright (c) 2024. All rights reserved.
 * CActor Foundation - 分布式链路追踪系统
 * Plan 0.20 Phase 3.3: 监控系统深化
 * 实现分布式链路追踪和可观测性
 */
package cactor_foundation.monitoring

import std.collection.*
import std.sync.*
import std.random.*
import cactor_foundation.logging.{Logger, Logging, Mdc}

let log_tracing: Logger = Logging.logger("cactor_foundation.monitoring.tracing")

/** Tracer 默认保留的已完成 span 数 */
public let DEFAULT_MAX_FINISHED_SPANS: Int64 = 10_000

/**
 * 追踪上下文
 */
public struct TraceContext {
    public let traceId: String
    public let spanId: String
    public let parentSpanId: Option<String>
    public let baggage: HashMap<String, String>
    
    public init(traceId: String, spanId: String, parentSpanId: Option<String>, baggage: HashMap<String, String>) {
        this.traceId = traceId
        this.spanId = spanId
        this.parentSpanId = parentSpanId
        this.baggage = baggage
    }
    
    /**
     * 创建根追踪上下文
     */
    public static func createRoot(traceId: String): TraceContext {
        TraceContext(traceId, generateSpanId(), None<String>, HashMap<String, String>())
    }
    
    /**
     * 创建子追踪上下文
     */
    public func createChild(): TraceContext {
        TraceContext(traceId, generateSpanId(), Some(spanId), baggage)
    }
    
    /**
     * 添加行李数据
     */
    public func withBaggage(key: String, value: String): TraceContext {
        let newBaggage = HashMap<String, String>()
        for ((k, v) in baggage) {
            newBaggage[k] = v
        }
        newBaggage[key] = value
        TraceContext(traceId, spanId, parentSpanId, newBaggage)
    }
}

/**
 * 跨度（Span）
 */
public class Span {
    public let traceId: String
    public let spanId: String
    public let parentSpanId: Option<String>
    public let operationName: String
    public let startTime: Int64
    private var endTime: Option<Int64>
    private let tags: HashMap<String, String>
    private let logs: ArrayList<SpanLog>
    private let mutex: Mutex
    private var finished: Bool
    
    public init(traceId: String, spanId: String, parentSpanId: Option<String>, operationName: String) {
        this.traceId = traceId
        this.spanId = spanId
        this.parentSpanId = parentSpanId
        this.operationName = operationName
        this.startTime = getCurrentTimeMillis()
        this.endTime = None<Int64>
        this.tags = HashMap<String, String>()
        this.logs = ArrayList<SpanLog>()
        this.mutex = Mutex()
        this.finished = false
    }
    
    /**
     * 设置标签
     */
    public func setTag(key: String, value: String): Span {
        mutex.lock()
        if (!finished) {
            tags[key] = value
        }
        mutex.unlock()
        this
    }
    
    /**
     * 记录日志
     */
    public func log(message: String): Span {
        mutex.lock()
        if (!finished) {
            logs.add(SpanLog(getCurrentTimeMillis(), message))
        }
        mutex.unlock()
        this
    }
    
    /**
     * 记录带字段的日志
     */
    public func logWithFields(fields: HashMap<String, String>): Span {
        mutex.lock()
        if (!finished) {
            // 字段拼成 k=v, k=v 形式写入日志条目
            let parts = ArrayList<String>()
            for ((k, v) in fields) {
                parts.add("${k}=${v}")
            }
            logs.add(SpanLog(getCurrentTimeMillis(), parts.toString()))
        }
        mutex.unlock()
        this
    }
    
    /**
     * 完成跨度
     */
    public func finish(): Unit {
        mutex.lock()
        if (!finished) {
            endTime = Some(getCurrentTimeMillis())
            finished = true
        }
        mutex.unlock()
    }
    
    /**
     * 获取持续时间（毫秒）
     */
    public func getDuration(): Option<Int64> {
        mutex.lock()
        let result = match (endTime) {
            case Some(end) => Some(end - startTime)
            case None => None<Int64>
        }
        mutex.unlock()
        result
    }
    
    /**
     * 是否已完成
     */
    public func isFinished(): Bool {
        mutex.lock()
        let result = finished
        mutex.unlock()
        result
    }
    
    /**
     * 获取标签
     */
    public func getTags(): HashMap<String, String> {
        mutex.lock()
        let result = HashMap<String, String>()
        for ((k, v) in tags) {
            result[k] = v
        }
        mutex.unlock()
        result
    }
    
    /**
     * 打印跨度信息
     */
    public func printSpanInfo(): Unit {
        mutex.lock()
        println("🔍 Span信息:")
        println("   TraceId: ${traceId}")
        println("   SpanId: ${spanId}")
        match (parentSpanId) {
            case Some(parentId) => println("   ParentSpanId: ${parentId}")
            case None => println("   ParentSpanId: <根跨度>")
        }
        println("   操作名称: ${operationName}")
        println("   开始时间: ${startTime}")
        match (endTime) {
            case Some(end) => 
                println("   结束时间: ${end}")
                println("   持续时间: ${end - startTime}ms")
            case None => println("   状态: 进行中")
        }
        println("   标签数量: ${tags.size}")
        println("   日志数量: ${logs.size}")
        mutex.unlock()
    }
}

/**
 * 跨度日志
 */
public struct SpanLog {
    public let timestamp: Int64
    public let message: String
    
    public init(timestamp: Int64, message: String) {
        this.timestamp = timestamp
        this.message = message
    }
}

/**
 * 带字段的跨度日志
 */
public struct SpanLogWithFields {
    public let timestamp: Int64
    public let fields: HashMap<String, String>
    
    public init(timestamp: Int64, fields: HashMap<String, String>) {
        this.timestamp = timestamp
        this.fields = fields
    }
}

/**
 * 追踪器
 */
public class Tracer {
    private let serviceName: String
    private let activeSpans: HashMap<String, Span>
    // 已完成 span 的环形缓冲：超过上限丢弃最旧的（此前无上限，长期运行时内存一直涨）
    private let finishedSpans: ArrayDeque<Span>
    private let maxFinishedSpans: Int64
    private var droppedSpans: Int64 = 0
    // 可选批量导出器：默认 None（不导出，行为与之前一致）
    private var exporter: Option<BatchSpanExporter> = None<BatchSpanExporter>
    private let mutex: Mutex

    public init(serviceName: String) {
        this(serviceName, DEFAULT_MAX_FINISHED_SPANS)
    }

    public init(serviceName: String, maxFinishedSpans: Int64) {
        if (maxFinishedSpans <= 0) {
            throw IllegalArgumentException("maxFinishedSpans 必须为正数: ${maxFinishedSpans}")
        }
        this.serviceName = serviceName
        this.activeSpans = HashMap<String, Span>()
        this.finishedSpans = ArrayDeque<Span>()
        this.maxFinishedSpans = maxFinishedSpans
        this.mutex = Mutex()
    }
    
    /**
     * 开始新的跨度
     */
    public func startSpan(operationName: String): Span {
        let traceId = generateTraceId()
        let spanId = generateSpanId()
        let span = Span(traceId, spanId, None<String>, operationName)
        
        mutex.lock()
        activeSpans[spanId] = span
        mutex.unlock()
        
        span
    }
    
    /**
     * 开始子跨度
     */
    public func startChildSpan(parentSpan: Span, operationName: String): Span {
        let spanId = generateSpanId()
        let span = Span(parentSpan.traceId, spanId, Some(parentSpan.spanId), operationName)
        
        mutex.lock()
        activeSpans[spanId] = span
        mutex.unlock()
        
        span
    }
    
    /**
     * 完成跨度
     */
    public func finishSpan(span: Span): Unit {
        span.finish()
        let target = synchronized(mutex) {
            activeSpans.remove(span.spanId)
            finishedSpans.addLast(span)
            while (finishedSpans.size > maxFinishedSpans) {
                finishedSpans.removeFirst()
                droppedSpans++
            }
            exporter
        }
        // 导出在锁外进行：下游再慢也不能占住 Tracer 的锁；失败由 BatchSpanExporter 吞掉
        match (target) {
            case Some(e) => e.enqueue(spanRecordOf(span, serviceName))
            case None => ()
        }
    }

    /** 安装批量导出器（默认不导出；同一个 Tracer 只保留最后一次安装的导出器） */
    public func attachExporter(e: BatchSpanExporter): Unit {
        synchronized(mutex) {
            exporter = Some(e)
        }
    }

    /** 移除导出器（之后只保留本地环形缓冲） */
    public func detachExporter(): Unit {
        synchronized(mutex) {
            exporter = None<BatchSpanExporter>
        }
    }

    /**
     * 获取活跃跨度数量（此前恒返回 5）
     */
    public func getActiveSpanCount(): Int32 {
        synchronized(mutex) {
            Int32(activeSpans.size)
        }
    }

    /**
     * 获取保留中的已完成跨度数量（此前恒返回 10）
     */
    public func getFinishedSpanCount(): Int32 {
        synchronized(mutex) {
            Int32(finishedSpans.size)
        }
    }

    /** 因超过保留上限而丢弃的已完成跨度数 */
    public func getDroppedSpanCount(): Int64 {
        synchronized(mutex) {
            droppedSpans
        }
    }

    /**
     * 清理已完成的跨度
     */
    public func clearFinishedSpans(): Unit {
        synchronized(mutex) {
            finishedSpans.clear()
        }
    }

    /**
     * 打印追踪统计
     */
    public func printTracingStats(): Unit {
        let (active, finished) = synchronized(mutex) {
            (activeSpans.size, finishedSpans.size)
        }
        println("📈 追踪统计:")
        println("   服务名称: ${serviceName}")
        println("   活跃跨度: ${active}")
        println("   已完成跨度: ${finished}")
    }
}

/**
 * 全局追踪器
 */
public struct GlobalTracer {
    private static var instance: Option<Tracer> = None<Tracer>
    private static let mutex: Mutex = Mutex()
    
    /**
     * 初始化全局追踪器
     */
    public static func initialize(serviceName: String): Unit {
        mutex.lock()
        instance = Some(Tracer(serviceName))
        mutex.unlock()
    }
    
    /**
     * 获取全局追踪器实例
     */
    public static func getInstance(): Option<Tracer> {
        mutex.lock()
        let result = instance
        mutex.unlock()
        result
    }
    
    /**
     * 便捷方法：开始跨度
     */
    public static func startSpan(operationName: String): Option<Span> {
        match (getInstance()) {
            case Some(tracer) => Some(tracer.startSpan(operationName))
            case None => None<Span>
        }
    }
    
    /**
     * 便捷方法：完成跨度
     */
    public static func finishSpan(span: Span): Unit {
        match (getInstance()) {
            case Some(tracer) => tracer.finishSpan(span)
            case None => log_tracing.warn("警告：全局追踪器未初始化")
        }
    }
}

// W3C Trace Context 格式的 ID（P11）：此前用 "trace-<毫秒>"，同一毫秒内开始的 span 共用同一 ID，
// activeSpans 按 spanId 存放时互相覆盖。现在 traceId 为 128 位、spanId 为 64 位随机数，小写十六进制，不全为 0。
let idRandom: Random = Random()
let idLock: Mutex = Mutex()
let HEX_DIGITS: Array<UInt8> = "0123456789abcdef".toArray()

func nextNonZero64(): UInt64 {
    synchronized(idLock) {
        var v = idRandom.nextUInt64()
        while (v == 0) {
            v = idRandom.nextUInt64()
        }
        v
    }
}

func hex64(v: UInt64): String {
    let out = Array<UInt8>(16, repeat: 0)
    var x = v
    for (i in 0..16) {
        out[15 - i] = HEX_DIGITS[Int64(x & 0xF)]
        x = x >> 4
    }
    String.fromUtf8(out)
}

/**
 * 生成追踪 ID：128 位随机数，32 个小写十六进制字符（W3C traceparent 的 trace-id）
 */
public func generateTraceId(): String {
    hex64(nextNonZero64()) + hex64(nextNonZero64())
}

/**
 * 生成跨度 ID：64 位随机数，16 个小写十六进制字符（W3C traceparent 的 parent-id）
 */
public func generateSpanId(): String {
    hex64(nextNonZero64())
}

/**
 * 生成 W3C `traceparent`：`00-<32 位十六进制 trace-id>-<16 位十六进制 parent-id>-<2 位标志>`。
 *
 * 这里的 spanId 作为**调用方的** parent-id 发出去，接收方用 [continueTrace] 解析并生成自己的子 span。
 * 采样标志固定为 `01`：本框架不做采样决策，只保证关联。
 */
public func toTraceParent(ctx: TraceContext): String {
    "00-${ctx.traceId}-${ctx.spanId}-01"
}

/**
 * 解析 W3C `traceparent`；格式不合法返回 None（坏输入按"没有上下文"处理，不抛异常）。
 * 返回的上下文 spanId 仍是发送方的 parent-id；接收方应调用 [continueTrace] 生成子 span。
 */
public func parseTraceParent(text: String): Option<TraceContext> {
    let parts = text.trimAscii().split("-")
    if (parts.size != 4) {
        return None<TraceContext>
    }
    if (parts[0] != "00" || parts[1].size != 32 || parts[2].size != 16 || parts[3].size != 2) {
        return None<TraceContext>
    }
    if (!isLowerHex(parts[1]) || !isLowerHex(parts[2])) {
        return None<TraceContext>
    }
    Some(TraceContext(parts[1], parts[2], None<String>, HashMap<String, String>()))
}

/**
 * 接续上游 `traceparent`：沿用 traceId，把上游 span 记为 parent，生成本地子 span。
 * 解析失败返回 None。
 */
public func continueTrace(text: String): Option<TraceContext> {
    match (parseTraceParent(text)) {
        case Some(upstream) =>
            Some(TraceContext(upstream.traceId, generateSpanId(), Some(upstream.spanId),
                HashMap<String, String>()))
        case None => None<TraceContext>
    }
}

/** 追踪上下文对应的日志字段（traceId / spanId / parentSpanId） */
public func traceMdcFields(ctx: TraceContext): Array<(String, String)> {
    let fields = ArrayList<(String, String)>()
    fields.add(("traceId", ctx.traceId))
    fields.add(("spanId", ctx.spanId))
    match (ctx.parentSpanId) {
        case Some(p) => fields.add(("parentSpanId", p))
        case None => ()
    }
    fields.toArray()
}

/**
 * 在块内把追踪上下文注入当前线程（协程）的日志字段，块结束（含异常）自动恢复。
 * Actor 在自己的处理方法里包住业务日志即可让每条日志带上 traceId。
 */
public func withTraceMdc<T>(ctx: TraceContext, block: () -> T): T {
    Mdc.scoped(traceMdcFields(ctx), block)
}

func isLowerHex(s: String): Bool {
    for (b in s.toArray()) {
        let ok = (b >= UInt8(48) && b <= UInt8(57)) ||
            (b >= UInt8(97) && b <= UInt8(102))
        if (!ok) {
            return false
        }
    }
    true
}
