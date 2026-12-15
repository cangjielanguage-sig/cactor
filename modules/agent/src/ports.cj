/*
 * CActor Agent - 工具端口契约与参考实现（计划 20261213 §4.1 / §4.2 第 5 条）
 *
 * 契约（关键在 query，而不是 submit）：
 *   - submit(req)：提交一次外部效果，使用 `idempotencyKey` 作为跨 attempt 不变的去重键；
 *     不可幂等写（`EffectDelivery.Reconcile`）在结果未知时**不得自动重发**——由恢复器先 query；
 *   - query(key)：返回 `Executed(resultDigest)` / `NotExecuted` / `Unknown(reason)`。
 *     恢复器按回执决定记结果、允许重试（仅 NotExecuted）或保持待人工决议（Unknown）。
 *
 * 参考实现（内存 / 文件）只用于单机演示与测试，**不代表生产存储的原子性**：
 *   - 外部执行与本地回执写入不是同一事务，崩溃可能落在二者之间；此时 query 返回
 *     `NotExecuted`（回执未写），调用方必须把该情况当作“可能未执行”并允许重试；
 *   - 真正不可逆的外部服务应提供自己的回执查询 API，接到本端口上。
 */
package cactor_agent

import std.collection.*
import std.fs.*
import std.sync.*
import cactor_foundation.hashing.{sha256, toHex}

/** 一次工具请求（不含提示词/完整参数原文，只有摘要） */
public class ToolRequest <: ToString {
    public let idempotencyKey: String
    public let toolName: String
    public let argsDigest: String
    /** 实际交给执行器的载荷（参考实现里只用于计算确定性结果摘要） */
    public let payload: String
    public let delivery: EffectDelivery

    public init(idempotencyKey: String, toolName: String, argsDigest: String, payload: String,
        delivery: EffectDelivery) {
        if (idempotencyKey.isEmpty() || toolName.isEmpty() || argsDigest.isEmpty()) {
            throw AgentException("工具请求的 idempotencyKey / toolName / argsDigest 不能为空")
        }
        this.idempotencyKey = idempotencyKey
        this.toolName = toolName
        this.argsDigest = argsDigest
        this.payload = payload
        this.delivery = delivery
    }

    public func toString(): String {
        "ToolRequest(${toolName} key=${idempotencyKey} ${delivery.toString()})"
    }
}

/** 查询某幂等键的外部执行结果 */
public enum ToolOutcome <: ToString {
    /** 已执行，附带结果摘要 */
    | Executed(String)
    /** 可证明未执行（才允许重新提交） */
    | NotExecuted
    /** 无法证明：保持待人工决议，不得自动重发 */
    | Unknown(String)

    public func toString(): String {
        match (this) {
            case Executed(d) => "Executed(${d})"
            case NotExecuted => "NotExecuted"
            case Unknown(r) => "Unknown(${r})"
        }
    }
}

/** 外部工具端口（模型调用等同一形状的副作用也走这里，由适配器实现） */
public interface ToolPort {
    /**
     * 提交一次外部效果。实现方按 `idempotencyKey` 去重；抛异常表示“本次提交失败”，
     * 未知结果应直接抛出而不是伪装成功（恢复器会按 query 判定）。
     */
    func submit(request: ToolRequest): Unit

    /** 按幂等键查询：Executed / NotExecuted / Unknown */
    func query(idempotencyKey: String): ToolOutcome
}

/** 去掉首尾 ASCII 空白（回执文件以换行结尾） */
func trimLine(s: String): String {
    var start = 0
    var end = s.size
    while (start < end && (s[start] == 32u8 || s[start] == 10u8 || s[start] == 13u8 || s[start] == 9u8)) {
        start++
    }
    while (end > start && (s[end - 1] == 32u8 || s[end - 1] == 10u8 || s[end - 1] == 13u8 || s[end - 1] == 9u8)) {
        end--
    }
    s[start..end]
}

/** 一次工具请求的确定性结果摘要（参考实现用，测试可复算） */
public func toolResultDigest(request: ToolRequest): String {
    toHex(sha256("${request.toolName}|${request.argsDigest}|${request.payload}".toArray()))
}

/** 内存参考实现：记录提交次数与回执，可注入“下一次提交失败/查询未知” */
public class MemoryToolPort <: ToolPort {
    private let mutex = Mutex()
    private let receipts = HashMap<String, String>()
    private let submissionsLog = ArrayList<String>()
    private var executions = true
    private var failNext: Int64 = 0
    private var queryUnknown: Bool = false

    public init(executions!: Bool = true) {
        this.executions = executions
    }

    public func submit(request: ToolRequest): Unit {
        synchronized(mutex) {
            submissionsLog.add(request.idempotencyKey)
            if (failNext > 0) {
                failNext--
                throw AgentException("模拟工具提交失败（key=${request.idempotencyKey}）")
            }
            if (executions) {
                receipts[request.idempotencyKey] = toolResultDigest(request)
            }
        }
    }

    public func query(idempotencyKey: String): ToolOutcome {
        synchronized(mutex) {
            if (queryUnknown) {
                return ToolOutcome.Unknown("模拟查询不可用")
            }
            match (receipts.get(idempotencyKey)) {
                case Some(d) => ToolOutcome.Executed(d)
                case None => ToolOutcome.NotExecuted
            }
        }
    }

    /** 提交日志（含失败与重复，按顺序） */
    public func submissions(): Array<String> {
        synchronized(mutex) { submissionsLog.toArray() }
    }

    public func submissionCount(): Int64 {
        synchronized(mutex) { submissionsLog.size }
    }

    public func hasReceipt(idempotencyKey: String): Bool {
        synchronized(mutex) { receipts.contains(idempotencyKey) }
    }

    public func receipt(idempotencyKey: String): Option<String> {
        synchronized(mutex) { receipts.get(idempotencyKey) }
    }

    /** 让接下来 n 次提交抛异常（模拟执行器故障） */
    public func failNextSubmissions(n: Int64): Unit {
        synchronized(mutex) { failNext = n }
    }

    /** 让 query 返回 Unknown（模拟回执服务不可用） */
    public func setQueryUnknown(unknown: Bool): Unit {
        synchronized(mutex) { queryUnknown = unknown }
    }
}

/**
 * 文件参考实现：回执按幂等键落盘（`<base>/<hex(key)>.receipt`），提交日志追加到
 * `<base>/submissions.log`。跨进程恢复时 query 读回执，因此“已执行但本地未记账”可被判为 Executed。
 * 回执用临时文件 + 直接写（非事务）；崩溃落在执行与回执之间时 query 判 NotExecuted，属文档化边界。
 */
public class FileToolPort <: ToolPort {
    private let base: String
    private let mutex = Mutex()
    private var executions = true
    private var failNext: Int64 = 0
    private var queryUnknown: Bool = false

    public init(basePath: String, executions!: Bool = true) {
        this.base = basePath
        this.executions = executions
        if (!exists(basePath)) {
            Directory.create(basePath, recursive: true)
        }
    }

    private func keyName(key: String): String {
        toHex(key.toArray())
    }

    private func receiptPath(key: String): String {
        "${base}/${keyName(key)}.receipt"
    }

    public func submit(request: ToolRequest): Unit {
        synchronized(mutex) {
            // 提交日志先记（用于观察重复提交；失败/重复也计入）
            let log = File("${base}/submissions.log", OpenMode.Append)
            try {
                log.write("${request.idempotencyKey}\n".toArray())
            } finally {
                log.close()
            }
            if (failNext > 0) {
                failNext--
                throw AgentException("模拟工具提交失败（key=${request.idempotencyKey}）")
            }
            if (!executions) {
                return
            }
            // 已有回执：幂等返回，不重复执行
            if (exists(receiptPath(request.idempotencyKey))) {
                return
            }
            let digest = toolResultDigest(request)
            File.writeTo(receiptPath(request.idempotencyKey), "${digest}\n".toArray())
        }
    }

    public func query(idempotencyKey: String): ToolOutcome {
        synchronized(mutex) {
            if (queryUnknown) {
                return ToolOutcome.Unknown("模拟回执服务不可用")
            }
            let path = receiptPath(idempotencyKey)
            if (!exists(path)) {
                return ToolOutcome.NotExecuted
            }
            let text = trimLine(String.fromUtf8(File.readFrom(path)))
            if (text.isEmpty()) {
                return ToolOutcome.Unknown("回执内容为空")
            }
            ToolOutcome.Executed(text)
        }
    }

    public func failNextSubmissions(n: Int64): Unit {
        synchronized(mutex) { failNext = n }
    }

    public func setQueryUnknown(unknown: Bool): Unit {
        synchronized(mutex) { queryUnknown = unknown }
    }
}
