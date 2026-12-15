/*
 * CActor Agent - RunEvent 持久化编码（计划 20261213 §4.2 第 12 条：只记录摘要与决策）
 *
 * 格式 v1（文本，确定性、可审阅）：
 *   v1|<事件类型名>|<字段1>|<字段2>...
 * 字段编码：
 *   String  -> <UTF-8 字节数>:<原始字节>（带长度前缀，内容里出现 '|' / ':' 不歧义）
 *   Int64   -> 十进制（可带负号）
 *   Bool    -> 1 / 0
 *   EffectDelivery -> at-most-once / idempotent / reconcile
 *
 * 严格解码：版本不符、类型名未知、字段数/分隔符/长度越界、整数非法、UTF-8 非法都抛
 * `RunEventCodecException`，不静默跳过（事件日志是权威，损坏必须显式失败）。
 */
package cactor_agent

import std.collection.*

let RUN_EVENT_FORMAT_VERSION = "v1"

/** 事件编码器 */
class EventEncoder {
    private let sb = StringBuilder()
    private var started = false

    init() {}

    private func sep(): Unit {
        sb.append("|")
    }

    func token(value: String): EventEncoder {
        if (started) {
            sep()
        }
        started = true
        sb.append(value)
        this
    }

    func str(value: String): EventEncoder {
        sep()
        let bytes = value.toArray()
        sb.append(bytes.size.toString())
        sb.append(":")
        sb.append(value)
        this
    }

    func num(value: Int64): EventEncoder {
        sep()
        sb.append(value.toString())
        this
    }

    func flag(value: Bool): EventEncoder {
        sep()
        sb.append(if (value) { "1" } else { "0" })
        this
    }

    func delivery(value: EffectDelivery): EventEncoder {
        sep()
        sb.append(value.toString())
        this
    }

    func finish(): String {
        sb.toString()
    }
}

/** 事件解码游标（按字节，字符串带长度前缀） */
class EventDecoder {
    private let data: Array<UInt8>
    private var pos: Int64 = 0

    init(text: String) {
        this.data = text.toArray()
    }

    func atEnd(): Bool {
        pos >= data.size
    }

    private func peek(): UInt8 {
        if (pos >= data.size) {
            throw RunEventCodecException("事件编码意外结束（位置 ${pos}）")
        }
        data[pos]
    }

    private func isDigit(b: UInt8): Bool {
        b >= 48u8 && b <= 57u8
    }

    /** 读取一个 token（直到 '|' 或结尾） */
    func token(): String {
        let start = pos
        while (pos < data.size && data[pos] != 124u8) {
            pos++
        }
        let out = data[start..pos].clone()
        if (pos < data.size) {
            pos++
        }
        try {
            String.fromUtf8(out)
        } catch (_: Exception) {
            throw RunEventCodecException("事件 token 不是合法 UTF-8")
        }
    }

    /** 读取数字（直到 '|' 或结尾） */
    func num(): Int64 {
        let text = token()
        var value: Int64 = 0
        var negative = false
        var i: Int64 = 0
        if (!text.isEmpty() && text[0] == 45u8) {
            negative = true
            i = 1
        }
        if (i >= text.size) {
            throw RunEventCodecException("事件数字字段为空")
        }
        let bytes = text.toArray()
        while (i < bytes.size) {
            let b = bytes[i]
            if (!isDigit(b)) {
                throw RunEventCodecException("事件数字字段非法: ${text}")
            }
            // 溢出由编译器检查，超范围会抛异常：统一转成编码异常
            value = value * 10 + Int64(b - 48u8)
            i++
        }
        if (negative) {
            -value
        } else {
            value
        }
    }

    func flag(): Bool {
        let t = token()
        match (t) {
            case "1" => true
            case "0" => false
            case _ => throw RunEventCodecException("事件布尔字段非法: ${t}")
        }
    }

    func delivery(): EffectDelivery {
        let t = token()
        match (t) {
            case "at-most-once" => EffectDelivery.AtMostOnce
            case "idempotent" => EffectDelivery.Idempotent
            case "reconcile" => EffectDelivery.Reconcile
            case _ => throw RunEventCodecException("事件投递语义非法: ${t}")
        }
    }

    /** 读取带长度前缀的字符串 */
    func str(): String {
        if (atEnd()) {
            throw RunEventCodecException("事件编码意外结束（缺字符串长度）")
        }
        var length: Int64 = 0
        var digits: Int64 = 0
        while (pos < data.size && isDigit(data[pos])) {
            length = length * 10 + Int64(data[pos] - 48u8)
            pos++
            digits++
        }
        if (digits == 0) {
            throw RunEventCodecException("字符串字段缺少长度前缀（位置 ${pos}）")
        }
        if (pos >= data.size || data[pos] != 58u8) {
            throw RunEventCodecException("字符串长度之后缺少 ':'（位置 ${pos}）")
        }
        pos++
        if (length < 0 || pos + length > data.size) {
            throw RunEventCodecException("字符串长度 ${length} 越界（剩余 ${data.size - pos}）")
        }
        let out = data[pos..(pos + length)].clone()
        pos += length
        // 字段之间必须有 '|' 或已到结尾
        if (pos < data.size) {
            if (data[pos] != 124u8) {
                throw RunEventCodecException("字符串字段之后缺少 '|'（位置 ${pos}）")
            }
            pos++
        }
        try {
            String.fromUtf8(out)
        } catch (_: Exception) {
            throw RunEventCodecException("字符串字段不是合法 UTF-8")
        }
    }

    func end(): Unit {
        if (!atEnd()) {
            throw RunEventCodecException("事件编码尾部有多余 ${data.size - pos} 字节")
        }
    }
}

/** 把事件编码为持久化文本 */
public func encodeRunEvent(event: RunEvent): String {
    let e = EventEncoder().token(RUN_EVENT_FORMAT_VERSION).token(event.kindName())
    match (event) {
        case RunCreated(runId, tenant, client, digest, ver, parent, trace, budget, deadline) =>
            e.str(runId).str(tenant).str(client).str(digest).num(ver).str(parent).str(trace).num(budget).num(deadline)
        case RunAdmitted | RunStarted => ()
        case StepStarted(stepId, attempt, inputDigest, policyVersion, ceiling, deadline) =>
            e.str(stepId).num(attempt).str(inputDigest).num(policyVersion).num(ceiling).num(deadline)
        case StepCompleted(stepId, attempt, outputDigest, costUsed) =>
            e.str(stepId).num(attempt).str(outputDigest).num(costUsed)
        case StepFailed(stepId, attempt, reason) => e.str(stepId).num(attempt).str(reason)
        case CostReserved(reservationId, stepId, amount) => e.str(reservationId).str(stepId).num(amount)
        case CostSettled(reservationId, actual) => e.str(reservationId).num(actual)
        case CostReleased(reservationId, reason) => e.str(reservationId).str(reason)
        case BudgetAdjusted(total, reason) => e.num(total).str(reason)
        case ToolRequested(stepId, index, attempt, tool, args, delivery, key) =>
            e.str(stepId).num(index).num(attempt).str(tool).str(args).delivery(delivery).str(key)
        case ToolCompleted(stepId, index, attempt, digest) =>
            e.str(stepId).num(index).num(attempt).str(digest)
        case ToolFailed(stepId, index, attempt, reason, retryable) =>
            e.str(stepId).num(index).num(attempt).str(reason).flag(retryable)
        case ToolOutcomeUnknown(stepId, index, attempt, reason) =>
            e.str(stepId).num(index).num(attempt).str(reason)
        case ToolReconciled(stepId, index, attempt, executed, digest) =>
            e.str(stepId).num(index).num(attempt).flag(executed).str(digest)
        case ApprovalRequested(id, stepId, scope, subject, params, policy, expires) =>
            e.str(id).str(stepId).str(scope).str(subject).str(params).num(policy).num(expires)
        case ApprovalGranted(id, approver, params) => e.str(id).str(approver).str(params)
        case ApprovalDenied(id, approver, reason) => e.str(id).str(approver).str(reason)
        case ApprovalRevoked(id, reason) => e.str(id).str(reason)
        case ChildStarted(id) => e.str(id)
        case ChildCompleted(id) => e.str(id)
        case CancelRequested(reason) => e.str(reason)
        case CompensationRequested(stepId, index, tool, args, key) =>
            e.str(stepId).num(index).str(tool).str(args).str(key)
        case CompensationCompleted(stepId, index, digest) => e.str(stepId).num(index).str(digest)
        case CompensationFailed(stepId, index, reason, retryable) =>
            e.str(stepId).num(index).str(reason).flag(retryable)
        case CompensationOutcomeUnknown(stepId, index, reason) => e.str(stepId).num(index).str(reason)
        case CompensationReconciled(stepId, index, executed, digest) =>
            e.str(stepId).num(index).flag(executed).str(digest)
        case RunCompleted(digest) => e.str(digest)
        case RunFailed(digest) => e.str(digest)
        case RunCancelled(digest) => e.str(digest)
    }
    e.finish()
}

/** 从持久化文本严格解码事件 */
public func decodeRunEvent(text: String): RunEvent {
    let d = EventDecoder(text)
    let version = d.token()
    if (version != RUN_EVENT_FORMAT_VERSION) {
        throw RunEventCodecException("不支持的运行事件格式版本 ${version}（本端 ${RUN_EVENT_FORMAT_VERSION}）")
    }
    let kind = d.token()
    let event = match (kind) {
        case "RunCreated" =>
            RunCreated(d.str(), d.str(), d.str(), d.str(), d.num(), d.str(), d.str(), d.num(), d.num())
        case "RunAdmitted" => RunAdmitted
        case "RunStarted" => RunStarted
        case "StepStarted" => StepStarted(d.str(), d.num(), d.str(), d.num(), d.num(), d.num())
        case "StepCompleted" => StepCompleted(d.str(), d.num(), d.str(), d.num())
        case "StepFailed" => StepFailed(d.str(), d.num(), d.str())
        case "CostReserved" => CostReserved(d.str(), d.str(), d.num())
        case "CostSettled" => CostSettled(d.str(), d.num())
        case "CostReleased" => CostReleased(d.str(), d.str())
        case "BudgetAdjusted" => BudgetAdjusted(d.num(), d.str())
        case "ToolRequested" => ToolRequested(d.str(), d.num(), d.num(), d.str(), d.str(), d.delivery(), d.str())
        case "ToolCompleted" => ToolCompleted(d.str(), d.num(), d.num(), d.str())
        case "ToolFailed" => ToolFailed(d.str(), d.num(), d.num(), d.str(), d.flag())
        case "ToolOutcomeUnknown" => ToolOutcomeUnknown(d.str(), d.num(), d.num(), d.str())
        case "ToolReconciled" => ToolReconciled(d.str(), d.num(), d.num(), d.flag(), d.str())
        case "ApprovalRequested" =>
            ApprovalRequested(d.str(), d.str(), d.str(), d.str(), d.str(), d.num(), d.num())
        case "ApprovalGranted" => ApprovalGranted(d.str(), d.str(), d.str())
        case "ApprovalDenied" => ApprovalDenied(d.str(), d.str(), d.str())
        case "ApprovalRevoked" => ApprovalRevoked(d.str(), d.str())
        case "ChildStarted" => ChildStarted(d.str())
        case "ChildCompleted" => ChildCompleted(d.str())
        case "CancelRequested" => CancelRequested(d.str())
        case "CompensationRequested" => CompensationRequested(d.str(), d.num(), d.str(), d.str(), d.str())
        case "CompensationCompleted" => CompensationCompleted(d.str(), d.num(), d.str())
        case "CompensationFailed" => CompensationFailed(d.str(), d.num(), d.str(), d.flag())
        case "CompensationOutcomeUnknown" => CompensationOutcomeUnknown(d.str(), d.num(), d.str())
        case "CompensationReconciled" => CompensationReconciled(d.str(), d.num(), d.flag(), d.str())
        case "RunCompleted" => RunCompleted(d.str())
        case "RunFailed" => RunFailed(d.str())
        case "RunCancelled" => RunCancelled(d.str())
        case _ => throw RunEventCodecException("未知的运行事件类型 ${kind}")
    }
    d.end()
    event
}
