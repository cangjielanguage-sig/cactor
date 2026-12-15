/*
 * CActor Agent - 运行层异常（计划 20261213 §4.2）
 */
package cactor_agent

/** 运行层异常基类 */
public open class AgentException <: Exception {
    public init(message: String) {
        super(message)
    }
}

/** 运行不存在 */
public class RunNotFoundException <: AgentException {
    public init(runId: String) {
        super("运行 ${runId} 不存在")
    }
}

/** 运行已存在（重复创建相同 runId 且内容相同应返回原运行，这里只用于异常路径） */
public class RunAlreadyExistsException <: AgentException {
    public init(runId: String) {
        super("运行 ${runId} 已存在")
    }
}

/**
 * 创建冲突：同一 `(tenant, clientRequestId)` 已存在但输入摘要不同（§4.2 第 1 条）。
 * 同键同输入应幂等返回原 runId，不抛此异常。
 */
public class RunRequestConflictException <: AgentException {
    public init(tenant: String, clientRequestId: String, existingDigest: String, incomingDigest: String) {
        super("(${tenant}, ${clientRequestId}) 已创建且输入摘要不同：已有 ${existingDigest}，请求 ${incomingDigest}")
    }
}

/** 跨租户访问被拒绝（§4.2 第 11 条） */
public class TenantMismatchException <: AgentException {
    public init(expected: String, actual: String) {
        super("租户隔离：运行属于 ${expected}，访问方为 ${actual}")
    }
}

/** 非法状态转换 / 终态拒绝复活 */
public class InvalidRunTransitionException <: AgentException {
    public init(message: String) {
        super(message)
    }
}

/** 旧 attempt 提交结果（已被更新的 attempt 取代） */
public class StaleAttemptException <: AgentException {
    public init(message: String) {
        super(message)
    }
}

/** 重复效果请求 / 重复完成 / 重复补偿（同一 stepId+effectIndex 只允许一次效果与一次补偿） */
public class DuplicateEffectException <: AgentException {
    public init(message: String) {
        super(message)
    }
}

/** 审批无效（未批准 / 过期 / 主体 / 参数摘要 / 策略版本不符 / 已撤销） */
public class ApprovalInvalidException <: AgentException {
    public init(message: String) {
        super(message)
    }
}

/** 预算不足（预留或结算差额超出可用额度） */
public class BudgetExceededException <: AgentException {
    public init(message: String) {
        super(message)
    }
}

/** 预留不存在或已结算/已释放 */
public class UnknownReservationException <: AgentException {
    public init(message: String) {
        super(message)
    }
}

/** 事件编解码失败（持久化日志损坏或版本不符） */
public class RunEventCodecException <: AgentException {
    public init(message: String) {
        super(message)
    }
}
