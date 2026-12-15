/*
 * CActor Agent - 运行模型与纯归约器（计划 20261213 §4.2）
 *
 * 事件是唯一权威：`RunSnapshot` 只能由 `RunReducer` 归约事件得到，重放只执行纯归约，
 * 不触发任何副作用（恢复器不调用 ToolPort.submit，只 query）。
 *
 * 状态机（§4.1）：
 *   Created → Admitted → Running ↔ WaitingTool / WaitingApproval / WaitingChild
 *                       → Cancelling → Cancelled
 *                       → NeedsReconciliation → Running / Cancelling
 *   → Completed / Failed / Cancelled（终态单次写入；之后只接受迟到费用与补偿事件）
 *
 * 关键前置校验（每条都在 `RunReducer` 的同一 apply 中强制）：
 *   - 步骤/效果旧 attempt 结果被拒（StaleAttemptException）；重试只允许经
 *     `ToolFailed(retryable=true)` 或对账 `ReconciledNotExecuted` 后 attempt+1；
 *   - 幂等键由 `tenant|runId|stepId|effectIndex` 派生（补偿加 `comp|` 前缀），跨 attempt 不变，
 *     事件持久化该键，恢复时无需重算；
 *   - 审批绑定主体/参数摘要/策略版本/有效期；任一不符或撤销即拒绝执行，参数变化须重新审批；
 *   - 取消完成要求无 Requested/Unknown 效果；迟到费用在终态仍入账；
 *   - 终态后除迟到费用对账与补偿事件外一律拒绝（迟到成功不能复活）。
 */
package cactor_agent

import std.collection.*

/** 效果的投递语义（不可幂等写遇到未知结果必须对账，不得自动重发） */
public enum EffectDelivery <: ToString & Equatable<EffectDelivery> {
    /** 只读或可安全重试 */
    | AtMostOnce
    /** 可幂等写：复用幂等键 */
    | Idempotent
    /** 不可幂等写：未知结果转对账，禁止自动重发 */
    | Reconcile

    public func toString(): String {
        match (this) {
            case AtMostOnce => "at-most-once"
            case Idempotent => "idempotent"
            case Reconcile => "reconcile"
        }
    }

    public operator func ==(other: EffectDelivery): Bool {
        toString() == other.toString()
    }

    public operator func !=(other: EffectDelivery): Bool {
        !(this == other)
    }
}

/** 运行状态 */
public enum RunState <: ToString & Equatable<RunState> {
    | Created
    | Admitted
    | Running
    | WaitingTool
    | WaitingApproval
    | WaitingChild
    | Cancelling
    | NeedsReconciliation
    | Completed
    | Failed
    | Cancelled

    public func toString(): String {
        match (this) {
            case Created => "Created"
            case Admitted => "Admitted"
            case Running => "Running"
            case WaitingTool => "WaitingTool"
            case WaitingApproval => "WaitingApproval"
            case WaitingChild => "WaitingChild"
            case Cancelling => "Cancelling"
            case NeedsReconciliation => "NeedsReconciliation"
            case Completed => "Completed"
            case Failed => "Failed"
            case Cancelled => "Cancelled"
        }
    }

    public func isTerminal(): Bool {
        match (this) {
            case Completed | Failed | Cancelled => true
            case _ => false
        }
    }

    public operator func ==(other: RunState): Bool {
        toString() == other.toString()
    }

    public operator func !=(other: RunState): Bool {
        !(this == other)
    }
}

/** 步骤状态 */
public enum StepStatus <: ToString & Equatable<StepStatus> {
    | Started
    | Completed
    | Failed

    public func toString(): String {
        match (this) {
            case Started => "Started"
            case Completed => "Completed"
            case Failed => "Failed"
        }
    }

    public operator func ==(other: StepStatus): Bool {
        toString() == other.toString()
    }

    public operator func !=(other: StepStatus): Bool {
        !(this == other)
    }
}

/** 步骤最新状态（含 attempt 与预算天花板） */
public class StepState <: ToString {
    public let stepId: String
    public let attempt: Int64
    public let inputDigest: String
    public let policyVersion: Int64
    public let costCeiling: Int64
    public let deadlineAt: Int64
    public let status: StepStatus
    public let outputDigest: String
    public let reason: String

    public init(stepId: String, attempt: Int64, inputDigest: String, policyVersion: Int64, costCeiling: Int64,
        deadlineAt: Int64, status: StepStatus, outputDigest: String, reason: String) {
        this.stepId = stepId
        this.attempt = attempt
        this.inputDigest = inputDigest
        this.policyVersion = policyVersion
        this.costCeiling = costCeiling
        this.deadlineAt = deadlineAt
        this.status = status
        this.outputDigest = outputDigest
        this.reason = reason
    }

    public func toString(): String {
        "Step(${stepId}#${attempt} ${status.toString()})"
    }
}

/** 效果状态 */
public enum EffectStatus <: ToString & Equatable<EffectStatus> {
    | Requested
    | Completed
    | Failed
    | Unknown
    | ReconciledExecuted
    | ReconciledNotExecuted

    public func toString(): String {
        match (this) {
            case Requested => "Requested"
            case Completed => "Completed"
            case Failed => "Failed"
            case Unknown => "Unknown"
            case ReconciledExecuted => "ReconciledExecuted"
            case ReconciledNotExecuted => "ReconciledNotExecuted"
        }
    }

    public func isExecuted(): Bool {
        match (this) {
            case Completed | ReconciledExecuted => true
            case _ => false
        }
    }

    public func isPending(): Bool {
        match (this) {
            case Requested | Unknown => true
            case _ => false
        }
    }

    public operator func ==(other: EffectStatus): Bool {
        toString() == other.toString()
    }

    public operator func !=(other: EffectStatus): Bool {
        !(this == other)
    }
}

/** 一个外部效果的最新状态 */
public class EffectState <: ToString {
    public let stepId: String
    public let effectIndex: Int64
    public let attempt: Int64
    public let toolName: String
    public let argsDigest: String
    public let delivery: EffectDelivery
    public let idempotencyKey: String
    public let status: EffectStatus
    public let resultDigest: String
    public let reason: String
    public let retryable: Bool

    public init(stepId: String, effectIndex: Int64, attempt: Int64, toolName: String, argsDigest: String,
        delivery: EffectDelivery, idempotencyKey: String, status: EffectStatus, resultDigest: String,
        reason: String, retryable: Bool) {
        this.stepId = stepId
        this.effectIndex = effectIndex
        this.attempt = attempt
        this.toolName = toolName
        this.argsDigest = argsDigest
        this.delivery = delivery
        this.idempotencyKey = idempotencyKey
        this.status = status
        this.resultDigest = resultDigest
        this.reason = reason
        this.retryable = retryable
    }

    public func toString(): String {
        "Effect(${stepId}#${effectIndex}:${attempt} ${toolName} ${delivery.toString()} ${status.toString()})"
    }
}

/** 审批状态 */
public enum ApprovalStatus <: ToString & Equatable<ApprovalStatus> {
    | Requested
    | Granted
    | Denied
    | Revoked

    public func toString(): String {
        match (this) {
            case Requested => "Requested"
            case Granted => "Granted"
            case Denied => "Denied"
            case Revoked => "Revoked"
        }
    }

    public operator func ==(other: ApprovalStatus): Bool {
        toString() == other.toString()
    }

    public operator func !=(other: ApprovalStatus): Bool {
        !(this == other)
    }
}

/** 一条审批记录（绑定主体、参数摘要、策略版本、有效期） */
public class ApprovalRecord <: ToString {
    public let approvalId: String
    public let stepId: String
    public let scope: String
    public let subject: String
    public let paramsDigest: String
    public let policyVersion: Int64
    public let expiresAt: Int64
    public let status: ApprovalStatus
    public let approver: String
    public let reason: String

    public init(approvalId: String, stepId: String, scope: String, subject: String, paramsDigest: String,
        policyVersion: Int64, expiresAt: Int64, status: ApprovalStatus, approver: String, reason: String) {
        this.approvalId = approvalId
        this.stepId = stepId
        this.scope = scope
        this.subject = subject
        this.paramsDigest = paramsDigest
        this.policyVersion = policyVersion
        this.expiresAt = expiresAt
        this.status = status
        this.approver = approver
        this.reason = reason
    }

    public func toString(): String {
        "Approval(${approvalId} ${scope} subject=${subject} ${status.toString()} expires=${expiresAt})"
    }
}

/** 子运行登记 */
public class ChildState <: ToString {
    public let childRunId: String
    public let completed: Bool

    public init(childRunId: String, completed: Bool) {
        this.childRunId = childRunId
        this.completed = completed
    }

    public func toString(): String {
        "Child(${childRunId} completed=${completed})"
    }
}

/** 补偿状态 */
public enum CompensationStatus <: ToString & Equatable<CompensationStatus> {
    | Requested
    | Completed
    | Failed
    | Unknown
    | ReconciledExecuted
    | ReconciledNotExecuted

    public func toString(): String {
        match (this) {
            case Requested => "Requested"
            case Completed => "Completed"
            case Failed => "Failed"
            case Unknown => "Unknown"
            case ReconciledExecuted => "ReconciledExecuted"
            case ReconciledNotExecuted => "ReconciledNotExecuted"
        }
    }

    public operator func ==(other: CompensationStatus): Bool {
        toString() == other.toString()
    }

    public operator func !=(other: CompensationStatus): Bool {
        !(this == other)
    }
}

/** 一条补偿记录（效果至多补偿一次；独立幂等键） */
public class CompensationState <: ToString {
    public let stepId: String
    public let effectIndex: Int64
    public let compensationTool: String
    public let argsDigest: String
    public let idempotencyKey: String
    public let status: CompensationStatus
    public let resultDigest: String
    public let reason: String
    public let retryable: Bool

    public init(stepId: String, effectIndex: Int64, compensationTool: String, argsDigest: String,
        idempotencyKey: String, status: CompensationStatus, resultDigest: String, reason: String,
        retryable: Bool) {
        this.stepId = stepId
        this.effectIndex = effectIndex
        this.compensationTool = compensationTool
        this.argsDigest = argsDigest
        this.idempotencyKey = idempotencyKey
        this.status = status
        this.resultDigest = resultDigest
        this.reason = reason
        this.retryable = retryable
    }

    public func toString(): String {
        "Compensation(${stepId}#${effectIndex} ${compensationTool} ${status.toString()})"
    }
}

/** 创建运行的规格 */
public class RunSpec <: ToString {
    public let tenant: String
    public let clientRequestId: String
    public let workflowVersion: Int64
    public let parentRunId: String
    public let traceId: String
    public let totalBudget: Int64
    public let deadlineAt: Int64

    public init(tenant: String, clientRequestId: String, workflowVersion: Int64,
        parentRunId!: String = "", traceId!: String = "", totalBudget!: Int64 = 0, deadlineAt!: Int64 = 0) {
        if (tenant.isEmpty()) {
            throw AgentException("tenant 不能为空")
        }
        if (clientRequestId.isEmpty()) {
            throw AgentException("clientRequestId 不能为空")
        }
        if (workflowVersion <= 0) {
            throw AgentException("workflowVersion 必须为正: ${workflowVersion}")
        }
        if (totalBudget < 0) {
            throw AgentException("totalBudget 不能为负: ${totalBudget}")
        }
        if (deadlineAt < 0) {
            throw AgentException("deadlineAt 不能为负: ${deadlineAt}")
        }
        this.tenant = tenant
        this.clientRequestId = clientRequestId
        this.workflowVersion = workflowVersion
        this.parentRunId = parentRunId
        this.traceId = traceId
        this.totalBudget = totalBudget
        this.deadlineAt = deadlineAt
    }

    public func toString(): String {
        "RunSpec(${tenant}/${clientRequestId} v${workflowVersion} budget=${totalBudget})"
    }
}

/**
 * 运行事件（唯一权威日志）。
 *
 * 编号只在代码内；持久化用 `codec.cj` 的文本字段编码（带类型名，删除/新增字段必须升格式版本）。
 */
public enum RunEvent <: ToString {
    /** runId, tenant, clientRequestId, inputDigest, workflowVersion, parentRunId, traceId, totalBudget, deadlineAt */
    | RunCreated(String, String, String, String, Int64, String, String, Int64, Int64)
    | RunAdmitted
    | RunStarted
    /** stepId, attempt, inputDigest, policyVersion, costCeiling, deadlineAt */
    | StepStarted(String, Int64, String, Int64, Int64, Int64)
    /** stepId, attempt, outputDigest, costUsed */
    | StepCompleted(String, Int64, String, Int64)
    | StepFailed(String, Int64, String)
    | CostReserved(String, String, Int64)
    | CostSettled(String, Int64)
    | CostReleased(String, String)
    | BudgetAdjusted(Int64, String)
    /** stepId, effectIndex, attempt, toolName, argsDigest, delivery, idempotencyKey */
    | ToolRequested(String, Int64, Int64, String, String, EffectDelivery, String)
    | ToolCompleted(String, Int64, Int64, String)
    | ToolFailed(String, Int64, Int64, String, Bool)
    | ToolOutcomeUnknown(String, Int64, Int64, String)
    | ToolReconciled(String, Int64, Int64, Bool, String)
    /** approvalId, stepId, scope, subject, paramsDigest, policyVersion, expiresAt */
    | ApprovalRequested(String, String, String, String, String, Int64, Int64)
    | ApprovalGranted(String, String, String)
    | ApprovalDenied(String, String, String)
    | ApprovalRevoked(String, String)
    | ChildStarted(String)
    | ChildCompleted(String)
    | CancelRequested(String)
    /** stepId, effectIndex, compensationTool, argsDigest, idempotencyKey */
    | CompensationRequested(String, Int64, String, String, String)
    | CompensationCompleted(String, Int64, String)
    | CompensationFailed(String, Int64, String, Bool)
    | CompensationOutcomeUnknown(String, Int64, String)
    | CompensationReconciled(String, Int64, Bool, String)
    | RunCompleted(String)
    | RunFailed(String)
    | RunCancelled(String)

    /** 事件类型名（日志与观测用，不随内容变化） */
    public func kindName(): String {
        match (this) {
            case RunCreated(_, _, _, _, _, _, _, _, _) => "RunCreated"
            case RunAdmitted => "RunAdmitted"
            case RunStarted => "RunStarted"
            case StepStarted(_, _, _, _, _, _) => "StepStarted"
            case StepCompleted(_, _, _, _) => "StepCompleted"
            case StepFailed(_, _, _) => "StepFailed"
            case CostReserved(_, _, _) => "CostReserved"
            case CostSettled(_, _) => "CostSettled"
            case CostReleased(_, _) => "CostReleased"
            case BudgetAdjusted(_, _) => "BudgetAdjusted"
            case ToolRequested(_, _, _, _, _, _, _) => "ToolRequested"
            case ToolCompleted(_, _, _, _) => "ToolCompleted"
            case ToolFailed(_, _, _, _, _) => "ToolFailed"
            case ToolOutcomeUnknown(_, _, _, _) => "ToolOutcomeUnknown"
            case ToolReconciled(_, _, _, _, _) => "ToolReconciled"
            case ApprovalRequested(_, _, _, _, _, _, _) => "ApprovalRequested"
            case ApprovalGranted(_, _, _) => "ApprovalGranted"
            case ApprovalDenied(_, _, _) => "ApprovalDenied"
            case ApprovalRevoked(_, _) => "ApprovalRevoked"
            case ChildStarted(_) => "ChildStarted"
            case ChildCompleted(_) => "ChildCompleted"
            case CancelRequested(_) => "CancelRequested"
            case CompensationRequested(_, _, _, _, _) => "CompensationRequested"
            case CompensationCompleted(_, _, _) => "CompensationCompleted"
            case CompensationFailed(_, _, _, _) => "CompensationFailed"
            case CompensationOutcomeUnknown(_, _, _) => "CompensationOutcomeUnknown"
            case CompensationReconciled(_, _, _, _) => "CompensationReconciled"
            case RunCompleted(_) => "RunCompleted"
            case RunFailed(_) => "RunFailed"
            case RunCancelled(_) => "RunCancelled"
        }
    }

    public func toString(): String {
        kindName()
    }
}

/** 运行命令（用户入口；与事件同形但 Finish/Fail 需要看当前状态再决定终态事件） */
public enum RunCommand <: ToString {
    | Create(RunSpec, String)
    | Admit
    | Start
    | StartStep(String, Int64, String, Int64, Int64, Int64)
    | CompleteStep(String, Int64, String, Int64)
    | FailStep(String, Int64, String)
    | ReserveCost(String, String, Int64)
    | SettleCost(String, Int64)
    | ReleaseCost(String, String)
    | AdjustBudget(Int64, String)
    | RequestTool(String, Int64, Int64, String, String, EffectDelivery, String)
    | CompleteTool(String, Int64, Int64, String)
    | FailTool(String, Int64, Int64, String, Bool)
    | MarkUnknown(String, Int64, Int64, String)
    | Reconcile(String, Int64, Int64, Bool, String)
    | RequestApproval(String, String, String, String, String, Int64, Int64)
    | Grant(String, String, String)
    | Deny(String, String, String)
    | Revoke(String, String)
    | StartChild(String)
    | CompleteChild(String)
    | Cancel(String)
    | RequestCompensation(String, Int64, String, String, String)
    | CompleteCompensation(String, Int64, String)
    | FailCompensation(String, Int64, String, Bool)
    | MarkCompensationUnknown(String, Int64, String)
    | ReconcileCompensation(String, Int64, Bool, String)
    /** 正常结束：cancelRequested 时落 RunCancelled，否则 RunCompleted(resultDigest) */
    | Finish(String)
    | Fail(String)

    public func kindName(): String {
        match (this) {
            case Create(_, _) => "Create"
            case Admit => "Admit"
            case Start => "Start"
            case StartStep(_, _, _, _, _, _) => "StartStep"
            case CompleteStep(_, _, _, _) => "CompleteStep"
            case FailStep(_, _, _) => "FailStep"
            case ReserveCost(_, _, _) => "ReserveCost"
            case SettleCost(_, _) => "SettleCost"
            case ReleaseCost(_, _) => "ReleaseCost"
            case AdjustBudget(_, _) => "AdjustBudget"
            case RequestTool(_, _, _, _, _, _, _) => "RequestTool"
            case CompleteTool(_, _, _, _) => "CompleteTool"
            case FailTool(_, _, _, _, _) => "FailTool"
            case MarkUnknown(_, _, _, _) => "MarkUnknown"
            case Reconcile(_, _, _, _, _) => "Reconcile"
            case RequestApproval(_, _, _, _, _, _, _) => "RequestApproval"
            case Grant(_, _, _) => "Grant"
            case Deny(_, _, _) => "Deny"
            case Revoke(_, _) => "Revoke"
            case StartChild(_) => "StartChild"
            case CompleteChild(_) => "CompleteChild"
            case Cancel(_) => "Cancel"
            case RequestCompensation(_, _, _, _, _) => "RequestCompensation"
            case CompleteCompensation(_, _, _) => "CompleteCompensation"
            case FailCompensation(_, _, _, _) => "FailCompensation"
            case MarkCompensationUnknown(_, _, _) => "MarkCompensationUnknown"
            case ReconcileCompensation(_, _, _, _) => "ReconcileCompensation"
            case Finish(_) => "Finish"
            case Fail(_) => "Fail"
        }
    }

    public func toString(): String {
        kindName()
    }
}

/** 带命令 ID 的命令信封：operationId 由调用方给出，用于 committed 级幂等（重复命令返回原回执） */
public class RunEnvelope <: ToString {
    public let commandId: String
    public let command: RunCommand

    public init(commandId: String, command: RunCommand) {
        if (commandId.isEmpty()) {
            throw AgentException("命令 commandId 不能为空（用于提交幂等）")
        }
        this.commandId = commandId
        this.command = command
    }

    public func toString(): String {
        "RunEnvelope(${commandId} ${command.kindName()})"
    }
}

/** 运行快照：事件纯归约结果 */
public class RunSnapshot <: ToString {
    public let runId: String
    public let tenant: String
    public let clientRequestId: String
    public let inputDigest: String
    public let workflowVersion: Int64
    public let parentRunId: String
    public let traceId: String
    public let deadlineAt: Int64
    public let revision: Int64
    public let state: RunState
    public let cost: CostAccount
    public let steps: Array<StepState>
    public let effects: Array<EffectState>
    public let approvals: Array<ApprovalRecord>
    public let children: Array<ChildState>
    public let compensations: Array<CompensationState>
    public let cancelRequested: Bool
    public let cancelReason: String
    public let terminalReason: String
    public let terminalDigest: String

    public init(runId: String, tenant: String, clientRequestId: String, inputDigest: String,
        workflowVersion: Int64, parentRunId: String, traceId: String, deadlineAt: Int64, revision: Int64,
        state: RunState, cost: CostAccount, steps: Array<StepState>, effects: Array<EffectState>,
        approvals: Array<ApprovalRecord>, children: Array<ChildState>,
        compensations: Array<CompensationState>, cancelRequested: Bool, cancelReason: String,
        terminalReason: String, terminalDigest: String) {
        this.runId = runId
        this.tenant = tenant
        this.clientRequestId = clientRequestId
        this.inputDigest = inputDigest
        this.workflowVersion = workflowVersion
        this.parentRunId = parentRunId
        this.traceId = traceId
        this.deadlineAt = deadlineAt
        this.revision = revision
        this.state = state
        this.cost = cost
        this.steps = steps
        this.effects = effects
        this.approvals = approvals
        this.children = children
        this.compensations = compensations
        this.cancelRequested = cancelRequested
        this.cancelReason = cancelReason
        this.terminalReason = terminalReason
        this.terminalDigest = terminalDigest
    }

    public func step(stepId: String): Option<StepState> {
        for (s in steps) {
            if (s.stepId == stepId) {
                return Some(s)
            }
        }
        None<StepState>
    }

    public func effect(stepId: String, effectIndex: Int64): Option<EffectState> {
        for (e in effects) {
            if (e.stepId == stepId && e.effectIndex == effectIndex) {
                return Some(e)
            }
        }
        None<EffectState>
    }

    public func approval(approvalId: String): Option<ApprovalRecord> {
        for (a in approvals) {
            if (a.approvalId == approvalId) {
                return Some(a)
            }
        }
        None<ApprovalRecord>
    }

    public func compensation(stepId: String, effectIndex: Int64): Option<CompensationState> {
        for (c in compensations) {
            if (c.stepId == stepId && c.effectIndex == effectIndex) {
                return Some(c)
            }
        }
        None<CompensationState>
    }

    /** 在途或未知的效果（取消完成必须为空） */
    public func pendingEffects(): Array<EffectState> {
        let out = ArrayList<EffectState>()
        for (e in effects) {
            if (e.status.isPending()) {
                out.add(e)
            }
        }
        out.toArray()
    }

    /** 仅可首次派发的效果（Requested）；Unknown 不得自动重发 */
    public func dispatchableEffects(): Array<EffectState> {
        let out = ArrayList<EffectState>()
        for (e in effects) {
            if (e.status == EffectStatus.Requested) {
                out.add(e)
            }
        }
        out.toArray()
    }

    public func unknownEffects(): Array<EffectState> {
        let out = ArrayList<EffectState>()
        for (e in effects) {
            if (e.status == EffectStatus.Unknown) {
                out.add(e)
            }
        }
        out.toArray()
    }

    public func pendingCompensations(): Array<CompensationState> {
        let out = ArrayList<CompensationState>()
        for (c in compensations) {
            if (c.status == CompensationStatus.Requested || c.status == CompensationStatus.Unknown) {
                out.add(c)
            }
        }
        out.toArray()
    }

    public func hasPendingEffects(): Bool {
        for (e in effects) {
            if (e.status.isPending()) {
                return true
            }
        }
        false
    }

    public func pendingApprovals(): Array<ApprovalRecord> {
        let out = ArrayList<ApprovalRecord>()
        for (a in approvals) {
            if (a.status == ApprovalStatus.Requested) {
                out.add(a)
            }
        }
        out.toArray()
    }

    public func toString(): String {
        "Run(${runId} ${state.toString()} rev=${revision} effects=${effects.size} ${cost.toString()})"
    }
}

/**
 * 审批使用校验：主体、参数摘要、策略版本与有效期任一不符即拒绝。
 * 通过返回该审批记录；调用方可用它确认“批准后才执行”。
 */
public func validateApproval(snapshot: RunSnapshot, approvalId: String, subject: String, paramsDigest: String,
    policyVersion: Int64, nowMillis: Int64): ApprovalRecord {
    let approval = match (snapshot.approval(approvalId)) {
        case Some(a) => a
        case None => throw ApprovalInvalidException("不存在审批 ${approvalId}")
    }
    if (approval.status != ApprovalStatus.Granted) {
        throw ApprovalInvalidException("审批 ${approvalId} 不是已批准状态（${approval.status.toString()}）")
    }
    if (approval.subject != subject) {
        throw ApprovalInvalidException(
            "审批 ${approvalId} 的主体不符：批准 ${approval.subject}，实际 ${subject}")
    }
    if (approval.paramsDigest != paramsDigest) {
        throw ApprovalInvalidException(
            "审批 ${approvalId} 的参数摘要不符（参数变化须重新审批）：批准 ${approval.paramsDigest}，实际 ${paramsDigest}")
    }
    if (approval.policyVersion != policyVersion) {
        throw ApprovalInvalidException(
            "审批 ${approvalId} 的策略版本不符：批准 ${approval.policyVersion}，实际 ${policyVersion}")
    }
    if (nowMillis >= approval.expiresAt) {
        throw ApprovalInvalidException(
            "审批 ${approvalId} 已过期（expires=${approval.expiresAt} now=${nowMillis}）")
    }
    approval
}

/** 归约过程中的可变工作副本（只在 apply 内存在，不逃逸） */
class RunWorking {
    var state: RunState
    var cost: CostAccount
    let steps: ArrayList<StepState>
    let effects: ArrayList<EffectState>
    let approvals: ArrayList<ApprovalRecord>
    let children: ArrayList<ChildState>
    let compensations: ArrayList<CompensationState>
    var cancelRequested: Bool
    var cancelReason: String
    var terminalReason: String
    var terminalDigest: String

    init(base: RunSnapshot) {
        this.state = base.state
        this.cost = base.cost
        this.steps = ArrayList<StepState>()
        for (s in base.steps) {
            steps.add(s)
        }
        this.effects = ArrayList<EffectState>()
        for (e in base.effects) {
            effects.add(e)
        }
        this.approvals = ArrayList<ApprovalRecord>()
        for (a in base.approvals) {
            approvals.add(a)
        }
        this.children = ArrayList<ChildState>()
        for (c in base.children) {
            children.add(c)
        }
        this.compensations = ArrayList<CompensationState>()
        for (c in base.compensations) {
            compensations.add(c)
        }
        this.cancelRequested = base.cancelRequested
        this.cancelReason = base.cancelReason
        this.terminalReason = base.terminalReason
        this.terminalDigest = base.terminalDigest
    }

    func toSnapshot(base: RunSnapshot): RunSnapshot {
        RunSnapshot(base.runId, base.tenant, base.clientRequestId, base.inputDigest, base.workflowVersion,
            base.parentRunId, base.traceId, base.deadlineAt, base.revision + 1, state, cost, steps.toArray(),
            effects.toArray(), approvals.toArray(), children.toArray(), compensations.toArray(),
            cancelRequested, cancelReason, terminalReason, terminalDigest)
    }
}

/** 纯事件归约器 */
public class RunReducer {
    /** 从无到有归约（恢复时逐条调用） */
    public static func reduce(snapshot: Option<RunSnapshot>, event: RunEvent): RunSnapshot {
        match (snapshot) {
            case None =>
                match (event) {
                    case RunCreated(runId, tenant, clientRequestId, inputDigest, ver, parent, trace, budget,
                        deadline) =>
                        create(runId, tenant, clientRequestId, inputDigest, ver, parent, trace, budget, deadline)
                    case _ => throw InvalidRunTransitionException(
                        "运行尚未创建，不能应用事件 ${event.kindName()}")
                }
            case Some(base) =>
                apply(base, event)
        }
    }

    private static func create(runId: String, tenant: String, clientRequestId: String, inputDigest: String,
        ver: Int64, parent: String, trace: String, budget: Int64, deadline: Int64): RunSnapshot {
        if (runId.isEmpty()) {
            throw AgentException("runId 不能为空")
        }
        if (tenant.isEmpty() || clientRequestId.isEmpty()) {
            throw AgentException("tenant / clientRequestId 不能为空")
        }
        if (ver <= 0) {
            throw AgentException("workflowVersion 必须为正: ${ver}")
        }
        RunSnapshot(runId, tenant, clientRequestId, inputDigest, ver, parent, trace, deadline, 1,
            RunState.Created, CostAccount.create(budget), Array<StepState>(), Array<EffectState>(),
            Array<ApprovalRecord>(), Array<ChildState>(), Array<CompensationState>(), false, "", "", "")
    }

    /** 应用一条事件；校验失败抛异常且快照保持不变 */
    public static func apply(base: RunSnapshot, event: RunEvent): RunSnapshot {
        // 终态：只接受迟到费用对账与补偿事件
        if (base.state.isTerminal()) {
            match (event) {
                case CostSettled(reservationId, actual) =>
                    return settleCost(base, reservationId, actual)
                case CostReleased(reservationId, _) =>
                    return releaseCost(base, reservationId)
                case BudgetAdjusted(newTotal, _) =>
                    return adjustBudget(base, newTotal)
                case CompensationRequested(_, _, _, _, _) | CompensationCompleted(_, _, _) |
                    CompensationFailed(_, _, _, _) | CompensationOutcomeUnknown(_, _, _) |
                    CompensationReconciled(_, _, _, _) =>
                    return applyCompensationEvent(base, event)
                case _ => throw InvalidRunTransitionException(
                    "运行 ${base.runId} 已处于终态 ${base.state.toString()}，拒绝事件 ${event.kindName()}（终态不可复活）")
            }
        }
        if (event.kindName() == "RunCreated") {
            throw RunAlreadyExistsException(base.runId)
        }
        // 费用事件不改变状态机
        match (event) {
            case CostReserved(reservationId, stepId, amount) =>
                return setCost(base, base.cost.reserve(reservationId, stepId, amount))
            case CostSettled(reservationId, actual) => return settleCost(base, reservationId, actual)
            case CostReleased(reservationId, _) => return releaseCost(base, reservationId)
            case BudgetAdjusted(newTotal, _) => return adjustBudget(base, newTotal)
            case _ => ()
        }
        // 补偿事件不改变主状态机（可在多种非终态应用）
        match (event) {
            case CompensationRequested(_, _, _, _, _) | CompensationCompleted(_, _, _) |
                CompensationFailed(_, _, _, _) | CompensationOutcomeUnknown(_, _, _) |
                CompensationReconciled(_, _, _, _) =>
                return applyCompensationEvent(base, event)
            case _ => ()
        }
        let w = RunWorking(base)
        match (event) {
            case RunAdmitted =>
                requireState(base, RunState.Created, "RunAdmitted")
                w.state = RunState.Admitted
            case RunStarted =>
                requireState(base, RunState.Admitted, "RunStarted")
                w.state = RunState.Running
            case StepStarted(stepId, attempt, inputDigest, policyVersion, costCeiling, deadlineAt) =>
                requireActive(base, "StepStarted")
                requireNonEmpty(stepId, "stepId")
                requireNonEmpty(inputDigest, "inputDigest")
                if (attempt <= 0 || policyVersion <= 0 || costCeiling < 0) {
                    throw AgentException(
                        "StepStarted 参数非法: attempt=${attempt} policy=${policyVersion} ceiling=${costCeiling}")
                }
                match (base.step(stepId)) {
                    case Some(old) =>
                        if (attempt <= old.attempt) {
                            throw StaleAttemptException(
                                "步骤 ${stepId} 已有 attempt ${old.attempt}，不能启动 attempt ${attempt}")
                        }
                    case None => ()
                }
                replaceStep(w.steps, StepState(stepId, attempt, inputDigest, policyVersion, costCeiling,
                    deadlineAt, StepStatus.Started, "", ""))
            case StepCompleted(stepId, attempt, outputDigest, costUsed) =>
                let step = requireStepAttempt(base, stepId, attempt)
                if (step.status != StepStatus.Started) {
                    throw InvalidRunTransitionException(
                        "步骤 ${stepId}#${attempt} 当前不是 Started（${step.status.toString()}）")
                }
                if (costUsed < 0) {
                    throw AgentException("costUsed 不能为负")
                }
                requireNonEmpty(outputDigest, "outputDigest")
                replaceStep(w.steps, StepState(stepId, attempt, step.inputDigest, step.policyVersion,
                    step.costCeiling, step.deadlineAt, StepStatus.Completed, outputDigest, ""))
            case StepFailed(stepId, attempt, reason) =>
                let step = requireStepAttempt(base, stepId, attempt)
                if (step.status != StepStatus.Started) {
                    throw InvalidRunTransitionException("步骤 ${stepId}#${attempt} 当前不是 Started")
                }
                replaceStep(w.steps, StepState(stepId, attempt, step.inputDigest, step.policyVersion,
                    step.costCeiling, step.deadlineAt, StepStatus.Failed, "", reason))
            case ToolRequested(stepId, effectIndex, attempt, toolName, argsDigest, delivery, key) =>
                applyToolRequested(base, w, stepId, effectIndex, attempt, toolName, argsDigest, delivery, key)
            case ToolCompleted(stepId, effectIndex, attempt, resultDigest) =>
                let eff = requireEffectAttempt(base, stepId, effectIndex, attempt)
                if (eff.status != EffectStatus.Requested) {
                    throw InvalidRunTransitionException(
                        "效果 ${stepId}#${effectIndex} 当前 ${eff.status.toString()}，不能标记完成")
                }
                requireNonEmpty(resultDigest, "resultDigest")
                replaceEffect(w.effects, updateEffect(eff, EffectStatus.Completed, resultDigest, "", false))
                settleWaiting(w)
            case ToolFailed(stepId, effectIndex, attempt, reason, retryable) =>
                let eff = requireEffectAttempt(base, stepId, effectIndex, attempt)
                if (eff.status != EffectStatus.Requested) {
                    throw InvalidRunTransitionException("效果 ${stepId}#${effectIndex} 不是 Requested")
                }
                replaceEffect(w.effects, updateEffect(eff, EffectStatus.Failed, eff.resultDigest, reason, retryable))
                settleWaiting(w)
            case ToolOutcomeUnknown(stepId, effectIndex, attempt, reason) =>
                let eff = requireEffectAttempt(base, stepId, effectIndex, attempt)
                if (eff.status != EffectStatus.Requested) {
                    throw InvalidRunTransitionException(
                        "效果 ${stepId}#${effectIndex} 不是 Requested，不能标记未知结果")
                }
                replaceEffect(w.effects, updateEffect(eff, EffectStatus.Unknown, eff.resultDigest, reason, false))
                w.state = RunState.NeedsReconciliation
            case ToolReconciled(stepId, effectIndex, attempt, executed, resultDigest) =>
                let eff = requireEffectAttempt(base, stepId, effectIndex, attempt)
                // 对账既可针对已标记 Unknown 的效果，也可针对恢复时尚未记账的 Requested 效果
                if (eff.status != EffectStatus.Unknown && eff.status != EffectStatus.Requested) {
                    throw InvalidRunTransitionException(
                        "效果 ${stepId}#${effectIndex} 当前 ${eff.status.toString()}，无需对账")
                }
                let next = if (executed) {
                    EffectStatus.ReconciledExecuted
                } else {
                    EffectStatus.ReconciledNotExecuted
                }
                replaceEffect(w.effects, updateEffect(eff, next, resultDigest, "", false))
                settleWaiting(w)
            case ApprovalRequested(approvalId, stepId, scope, subject, paramsDigest, policyVersion, expiresAt) =>
                requireState(base, RunState.Running, "ApprovalRequested")
                requireNonEmpty(approvalId, "approvalId")
                requireNonEmpty(stepId, "stepId")
                requireNonEmpty(scope, "scope")
                requireNonEmpty(subject, "subject")
                requireNonEmpty(paramsDigest, "paramsDigest")
                if (policyVersion <= 0 || expiresAt <= 0) {
                    throw AgentException("审批策略版本与有效期必须为正")
                }
                if (base.step(stepId).isNone()) {
                    throw AgentException("审批绑定的步骤 ${stepId} 不存在")
                }
                if (base.approval(approvalId).isSome()) {
                    throw DuplicateEffectException("审批 ${approvalId} 已存在")
                }
                w.approvals.add(ApprovalRecord(approvalId, stepId, scope, subject, paramsDigest, policyVersion,
                    expiresAt, ApprovalStatus.Requested, "", ""))
                w.state = RunState.WaitingApproval
            case ApprovalGranted(approvalId, approver, paramsDigest) =>
                let a = requireApproval(base, approvalId)
                if (a.status != ApprovalStatus.Requested) {
                    throw InvalidRunTransitionException("审批 ${approvalId} 不是待审批状态")
                }
                if (paramsDigest != a.paramsDigest) {
                    throw ApprovalInvalidException(
                        "审批 ${approvalId} 的参数摘要与请求不符（参数变化须重新审批）")
                }
                requireNonEmpty(approver, "approver")
                replaceApproval(w.approvals, ApprovalRecord(a.approvalId, a.stepId, a.scope, a.subject,
                    a.paramsDigest, a.policyVersion, a.expiresAt, ApprovalStatus.Granted, approver, ""))
                if (w.state == RunState.WaitingApproval && !hasPendingApproval(w.approvals)) {
                    w.state = RunState.Running
                }
            case ApprovalDenied(approvalId, approver, reason) =>
                let a = requireApproval(base, approvalId)
                if (a.status != ApprovalStatus.Requested) {
                    throw InvalidRunTransitionException("审批 ${approvalId} 不是待审批状态")
                }
                replaceApproval(w.approvals, ApprovalRecord(a.approvalId, a.stepId, a.scope, a.subject,
                    a.paramsDigest, a.policyVersion, a.expiresAt, ApprovalStatus.Denied, approver, reason))
                if (w.state == RunState.WaitingApproval) {
                    w.state = RunState.Failed
                    w.terminalReason = "approval denied: ${reason}"
                }
            case ApprovalRevoked(approvalId, reason) =>
                let a = requireApproval(base, approvalId)
                if (a.status == ApprovalStatus.Revoked || a.status == ApprovalStatus.Denied) {
                    throw InvalidRunTransitionException("审批 ${approvalId} 已结束（${a.status.toString()}）")
                }
                replaceApproval(w.approvals, ApprovalRecord(a.approvalId, a.stepId, a.scope, a.subject,
                    a.paramsDigest, a.policyVersion, a.expiresAt, ApprovalStatus.Revoked, a.approver, reason))
                if (w.state == RunState.WaitingApproval) {
                    w.state = RunState.Failed
                    w.terminalReason = "approval revoked: ${reason}"
                }
            case ChildStarted(childRunId) =>
                requireActive(base, "ChildStarted")
                requireNonEmpty(childRunId, "childRunId")
                if (containsChild(base.children, childRunId)) {
                    throw DuplicateEffectException("子运行 ${childRunId} 已登记")
                }
                w.children.add(ChildState(childRunId, false))
                w.state = RunState.WaitingChild
            case ChildCompleted(childRunId) =>
                var found: Option<ChildState> = None<ChildState>
                var index: Int64 = -1
                var i: Int64 = 0
                for (c in base.children) {
                    if (c.childRunId == childRunId) {
                        found = Some(c)
                        index = i
                    }
                    i++
                }
                match (found) {
                    case None => throw AgentException("未登记的子运行 ${childRunId}")
                    case Some(c) =>
                        if (c.completed) {
                            throw DuplicateEffectException("子运行 ${childRunId} 已完成过")
                        }
                        w.children[index] = ChildState(childRunId, true)
                        if (w.state == RunState.WaitingChild && allChildrenDone(w.children)) {
                            w.state = RunState.Running
                        }
                }
            case CancelRequested(reason) =>
                match (base.state) {
                    case RunState.Admitted | RunState.Running | RunState.WaitingTool |
                        RunState.WaitingApproval | RunState.WaitingChild | RunState.NeedsReconciliation => ()
                    case _ => throw InvalidRunTransitionException(
                        "状态 ${base.state.toString()} 不能请求取消")
                }
                w.state = RunState.Cancelling
                w.cancelRequested = true
                w.cancelReason = reason
            case RunCompleted(resultDigest) =>
                requireState(base, RunState.Running, "RunCompleted")
                requireNonEmpty(resultDigest, "resultDigest")
                w.state = RunState.Completed
                w.terminalDigest = resultDigest
            case RunFailed(reason) =>
                if (base.state == RunState.Created) {
                    throw InvalidRunTransitionException("运行尚未准入，不能直接失败")
                }
                w.state = RunState.Failed
                w.terminalReason = reason
            case RunCancelled(reason) =>
                requireState(base, RunState.Cancelling, "RunCancelled")
                if (base.hasPendingEffects()) {
                    throw InvalidRunTransitionException(
                        "仍有在途或未知结果的效果，不能完成取消（先完成工具或对账）")
                }
                w.state = RunState.Cancelled
                w.terminalReason = reason
            case _ => throw InvalidRunTransitionException(
                "事件 ${event.kindName()} 不能在此阶段应用")
        }
        w.toSnapshot(base)
    }

    private static func applyToolRequested(base: RunSnapshot, w: RunWorking, stepId: String, effectIndex: Int64,
        attempt: Int64, toolName: String, argsDigest: String, delivery: EffectDelivery, key: String): Unit {
        match (base.state) {
            case RunState.Running | RunState.WaitingTool => ()
            case _ => throw InvalidRunTransitionException(
                "只有 Running/WaitingTool 可以请求工具，当前 ${base.state.toString()}")
        }
        requireNonEmpty(stepId, "stepId")
        requireNonEmpty(toolName, "toolName")
        requireNonEmpty(argsDigest, "argsDigest")
        if (effectIndex <= 0 || attempt <= 0) {
            throw AgentException("effectIndex 与 attempt 必须为正: ${effectIndex}#${attempt}")
        }
        let expectedKey = "${base.tenant}|${base.runId}|${stepId}|${effectIndex}"
        if (key != expectedKey) {
            throw AgentException(
                "幂等键必须由 (tenant, runId, stepId, effectIndex) 派生：期望 ${expectedKey}，实际 ${key}")
        }
        match (base.effect(stepId, effectIndex)) {
            case Some(old) =>
                if (old.idempotencyKey != key) {
                    throw AgentException("幂等键必须跨 attempt 不变")
                }
                if (old.toolName != toolName || old.argsDigest != argsDigest) {
                    throw AgentException("重试必须使用同一工具与参数摘要（${old.toolName}/${old.argsDigest}）")
                }
                let retryableFailure = old.status == EffectStatus.Failed && old.retryable
                if (!retryableFailure && old.status != EffectStatus.ReconciledNotExecuted) {
                    throw DuplicateEffectException(
                        "效果 ${stepId}#${effectIndex} 当前 ${old.status.toString()}，不能重复请求")
                }
                if (attempt != old.attempt + 1) {
                    throw StaleAttemptException(
                        "效果 ${stepId}#${effectIndex} 重试 attempt 应为 ${old.attempt + 1}，实际 ${attempt}")
                }
                replaceEffect(w.effects, EffectState(stepId, effectIndex, attempt, toolName, argsDigest,
                    delivery, key, EffectStatus.Requested, "", "", false))
            case None =>
                w.effects.add(EffectState(stepId, effectIndex, attempt, toolName, argsDigest, delivery, key,
                    EffectStatus.Requested, "", "", false))
        }
        w.state = RunState.WaitingTool
    }

    private static func applyCompensationEvent(base: RunSnapshot, event: RunEvent): RunSnapshot {
        match (event) {
            case CompensationRequested(stepId, effectIndex, tool, argsDigest, key) =>
                match (base.state) {
                    case RunState.Created | RunState.Admitted | RunState.WaitingApproval =>
                        throw InvalidRunTransitionException(
                            "状态 ${base.state.toString()} 不能发起补偿")
                    case _ => ()
                }
                requireNonEmpty(stepId, "stepId")
                requireNonEmpty(tool, "compensationTool")
                requireNonEmpty(argsDigest, "argsDigest")
                let expectedKey = "comp|${base.tenant}|${base.runId}|${stepId}|${effectIndex}"
                if (key != expectedKey) {
                    throw AgentException(
                        "补偿幂等键必须由 (tenant, runId, stepId, effectIndex) 派生：期望 ${expectedKey}，实际 ${key}")
                }
                let eff = match (base.effect(stepId, effectIndex)) {
                    case Some(e) => e
                    case None => throw AgentException("补偿目标效果 ${stepId}#${effectIndex} 不存在")
                }
                let w = RunWorking(base)
                match (base.compensation(stepId, effectIndex)) {
                    case Some(old) =>
                        if (old.idempotencyKey != key) {
                            throw AgentException("补偿幂等键必须不变")
                        }
                        if (old.compensationTool != tool || old.argsDigest != argsDigest) {
                            throw AgentException("补偿重试必须使用同一工具与参数摘要")
                        }
                        let retryableFailure = old.status == CompensationStatus.Failed && old.retryable
                        if (!retryableFailure && old.status != CompensationStatus.ReconciledNotExecuted) {
                            throw DuplicateEffectException(
                                "效果 ${stepId}#${effectIndex} 的补偿当前 ${old.status.toString()}，不能重复请求")
                        }
                        replaceCompensation(w.compensations, CompensationState(stepId, effectIndex, tool,
                            argsDigest, key, CompensationStatus.Requested, "", "", false))
                    case None =>
                        if (!eff.status.isExecuted()) {
                            throw InvalidRunTransitionException(
                                "效果 ${stepId}#${effectIndex} 尚未确认执行（${eff.status.toString()}），无可补偿副作用")
                        }
                        w.compensations.add(CompensationState(stepId, effectIndex, tool, argsDigest, key,
                            CompensationStatus.Requested, "", "", false))
                }
                return w.toSnapshot(base)
            case CompensationCompleted(stepId, effectIndex, resultDigest) =>
                let comp = requireCompensation(base, stepId, effectIndex)
                if (comp.status != CompensationStatus.Requested) {
                    throw InvalidRunTransitionException(
                        "效果 ${stepId}#${effectIndex} 的补偿不是 Requested（${comp.status.toString()}）")
                }
                requireNonEmpty(resultDigest, "resultDigest")
                let w = RunWorking(base)
                replaceCompensation(w.compensations, CompensationState(stepId, effectIndex,
                    comp.compensationTool, comp.argsDigest, comp.idempotencyKey, CompensationStatus.Completed,
                    resultDigest, "", false))
                return w.toSnapshot(base)
            case CompensationFailed(stepId, effectIndex, reason, retryable) =>
                let comp = requireCompensation(base, stepId, effectIndex)
                if (comp.status != CompensationStatus.Requested) {
                    throw InvalidRunTransitionException(
                        "效果 ${stepId}#${effectIndex} 的补偿不是 Requested")
                }
                let w = RunWorking(base)
                replaceCompensation(w.compensations, CompensationState(stepId, effectIndex,
                    comp.compensationTool, comp.argsDigest, comp.idempotencyKey, CompensationStatus.Failed,
                    comp.resultDigest, reason, retryable))
                return w.toSnapshot(base)
            case CompensationOutcomeUnknown(stepId, effectIndex, reason) =>
                let comp = requireCompensation(base, stepId, effectIndex)
                if (comp.status != CompensationStatus.Requested) {
                    throw InvalidRunTransitionException(
                        "效果 ${stepId}#${effectIndex} 的补偿不是 Requested")
                }
                let w = RunWorking(base)
                replaceCompensation(w.compensations, CompensationState(stepId, effectIndex,
                    comp.compensationTool, comp.argsDigest, comp.idempotencyKey, CompensationStatus.Unknown,
                    comp.resultDigest, reason, false))
                return w.toSnapshot(base)
            case CompensationReconciled(stepId, effectIndex, executed, resultDigest) =>
                let comp = requireCompensation(base, stepId, effectIndex)
                if (comp.status != CompensationStatus.Unknown) {
                    throw InvalidRunTransitionException(
                        "效果 ${stepId}#${effectIndex} 的补偿不是 Unknown（${comp.status.toString()}）")
                }
                let next = if (executed) {
                    CompensationStatus.ReconciledExecuted
                } else {
                    CompensationStatus.ReconciledNotExecuted
                }
                let w = RunWorking(base)
                replaceCompensation(w.compensations, CompensationState(stepId, effectIndex,
                    comp.compensationTool, comp.argsDigest, comp.idempotencyKey, next, resultDigest, "", false))
                return w.toSnapshot(base)
            case _ => throw InvalidRunTransitionException("非补偿事件")
        }
    }

    private static func settleCost(base: RunSnapshot, reservationId: String, actual: Int64): RunSnapshot {
        setCost(base, base.cost.settle(reservationId, actual))
    }

    private static func releaseCost(base: RunSnapshot, reservationId: String): RunSnapshot {
        setCost(base, base.cost.release(reservationId))
    }

    private static func adjustBudget(base: RunSnapshot, newTotal: Int64): RunSnapshot {
        setCost(base, base.cost.adjustTotal(newTotal))
    }

    /** 费用事件只替换账本，保持状态与其它字段 */
    private static func setCost(base: RunSnapshot, cost: CostAccount): RunSnapshot {
        RunSnapshot(base.runId, base.tenant, base.clientRequestId, base.inputDigest, base.workflowVersion,
            base.parentRunId, base.traceId, base.deadlineAt, base.revision + 1, base.state, cost, base.steps,
            base.effects, base.approvals, base.children, base.compensations, base.cancelRequested,
            base.cancelReason, base.terminalReason, base.terminalDigest)
    }

    /** 在途效果清空后把 WaitingTool / NeedsReconciliation 推回 Running 或 Cancelling */
    private static func settleWaiting(w: RunWorking): Unit {
        var pending = false
        for (e in w.effects) {
            if (e.status.isPending()) {
                pending = true
            }
        }
        if (pending) {
            return
        }
        match (w.state) {
            case RunState.WaitingTool | RunState.NeedsReconciliation =>
                w.state = if (w.cancelRequested) { RunState.Cancelling } else { RunState.Running }
            case _ => ()
        }
    }

    private static func updateEffect(e: EffectState, status: EffectStatus, resultDigest: String, reason: String,
        retryable: Bool): EffectState {
        EffectState(e.stepId, e.effectIndex, e.attempt, e.toolName, e.argsDigest, e.delivery,
            e.idempotencyKey, status, resultDigest, reason, retryable)
    }

    private static func requireState(base: RunSnapshot, expected: RunState, eventName: String): Unit {
        if (base.state != expected) {
            throw InvalidRunTransitionException(
                "事件 ${eventName} 需要状态 ${expected.toString()}，当前 ${base.state.toString()}")
        }
    }

    private static func requireActive(base: RunSnapshot, eventName: String): Unit {
        match (base.state) {
            case RunState.Running | RunState.WaitingTool | RunState.WaitingChild | RunState.WaitingApproval => ()
            case _ => throw InvalidRunTransitionException(
                "事件 ${eventName} 在状态 ${base.state.toString()} 不允许")
        }
    }

    private static func requireStepAttempt(base: RunSnapshot, stepId: String, attempt: Int64): StepState {
        let step = match (base.step(stepId)) {
            case Some(s) => s
            case None => throw AgentException("步骤 ${stepId} 不存在")
        }
        if (step.attempt != attempt) {
            throw StaleAttemptException(
                "步骤 ${stepId} 当前 attempt ${step.attempt}，不能接受 attempt ${attempt} 的结果")
        }
        step
    }

    private static func requireEffectAttempt(base: RunSnapshot, stepId: String, index: Int64,
        attempt: Int64): EffectState {
        let eff = match (base.effect(stepId, index)) {
            case Some(e) => e
            case None => throw AgentException("效果 ${stepId}#${index} 不存在")
        }
        if (eff.attempt != attempt) {
            throw StaleAttemptException(
                "效果 ${stepId}#${index} 当前 attempt ${eff.attempt}，不能接受 attempt ${attempt} 的结果")
        }
        eff
    }

    private static func requireApproval(base: RunSnapshot, approvalId: String): ApprovalRecord {
        match (base.approval(approvalId)) {
            case Some(a) => a
            case None => throw AgentException("审批 ${approvalId} 不存在")
        }
    }

    private static func requireCompensation(base: RunSnapshot, stepId: String,
        index: Int64): CompensationState {
        match (base.compensation(stepId, index)) {
            case Some(c) => c
            case None => throw AgentException("效果 ${stepId}#${index} 没有补偿请求")
        }
    }

    private static func replaceStep(list: ArrayList<StepState>, value: StepState): Unit {
        var i: Int64 = 0
        while (i < list.size) {
            if (list[i].stepId == value.stepId) {
                list[i] = value
                return
            }
            i++
        }
        list.add(value)
    }

    private static func replaceEffect(list: ArrayList<EffectState>, value: EffectState): Unit {
        var i: Int64 = 0
        while (i < list.size) {
            if (list[i].stepId == value.stepId && list[i].effectIndex == value.effectIndex) {
                list[i] = value
                return
            }
            i++
        }
        list.add(value)
    }

    private static func replaceApproval(list: ArrayList<ApprovalRecord>, value: ApprovalRecord): Unit {
        var i: Int64 = 0
        while (i < list.size) {
            if (list[i].approvalId == value.approvalId) {
                list[i] = value
                return
            }
            i++
        }
        list.add(value)
    }

    private static func replaceCompensation(list: ArrayList<CompensationState>, value: CompensationState): Unit {
        var i: Int64 = 0
        while (i < list.size) {
            if (list[i].stepId == value.stepId && list[i].effectIndex == value.effectIndex) {
                list[i] = value
                return
            }
            i++
        }
        list.add(value)
    }

    private static func hasPendingApproval(list: ArrayList<ApprovalRecord>): Bool {
        for (a in list) {
            if (a.status == ApprovalStatus.Requested) {
                return true
            }
        }
        false
    }

    private static func containsChild(list: Array<ChildState>, childRunId: String): Bool {
        for (c in list) {
            if (c.childRunId == childRunId) {
                return true
            }
        }
        false
    }

    private static func allChildrenDone(list: ArrayList<ChildState>): Bool {
        for (c in list) {
            if (!c.completed) {
                return false
            }
        }
        true
    }

    private static func requireNonEmpty(value: String, name: String): Unit {
        if (value.isEmpty()) {
            throw AgentException("${name} 不能为空")
        }
    }
}
