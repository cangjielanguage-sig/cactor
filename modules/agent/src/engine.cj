/*
 * CActor Agent - 运行引擎与 RunActor（计划 20261213 §4.1 / §4.2）
 *
 * 顺序（§4.2 第 2 条「先提交后动作」）：
 *   1. 读取当前快照（`RunStore` 重放）；
 *   2. `plan()` 把命令展开为事件，并在快照副本上**先试归约**：非法命令不产生任何提交；
 *   3. 每个事件各自以 `<commandId>|<序号>` 为 operationId、递增 `expectedRevision` 提交到 `CommitStore`；
 *      提交即持久（事件与 outbox 同一事务），重复命令返回原回执；
 *   4. 提交成功后才 `dispatch()`：调用 `ToolPort.submit`，失败只返回错误，**不自动转对账**、
 *      不改变已提交状态（由调用方显式 `MarkUnknown` 进入 NeedsReconciliation）。
 *
 * 单写边界：一个 `RunEngine` 用锁串行化同一运行的所有命令；多节点时应由分片路由同一 `runId`
 * 到单一宿主，并由所有权目录颁发 grant（本模块不依赖集群）。
 */
package cactor_agent

import std.collection.*
import std.sync.*
import cactor_persistence.{OwnershipGrant, CommitConflictException, CommitDuplicateException}
import cactor_core.typed.{TypedBehavior, TypedBehaviors, TypedActorContext}
import cactor_foundation.hashing.{sha256, toHex}

/** 提交后要执行的外部动作（只描述，不执行） */
public enum RunAction <: ToString {
    /** 调用工具端口；payload 是执行载荷（不写入事件，事件只记录 argsDigest） */
    | ToolSubmit(ToolRequest)
    /** 补偿执行同样走工具端口，独立幂等键 */
    | CompensationSubmit(ToolRequest)

    public func toString(): String {
        "RunAction(${kindName()})"
    }

    public func kindName(): String {
        match (this) {
            case ToolSubmit(_) => "ToolSubmit"
            case CompensationSubmit(_) => "CompensationSubmit"
        }
    }

    public func request(): ToolRequest {
        match (this) {
            case ToolSubmit(r) => r
            case CompensationSubmit(r) => r
        }
    }
}

/** 一次命令执行结果：新快照 + 要派发的动作 + 动作执行失败（若已执行） */
public class RunStepResult <: ToString {
    public let snapshot: RunSnapshot
    public let committedEvents: Array<RunEvent>
    public let actions: Array<RunAction>
    public let actionFailure: Option<String>

    public init(snapshot: RunSnapshot, committedEvents: Array<RunEvent>, actions: Array<RunAction>,
        actionFailure: Option<String>) {
        this.snapshot = snapshot
        this.committedEvents = committedEvents
        this.actions = actions
        this.actionFailure = actionFailure
    }

    public func toString(): String {
        "RunStepResult(${snapshot.runId} rev=${snapshot.revision} state=${snapshot.state.toString()} " +
            "events=${committedEvents.size} actions=${actions.size})"
    }
}

/**
 * 运行引擎：同一运行串行处理命令、先提交后派发。
 *
 * 构造时给定 tenant/runId（同租户命名空间）与端口；`create()` 创建运行，
 * `execute()` 处理后续命令。恢复使用 `RunRecoverer`（只读 + query），不经过本引擎的 action 执行。
 */
public class RunEngine {
    private let store: RunStore
    private let port: ToolPort
    private let clock: RunClock
    private let tenant: String
    private let runId: String
    private let mutex = Mutex()
    private let outbox: ArrayList<(String, RunEvent)> = ArrayList<(String, RunEvent)>()

    public init(store: RunStore, port: ToolPort, clock: RunClock, tenant: String, runId: String) {
        this.store = store
        this.port = port
        this.clock = clock
        this.tenant = tenant
        this.runId = runId
    }

    public func tenantId(): String {
        tenant
    }

    public func runIdValue(): String {
        runId
    }

    public func storeValue(): RunStore {
        store
    }

    public func portValue(): ToolPort {
        port
    }

    /** 已提交但尚未由宿主派发的动作（恢复时宿主可据此补发；查询语义由端口决定） */
    public func pendingOutbox(): Array<(String, RunEvent)> {
        synchronized(mutex) {
            outbox.toArray()
        }
    }

    /** 标记某个命令对应的动作已处理（进程内记账，重启后 stove 日志仍保留 outbox） */
    public func acknowledge(actionCommandId: String): Unit {
        synchronized(mutex) {
            var i: Int64 = 0
            let kept = ArrayList<(String, RunEvent)>()
            for (item in outbox) {
                if (item[0] != actionCommandId) {
                    kept.add(item)
                }
                i++
            }
            let _ = i
            outbox.clear()
            for (item in kept) {
                outbox.add(item)
            }
        }
    }

    /**
     * 创建运行（持久化 RunCreated 首事件，§4.2 第 1 条）。
     * 相同 `(tenant, clientRequestId)` 与相同输入摘要幂等返回原 runId；摘要不同抛冲突。
     */
    public func create(grant: OwnershipGrant, spec: RunSpec, inputDigest: String): String {
        synchronized(mutex) {
            store.create(grant, spec, inputDigest, clock.nowMillis())
        }
    }

    /** 当前快照（不存在抛 RunNotFoundException） */
    public func snapshot(): RunSnapshot {
        match (store.load(tenant, runId)) {
            case Some(s) => s
            case None => throw RunNotFoundException(runId)
        }
    }

    /**
     * 执行一条命令：试归约 → 逐事件提交 → 派发动作。
     *
     * @param expectedRevision 给出时必须等于当前修订号，否则抛 `CommitConflictException`（两宿主竞争时暴露）
     */
    public func execute(grant: OwnershipGrant, envelope: RunEnvelope,
        expectedRevision!: Option<Int64> = None<Int64>): RunStepResult {
        synchronized(mutex) {
            let base = snapshot()
            // 同一 commandId 已提交：committed 级幂等，不重复归约也不重复派发动作
            if (store.receiptOf("${envelope.commandId}|0").isSome()) {
                return RunStepResult(base, Array<RunEvent>(), Array<RunAction>(), None<String>)
            }
            match (expectedRevision) {
                case Some(r) =>
                    if (r != base.revision) {
                        throw CommitConflictException(
                            "运行 ${runId} 期望修订号 ${r}，实际 ${base.revision}")
                    }
                case None => ()
            }
            let events = plan(base, envelope.command)
            if (events.isEmpty()) {
                // 理论上不会发生（Finish/Fail 至少一个事件）；保守返回现状
                return RunStepResult(base, events, Array<RunAction>(), None<String>)
            }
            // 先在副本上试归约：任何非法命令都不得产生提交
            var preview: Option<RunSnapshot> = Some(base)
            for (i in 0..events.size) {
                preview = Some(RunReducer.reduce(preview, events[i]))
            }
            let afterPreview = preview.getOrThrow()
            // 再逐条提交（operationId 带序号；重复执行同一 commandId 由 CommitStore 幂等返回原回执）
            var revision = base.revision
            var i: Int64 = 0
            for (event in events) {
                let opId = "${envelope.commandId}|${i}"
                let _ = store.commitEvent(grant, tenant, runId, opId, revision, event)
                revision += 1
                if (!outboxOf(event).isEmpty()) {
                    outbox.add((opId, event))
                }
                i++
            }
            // 提交成功后才派发动作；失败只记录，不自动把状态转为未知
            var actions = ArrayList<RunAction>()
            var failure: Option<String> = None<String>
            let dispatchSnapshot = afterPreview
            for (action in planActions(dispatchSnapshot, envelope.command)) {
                actions.add(action)
                if (failure.isNone()) {
                    try {
                        port.submit(action.request())
                    } catch (e: Exception) {
                        failure = Some(e.message)
                    }
                }
            }
            RunStepResult(dispatchSnapshot, events, actions.toArray(), failure)
        }
    }

    /** 命令 → 事件（纯函数；校验由试归约完成） */
    private func plan(base: RunSnapshot, command: RunCommand): Array<RunEvent> {
        let tenantValue = base.tenant
        let runIdValue = base.runId
        match (command) {
            case Create(_, _) => throw RunAlreadyExistsException(runIdValue)
            case Admit => [RunAdmitted]
            case Start => [RunStarted]
            case StartStep(stepId, attempt, inputDigest, policyVersion, ceiling, deadline) =>
                [StepStarted(stepId, attempt, inputDigest, policyVersion, ceiling, deadline)]
            case CompleteStep(stepId, attempt, outputDigest, costUsed) =>
                [StepCompleted(stepId, attempt, outputDigest, costUsed)]
            case FailStep(stepId, attempt, reason) => [StepFailed(stepId, attempt, reason)]
            case ReserveCost(reservationId, stepId, amount) => [CostReserved(reservationId, stepId, amount)]
            case SettleCost(reservationId, actual) => [CostSettled(reservationId, actual)]
            case ReleaseCost(reservationId, reason) => [CostReleased(reservationId, reason)]
            case AdjustBudget(total, reason) => [BudgetAdjusted(total, reason)]
            case RequestTool(stepId, effectIndex, attempt, toolName, argsDigest, delivery, key) =>
                let expected = effectIdempotencyKey(tenantValue, runIdValue, stepId, effectIndex)
                if (key != expected) {
                    throw AgentException(
                        "幂等键必须由 (tenant, runId, stepId, effectIndex) 派生：期望 ${expected}，实际 ${key}")
                }
                [ToolRequested(stepId, effectIndex, attempt, toolName, argsDigest, delivery, key)]
            case CompleteTool(stepId, effectIndex, attempt, resultDigest) =>
                [ToolCompleted(stepId, effectIndex, attempt, resultDigest)]
            case FailTool(stepId, effectIndex, attempt, reason, retryable) =>
                [ToolFailed(stepId, effectIndex, attempt, reason, retryable)]
            case MarkUnknown(stepId, effectIndex, attempt, reason) =>
                [ToolOutcomeUnknown(stepId, effectIndex, attempt, reason)]
            case Reconcile(stepId, effectIndex, attempt, executed, resultDigest) =>
                if (executed) {
                    [ToolReconciled(stepId, effectIndex, attempt, true, resultDigest)]
                } else {
                    // 可证明未执行：允许新 attempt 重试（同一工具/参数/幂等键）
                    let eff = match (base.effect(stepId, effectIndex)) {
                        case Some(e) => e
                        case None => throw AgentException("效果 ${stepId}#${effectIndex} 不存在")
                    }
                    if (eff.attempt != attempt) {
                        throw StaleAttemptException(
                            "效果 ${stepId}#${effectIndex} 的 attempt 不是 ${attempt}")
                    }
                    if (eff.delivery == EffectDelivery.Reconcile) {
                        throw AgentException(
                            "不可幂等写（reconcile）不允许自动重发；请人工决议或经批准补偿")
                    }
                    [
                        ToolReconciled(stepId, effectIndex, attempt, false, ""),
                        ToolRequested(stepId, effectIndex, attempt + 1, eff.toolName, eff.argsDigest,
                            eff.delivery, eff.idempotencyKey)
                    ]
                }
            case RequestApproval(approvalId, stepId, scope, subject, paramsDigest, policyVersion, expiresAt) =>
                [ApprovalRequested(approvalId, stepId, scope, subject, paramsDigest, policyVersion, expiresAt)]
            case Grant(approvalId, approver, paramsDigest) => [ApprovalGranted(approvalId, approver, paramsDigest)]
            case Deny(approvalId, approver, reason) => [ApprovalDenied(approvalId, approver, reason)]
            case Revoke(approvalId, reason) => [ApprovalRevoked(approvalId, reason)]
            case StartChild(childRunId) => [ChildStarted(childRunId)]
            case CompleteChild(childRunId) => [ChildCompleted(childRunId)]
            case Cancel(reason) => [CancelRequested(reason)]
            case RequestCompensation(stepId, effectIndex, tool, argsDigest, key) =>
                let expected = compensationIdempotencyKey(tenantValue, runIdValue, stepId, effectIndex)
                if (key != expected) {
                    throw AgentException(
                        "补偿幂等键必须由 (tenant, runId, stepId, effectIndex) 派生：期望 ${expected}，实际 ${key}")
                }
                [CompensationRequested(stepId, effectIndex, tool, argsDigest, key)]
            case CompleteCompensation(stepId, effectIndex, resultDigest) =>
                [CompensationCompleted(stepId, effectIndex, resultDigest)]
            case FailCompensation(stepId, effectIndex, reason, retryable) =>
                [CompensationFailed(stepId, effectIndex, reason, retryable)]
            case MarkCompensationUnknown(stepId, effectIndex, reason) =>
                [CompensationOutcomeUnknown(stepId, effectIndex, reason)]
            case ReconcileCompensation(stepId, effectIndex, executed, resultDigest) =>
                [CompensationReconciled(stepId, effectIndex, executed, resultDigest)]
            case Finish(resultDigest) =>
                if (base.cancelRequested) {
                    [RunCancelled("${base.cancelReason}|result=${resultDigest}")]
                } else {
                    [RunCompleted(resultDigest)]
                }
            case Fail(reason) =>
                // 取消中仍有在途/未知效果时不能落 RunCancelled（§4.2 第 8 条），改为明确失败
                if (base.cancelRequested && !base.hasPendingEffects()) {
                    [RunCancelled(reason)]
                } else {
                    [RunFailed(reason)]
                }
        }
    }

    /** 命令 → 动作（只在提交成功后调用；Requested 效果派发，Unknown 绝不派发） */
    private func planActions(after: RunSnapshot, command: RunCommand): Array<RunAction> {
        match (command) {
            case RequestTool(stepId, effectIndex, attempt, toolName, argsDigest, delivery, key) =>
                let eff = match (after.effect(stepId, effectIndex)) {
                    case Some(e) => e
                    case None => return Array<RunAction>()
                }
                if (eff.status != EffectStatus.Requested) {
                    return Array<RunAction>()
                }
                [RunAction.ToolSubmit(ToolRequest(key, toolName, argsDigest, "${toolName}:${argsDigest}", delivery))]
            case Reconcile(stepId, effectIndex, attempt, executed, _) =>
                if (executed) {
                    return Array<RunAction>()
                }
                let eff = match (after.effect(stepId, effectIndex)) {
                    case Some(e) => e
                    case None => return Array<RunAction>()
                }
                if (eff.status != EffectStatus.Requested) {
                    return Array<RunAction>()
                }
                [RunAction.ToolSubmit(ToolRequest(eff.idempotencyKey, eff.toolName, eff.argsDigest,
                    "${eff.toolName}:${eff.argsDigest}", eff.delivery))]
            case RequestCompensation(stepId, effectIndex, tool, argsDigest, key) =>
                [RunAction.CompensationSubmit(ToolRequest(key, tool, argsDigest, "${tool}:${argsDigest}",
                    EffectDelivery.Reconcile))]
            case _ => Array<RunAction>()
        }
    }

    /**
     * 把外部回执（Executed/NotExecuted/Unknown）转成事件命令，供宿主在恢复后显式提交。
     * 这不自动重发：`NotExecuted` 之外都只记录结论。
     */
    public func outcomeCommand(stepId: String, effectIndex: Int64, attempt: Int64,
        outcome: ToolOutcome): RunCommand {
        match (outcome) {
            case ToolOutcome.Executed(digest) => CompleteTool(stepId, effectIndex, attempt, digest)
            case ToolOutcome.NotExecuted => Reconcile(stepId, effectIndex, attempt, false, "")
            case ToolOutcome.Unknown(reason) => MarkUnknown(stepId, effectIndex, attempt, reason)
        }
    }

    /** 补偿回执三态：完成 / 对账未执行 / 未知 */
    public func compensationOutcomeCommand(stepId: String, effectIndex: Int64,
        outcome: ToolOutcome): RunCommand {
        match (outcome) {
            case ToolOutcome.Executed(digest) => CompleteCompensation(stepId, effectIndex, digest)
            case ToolOutcome.NotExecuted => ReconcileCompensation(stepId, effectIndex, false, "")
            case ToolOutcome.Unknown(reason) => MarkCompensationUnknown(stepId, effectIndex, reason)
        }
    }

    /** 本次快照的修订号（便于调用方传 expectedRevision） */
    public func revision(): Int64 {
        synchronized(mutex) {
            match (store.load(tenant, runId)) {
                case Some(s) => s.revision
                case None => 0
            }
        }
    }
}

/**
 * RunActor 行为（§4.1）：消息是 `RunEnvelope`（带 commandId，用于提交幂等）。
 *
 * 处理方法**不阻塞**：只做归约、`CommitStore` 提交与 `ToolPort.submit`（端口实现负责异步/隔离；
 * 参考实现是同步内存/文件写，不访问网络）。处理抛出的 AgentException 交给监督者
 * （`TypedBehaviors.supervise(...)`），由上层决定重启/停止。
 */
public func runActorBehavior(engine: RunEngine, grantOf: () -> OwnershipGrant): TypedBehavior<RunEnvelope> {
    TypedBehaviors.receive<RunEnvelope>({ ctx: TypedActorContext<RunEnvelope>, env: RunEnvelope =>
        let _ = engine.execute(grantOf(), env)
        TypedBehaviors.same<RunEnvelope>()
    })
}

/** 命令 ID 派生（Actor 调用方未显式给 commandId 时使用）：kindName + 当前快照摘要 */
public func deriveCommandId(engine: RunEngine, command: RunCommand): String {
    let base = engine.snapshot()
    toHex(sha256("${command.kindName()}|${base.runId}|${base.revision}".toArray()))
}
