/*
 * CActor Agent - 运行持久化与恢复（计划 20261213 §4.3 / §4.4）
 *
 * 资源划分（单写边界）：
 *   - 每个运行一个 `CommitStore` resource：`<tenant>/<runId>`，租户在命名空间里（§4.2 第 11 条）；
 *   - 事件按 **operationId = 命令 ID** 提交，效果键 `run-event`；同一命令重复提交由
 *     `CommitStore` 的 operationId 去重返回原回执（committed 级幂等）；
 *   - `inboxKey = run|<tenant>|<runId>|cmd|<commandId>`：同一命令键被另一 operationId 抢先提交时拒绝；
 *   - 效果 outbox（`tool|<idempotencyKey>|<attempt>`、`comp|<key>`）与事件在同一 `CommitRequest` 内提交，
 *     即“同一事务写事件与发件箱”（§4.2 第 2 条、§7.4 committed 级）。
 *
 * 恢复（§4.3）：
 *   - 用 `CommitStore.committedHistory(resource)` 读已提交日志（只读视图）；
 *   - 逐条解码事件 → `RunReducer` 重放 → `RunSnapshot`（不调用 `ToolPort.submit`）；
 *   - `QueryingRecoverer` 对 Requested/Unknown 效果按幂等键 `query`，把结论作为新事件**再次提交**
 *     （经引擎）：Executed → 记账；NotExecuted → 允许重试；Unknown → 保持待人工决议。
 */
package cactor_agent

import std.collection.*
import cactor_persistence.{
    CommitStore, CommitRequest, CommitEffect, CommitReceipt, CommittedEntry,
    OwnershipGrant, CommitConflictException, CommitDuplicateException
}
import cactor_foundation.hashing.{sha256, toHex}

/** 规范效果键：每个运行只提交一条不断追加的事件记录 */
public let RUN_EVENT_KEY = "run-event"

/** 运行资源的规范化名称：`<tenant>/<runId>`，拒绝路径穿越与空白 */
public func runResource(tenant: String, runId: String): String {
    if (tenant.isEmpty() || runId.isEmpty()) {
        throw AgentException("tenant / runId 不能为空")
    }
    validateSegment(tenant, "tenant")
    validateSegment(runId, "runId")
    "${tenant}/${runId}"
}

func validateSegment(value: String, name: String): Unit {
    for (b in value.toArray()) {
        if (b == 47u8 || b == 92u8 || b == 46u8 || b == 0u8 || b == 10u8 || b == 13u8 || b == 32u8) {
            throw AgentException("${name} 不能包含 '/ \\ . 空白 换行 NUL': ${value}")
        }
    }
}

/** 请求键到 runId 的唯一映射：`(tenant, clientRequestId)` 的 sha256 前缀（与运行无关） */
public func deriveRunId(tenant: String, clientRequestId: String): String {
    let digest = toHex(sha256("${tenant}\n${clientRequestId}".toArray()))
    "run-" + digest[0..32]
}

/** 提交幂等键 */
public func commandInboxKey(tenant: String, runId: String, commandId: String): String {
    "run|${tenant}|${runId}|cmd|${commandId}"
}

/** 效果幂等键（工具） */
public func effectIdempotencyKey(tenant: String, runId: String, stepId: String, effectIndex: Int64): String {
    "${tenant}|${runId}|${stepId}|${effectIndex}"
}

/** 效果幂等键（补偿）：独立前缀，与工具幂等键分开 */
public func compensationIdempotencyKey(tenant: String, runId: String, stepId: String,
    effectIndex: Int64): String {
    "comp|${tenant}|${runId}|${stepId}|${effectIndex}"
}

/** 事件对应的发件箱条目（同事务写入；确认由投递方按命令 ID 回执） */
public func outboxOf(event: RunEvent): Array<CommitEffect> {
    match (event) {
        case ToolRequested(stepId, effectIndex, attempt, tool, args, delivery, key) =>
            [CommitEffect("tool|${key}|${attempt}", "${tool}|${args}|${delivery.toString()}")]
        case CompensationRequested(stepId, effectIndex, tool, args, key) =>
            [CommitEffect("comp|${key}", "${tool}|${args}")]
        case _ => Array<CommitEffect>()
    }
}

/**
 * 运行的事件日志存储（`CommitStore` 之上的最小封装）。
 *
 * 只经 `CommitStore.commit` 写入，不直接写文件；旧代/过期 grant 的写入由 `CommitStore` 的
 * fencing 拒绝（旧代提交为零，修订号不推进）。
 */
public class RunStore <: ToString {
    private let commits: CommitStore
    private let events: EventCodec = EventCodec()

    public init(commits: CommitStore) {
        this.commits = commits
    }

    /** 底层提交端（测试/诊断读取 outbox 等） */
    public func commitStore(): CommitStore {
        commits
    }

    public func resource(tenant: String, runId: String): String {
        runResource(tenant, runId)
    }

    /**
     * 创建运行并持久化第一条事件（§4.2 第 1 条）。
     *
     * @return runId（由 tenant + clientRequestId 派生；同键同摘要幂等返回原 runId，摘要不同抛冲突）
     */
    public func create(grant: OwnershipGrant, spec: RunSpec, inputDigest: String, nowMillis: Int64): String {
        let runId = deriveRunId(spec.tenant, spec.clientRequestId)
        let actualResource = runResource(spec.tenant, runId)
        ensureGrant(grant, actualResource)
        commits.installOwnership(grant)
        let event = RunEvent.RunCreated(runId, spec.tenant, spec.clientRequestId, inputDigest,
            spec.workflowVersion, spec.parentRunId, spec.traceId, spec.totalBudget, spec.deadlineAt)
        let commandId = "create|${spec.tenant}|${spec.clientRequestId}"
        let request = CommitRequest(commandId, 0, [CommitEffect(RUN_EVENT_KEY, encodeRunEvent(event))],
            inboxKey: Some(commandInboxKey(spec.tenant, runId, commandId)), outbox: outboxOf(event))
        try {
            let _ = commits.commit(grant, request)
        } catch (e: CommitConflictException) {
            // 已有其他事件：按日志判断是否为同一请求的幂等重试
            resolveExisting(actualResource, inputDigest, e)
        } catch (e: CommitDuplicateException) {
            resolveExisting(actualResource, inputDigest, e)
        }
        runId
    }

    /** 已存在日志时：同输入摘要返回原 runId，不同摘要抛 RunRequestConflictException */
    private func resolveExisting(resource: String, inputDigest: String, cause: Exception): String {
        let state = match (loadEvents(resource)) {
            case Some(s) => s
            case None => throw cause
        }
        if (state.inputDigest != inputDigest) {
            throw RunRequestConflictException(state.tenant, state.clientRequestId, state.inputDigest, inputDigest)
        }
        state.runId
    }

    /**
     * 提交一条事件：`expectedRevision` 必须等于当前修订号。
     * 同一 commandId 的重复提交返回原回执（幂等）；幂等键冲突抛 `CommitDuplicateException`。
     */
    public func commitEvent(grant: OwnershipGrant, tenant: String, runId: String, commandId: String,
        expectedRevision: Int64, event: RunEvent): CommitReceipt {
        let resource = runResource(tenant, runId)
        ensureGrant(grant, resource)
        let request = CommitRequest(commandId, expectedRevision,
            [CommitEffect(RUN_EVENT_KEY, encodeRunEvent(event))],
            inboxKey: Some(commandInboxKey(tenant, runId, commandId)), outbox: outboxOf(event))
        commits.commit(grant, request)
    }

    /** 已提交回执（UnknownOutcome 查询口） */
    public func receiptOf(commandId: String): Option<CommitReceipt> {
        commits.receiptOf(commandId)
    }

    /** 待投递发件箱（至少一次；重复由 operationId 幂等处理） */
    public func pendingOutbox(): Array<(String, CommitEffect)> {
        commits.pendingOutbox()
    }

    /** 确认发件箱条目已投递（进程内记账；重启后从日志重新出现 = 至少一次） */
    public func acknowledgeOutbox(commandId: String): Unit {
        commits.acknowledgeOutbox(commandId)
    }

    /** 读取并重放某运行（不存在返回 None） */
    public func load(tenant: String, runId: String): Option<RunSnapshot> {
        loadEvents(runResource(tenant, runId))
    }

    /** 跨租户访问一律按该租户命名空间查；查不到就是不存在（不做全局扫描） */
    public func loadForTenant(tenant: String, runId: String): Option<RunSnapshot> {
        loadEvents(runResource(tenant, runId))
    }

    func loadEvents(resource: String): Option<RunSnapshot> {
        let entries = commits.committedHistory(resource)
        if (entries.isEmpty()) {
            return None<RunSnapshot>
        }
        var snapshot: Option<RunSnapshot> = None<RunSnapshot>
        for (entry in entries) {
            snapshot = Some(events.replay(snapshot, entry))
        }
        snapshot
    }

    /** 已提交的事件文本（诊断/审查） */
    public func eventTexts(tenant: String, runId: String): Array<String> {
        let entries = commits.committedHistory(runResource(tenant, runId))
        let out = ArrayList<String>()
        for (entry in entries) {
            for (e in entry.effects) {
                if (e.key == RUN_EVENT_KEY) {
                    out.add(e.payload)
                }
            }
        }
        out.toArray()
    }

    public func toString(): String {
        "RunStore(commit-backed)"
    }
}

/** 从一条已提交记录解出事件并归约；记录不符（资源/效果键）时显式失败 */
class EventCodec {
    func replay(snapshot: Option<RunSnapshot>, entry: CommittedEntry): RunSnapshot {
        var payload: Option<String> = None<String>
        for (e in entry.effects) {
            if (e.key == RUN_EVENT_KEY) {
                if (payload.isSome()) {
                    throw AgentException("提交记录 ${entry.operationId} 含多个 ${RUN_EVENT_KEY} 效果")
                }
                payload = Some(e.payload)
            }
        }
        let text = match (payload) {
            case Some(t) => t
            case None => throw AgentException("提交记录 ${entry.operationId} 缺少 ${RUN_EVENT_KEY} 效果")
        }
        let event = decodeRunEvent(text)
        RunReducer.reduce(snapshot, event)
    }
}

func ensureGrant(grant: OwnershipGrant, resource: String): Unit {
    if (grant.resource != resource) {
        throw AgentException(
            "写权 grant 的资源 ${grant.resource} 与目标资源 ${resource} 不符（禁止跨资源复用写权）")
    }
}

/**
 * 恢复器（计划 §4.3）：只读重放 + 按幂等键查询回执，产出建议动作，不驱动已终态流程。
 */
public class RunRecoverer {
    private let store: RunStore
    private let port: ToolPort

    public init(store: RunStore, port: ToolPort) {
        this.store = store
        this.port = port
    }

    /** 重放（不调用任何外部端口） */
    public func replay(tenant: String, runId: String): Option<RunSnapshot> {
        store.loadEvents(runResource(tenant, runId))
    }

    /**
     * 对在途/未知效果与补偿逐个 `query`，返回恢复报告。
     * `executed` 条目应由调用方作为 `ToolCompleted`（attempt 不变）提交；
     * `notExecuted` 允许新 attempt 重试；`unknown` 保持待人工决议。
     */
    public func inspect(tenant: String, runId: String): RecoveryReport {
        let snapshot = match (replay(tenant, runId)) {
            case Some(s) => s
            case None => throw RunNotFoundException(runId)
        }
        let effects = ArrayList<RecoveryItem>()
        for (e in snapshot.effects) {
            if (!e.status.isPending()) {
                continue
            }
            let outcome = port.query(e.idempotencyKey)
            effects.add(RecoveryItem(e.stepId, e.effectIndex, e.attempt, e.idempotencyKey, e.toolName,
                outcome, false))
        }
        let comps = ArrayList<RecoveryItem>()
        for (c in snapshot.compensations) {
            if (c.status != CompensationStatus.Requested && c.status != CompensationStatus.Unknown) {
                continue
            }
            let outcome = port.query(c.idempotencyKey)
            comps.add(RecoveryItem(c.stepId, c.effectIndex, 0, c.idempotencyKey, c.compensationTool, outcome, true))
        }
        RecoveryReport(snapshot, effects.toArray(), comps.toArray())
    }
}

/** 恢复时对一个效果/补偿的查询结论 */
public class RecoveryItem <: ToString {
    public let stepId: String
    public let effectIndex: Int64
    public let attempt: Int64
    public let idempotencyKey: String
    public let toolName: String
    public let outcome: ToolOutcome
    public let compensation: Bool

    public init(stepId: String, effectIndex: Int64, attempt: Int64, idempotencyKey: String, toolName: String,
        outcome: ToolOutcome, compensation: Bool) {
        this.stepId = stepId
        this.effectIndex = effectIndex
        this.attempt = attempt
        this.idempotencyKey = idempotencyKey
        this.toolName = toolName
        this.outcome = outcome
        this.compensation = compensation
    }

    public func toString(): String {
        "${if (compensation) { "comp" } else { "tool" }}(${stepId}#${effectIndex}:${attempt} ${outcome.toString()})"
    }
}

/** 恢复报告：纯查询结果，不含任何写入 */
public class RecoveryReport <: ToString {
    public let snapshot: RunSnapshot
    public let effects: Array<RecoveryItem>
    public let compensations: Array<RecoveryItem>

    public init(snapshot: RunSnapshot, effects: Array<RecoveryItem>, compensations: Array<RecoveryItem>) {
        this.snapshot = snapshot
        this.effects = effects
        this.compensations = compensations
    }

    /** 所有已确认执行仍需记账的条目（应提交完成/对账事件） */
    public func executed(): Array<RecoveryItem> {
        let out = ArrayList<RecoveryItem>()
        for (item in effects) {
            match (item.outcome) {
                case ToolOutcome.Executed(_) => out.add(item)
                case _ => ()
            }
        }
        out.toArray()
    }

    /** 可证明未执行、允许新 attempt 重试的条目 */
    public func notExecuted(): Array<RecoveryItem> {
        let out = ArrayList<RecoveryItem>()
        for (item in effects) {
            match (item.outcome) {
                case ToolOutcome.NotExecuted => out.add(item)
                case _ => ()
            }
        }
        out.toArray()
    }

    /** 无法判断、必须人工决议的条目（**不得自动重发**） */
    public func unknown(): Array<RecoveryItem> {
        let out = ArrayList<RecoveryItem>()
        for (item in effects) {
            match (item.outcome) {
                case ToolOutcome.Unknown(_) => out.add(item)
                case _ => ()
            }
        }
        out.toArray()
    }

    public func hasUnknown(): Bool {
        !unknown().isEmpty() || !compensations.isEmpty()
    }

    public func toString(): String {
        "RecoveryReport(${snapshot.runId} executed=${executed().size} pending=${notExecuted().size} " +
            "unknown=${unknown().size} comp=${compensations.size})"
    }
}
