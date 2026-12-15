/*
 * CActor - W14 可恢复执行原语演示（计划 docs/plan/20261313.md §4.5）
 *
 * 只演示 CActor 运行时原语：事件归约、预算预留/结算、审批绑定、取消、补偿、
 * 幂等键与崩溃恢复对账；不含任何模型、提示词、工具定义或记忆。
 *
 * 用法：
 *   cactor_examples.w14_agent flow <dir> <cutpoint>
 *       从头执行一个脚本化流程，在指定切点**直接返回**（模拟宿主在该切点终止，不再做任何提交）：
 *       after-create | after-reserve | after-tool-requested | after-tool-executed |
 *       after-tool-completed | waiting-approval | after-approval-granted |
 *       after-cancel-requested | all
 *   cactor_examples.w14_agent resume <dir>
 *       新进程重开存储与端口：重放日志 → 按幂等键查询回执 → 提交对账/完成事件 → 继续到终态，
 *       打印 `RECOVER ...` / `REPORT ...` / `FINAL ...`。
 *   cactor_examples.w14_agent status <dir>
 *       只读重放并打印当前状态（不派发任何动作）。
 *
 * 工具端口用本地 FileToolPort（目录下回执文件），无网络、无模型。
 */
package cactor_examples.w14_agent

import std.collection.*
import std.fs.*
import cactor_agent.*
import cactor_persistence.{FileCommitStore, OwnershipGrant}

let TENANT = "tenant-a"
let CLIENT_REQ = "req-1"
let BUDGET: Int64 = 100
let DEADLINE: Int64 = 2_000_000_000_000

func grantFor(runId: String): OwnershipGrant {
    OwnershipGrant(runResource(TENANT, runId), 1, "node-a", 600_000)
}

class Env {
    let dir: String
    let runId: String
    let store: RunStore
    let port: FileToolPort
    let clock: SystemRunClock
    let engine: RunEngine

    let grant: OwnershipGrant

    init(dir: String) {
        this.dir = dir
        this.port = FileToolPort("${dir}/tools")
        this.clock = SystemRunClock()
        this.runId = deriveRunId(TENANT, CLIENT_REQ)
        this.store = RunStore(FileCommitStore(dir))
        this.grant = grantFor(runId)
        this.engine = RunEngine(store, port, clock, TENANT, runId)
    }
}

func summary(env: Env): String {
    let snap = env.engine.snapshot()
    "state=${snap.state.toString()} rev=${snap.revision} total=${snap.cost.total} " +
        "consumed=${snap.cost.consumed} reserved=${snap.cost.reserved()} available=${snap.cost.available()} " +
        "invariant=${snap.cost.checkInvariant()} effects=${snap.effects.size} comps=${snap.compensations.size} " +
        "approvals=${snap.approvals.size}"
}

/** 创建运行（若未存在），返回是否新建 */
func ensureCreated(env: Env): Unit {
    let spec = RunSpec(TENANT, CLIENT_REQ, 1, traceId: "trace-w14", totalBudget: BUDGET, deadlineAt: DEADLINE)
    let _ = env.engine.create(env.grant, spec, "input-digest-w14")
}

/** 流程推进到终态（按当前快照判断下一步，幂等可重入） */
func driveToCompletion(env: Env, cutpoint: String): Int64 {
    let runId = env.runId
    let g = env.grant
    var snap = env.engine.snapshot()
    if (snap.state == RunState.Created) {
        if (cutpoint == "after-create") { return 0 }
        let _ = env.engine.execute(g, RunEnvelope("cp-1", Admit))
        snap = env.engine.snapshot()
    }
    if (snap.state == RunState.Admitted) {
        let _ = env.engine.execute(g, RunEnvelope("cp-2", Start))
        snap = env.engine.snapshot()
    }
    // 步骤 charge#1
    if (snap.step("charge").isNone()) {
        let _ = env.engine.execute(g, RunEnvelope("cp-3", StartStep("charge", 1, "input-charge", 1, 60, 0)))
        // 步骤启动后预留
    }
    snap = env.engine.snapshot()
    // 费用预留（只预留一次）
    if (snap.cost.reservation("res-charge").isNone() && snap.cost.consumed < 55) {
        let _ = env.engine.execute(g, RunEnvelope("cp-4", ReserveCost("res-charge", "charge", 60)))
        if (cutpoint == "after-reserve") { return 0 }
    }
    snap = env.engine.snapshot()
    // 工具效果
    let key = effectIdempotencyKey(TENANT, runId, "charge", 1)
    if (snap.effect("charge", 1).isNone()) {
        if (cutpoint == "after-tool-requested") {
            // 只提交 ToolRequested，不派发外部工具（模拟请求前终止：回执不存在）
            let rev = snap.revision
            let _ = env.store.commitEvent(g, TENANT, runId, "cp-5-direct", rev,
                ToolRequested("charge", 1, 1, "pay", "args-charge", EffectDelivery.Idempotent, key))
            return 0
        }
        if (cutpoint == "after-tool-executed") {
            // 外部已执行（回执已写），但宿主在提交 ToolCompleted 前终止
            env.port.submit(ToolRequest(key, "pay", "args-charge", "pay:args-charge", EffectDelivery.Idempotent))
            let rev = snap.revision
            let _ = env.store.commitEvent(g, TENANT, runId, "cp-5-exec", rev,
                ToolRequested("charge", 1, 1, "pay", "args-charge", EffectDelivery.Idempotent, key))
            return 0
        }
        let res = env.engine.execute(g, RunEnvelope("cp-5",
            RequestTool("charge", 1, 1, "pay", "args-charge", EffectDelivery.Idempotent, key)))
        match (res.actionFailure) {
            case Some(msg) =>
                eprintln("TOOL-SUBMIT-FAILED ${msg}")
                let _ = env.engine.execute(g, RunEnvelope("cp-5-unknown",
                    MarkUnknown("charge", 1, 1, msg)))
                return 1
            case None => ()
        }
    }
    snap = env.engine.snapshot()
    // 等待工具请求效果完成（非恢复路径：由引擎派发后立即用回执完成）
    if (let Some(eff) <- snap.effect("charge", 1)) {
        if (eff.status == EffectStatus.Requested) {
            match (env.port.query(eff.idempotencyKey)) {
                case ToolOutcome.Executed(digest) =>
                    let _ = env.engine.execute(g, RunEnvelope("cp-6-${eff.attempt}",
                        CompleteTool("charge", 1, eff.attempt, digest)))
                case ToolOutcome.NotExecuted =>
                    let _ = env.engine.execute(g, RunEnvelope("cp-6-miss-${eff.attempt}",
                        MarkUnknown("charge", 1, eff.attempt, "tool produced no receipt")))
                case ToolOutcome.Unknown(reason) =>
                    let _ = env.engine.execute(g, RunEnvelope("cp-6-unk-${eff.attempt}",
                        MarkUnknown("charge", 1, eff.attempt, reason)))
            }
        }
    }
    snap = env.engine.snapshot()
    if (cutpoint == "after-tool-completed") { return 0 }
    // 步骤完成 + 结算
    if (let Some(step) <- snap.step("charge")) {
        if (step.status == StepStatus.Started) {
            let _ = env.engine.execute(g, RunEnvelope("cp-7",
                CompleteStep("charge", step.attempt, "out-charge", 55)))
            snap = env.engine.snapshot()
            if (snap.cost.reservation("res-charge").isSome()) {
                let _ = env.engine.execute(g, RunEnvelope("cp-8", SettleCost("res-charge", 55)))
            }
        }
    }
    snap = env.engine.snapshot()
    // 审批
    if (snap.approval("ap-1").isNone() && snap.state == RunState.Running) {
        let _ = env.engine.execute(g, RunEnvelope("cp-9",
            RequestApproval("ap-1", "charge", "publish", "user-42", "params-digest", 1,
                env.clock.nowMillis() + 600_000)))
        if (cutpoint == "waiting-approval") { return 0 }
    }
    snap = env.engine.snapshot()
    if (let Some(ap) <- snap.approval("ap-1")) {
        if (ap.status == ApprovalStatus.Requested) {
            let _ = env.engine.execute(g, RunEnvelope("cp-10",
                Grant("ap-1", "reviewer-1", ap.paramsDigest)))
            if (cutpoint == "after-approval-granted") { return 0 }
        }
    }
    snap = env.engine.snapshot()
    // 补偿
    let compKey = compensationIdempotencyKey(TENANT, runId, "charge", 1)
    if (snap.compensation("charge", 1).isNone()) {
        let _ = env.engine.execute(g, RunEnvelope("cp-11",
            RequestCompensation("charge", 1, "refund", "args-comp", compKey)))
    }
    snap = env.engine.snapshot()
    if (let Some(c) <- snap.compensation("charge", 1)) {
        if (c.status == CompensationStatus.Requested) {
            match (env.port.query(c.idempotencyKey)) {
                case ToolOutcome.Executed(digest) =>
                    let _ = env.engine.execute(g, RunEnvelope("cp-12", CompleteCompensation("charge", 1, digest)))
                case ToolOutcome.NotExecuted =>
                    let _ = env.engine.execute(g, RunEnvelope("cp-12-u",
                        MarkCompensationUnknown("charge", 1, "no compensation receipt")))
                case ToolOutcome.Unknown(reason) =>
                    let _ = env.engine.execute(g, RunEnvelope("cp-12-u",
                        MarkCompensationUnknown("charge", 1, reason)))
            }
        }
    }
    snap = env.engine.snapshot()
    if (cutpoint == "after-cancel-requested") {
        if (snap.state == RunState.Running) {
            let _ = env.engine.execute(g, RunEnvelope("cp-cancel", Cancel("operator cancel")))
        }
        return 0
    }
    // 结束
    if (!snap.state.isTerminal()) {
        let _ = env.engine.execute(g, RunEnvelope("cp-13", Finish("result-digest")))
    }
    0
}

/** 流程打印的最后一行（自检/调试用） */
func reportLine(env: Env): String {
    "FINAL ${summary(env)}"
}

func runFlow(dir: String, cutpoint: String): Int64 {
    ensureDir(dir)
    let env = Env(dir)
    ensureCreated(env)
    let rc = driveToCompletion(env, cutpoint)
    println("CUT ${cutpoint} ${summary(env)}")
    if (cutpoint == "all") {
        let snap = env.engine.snapshot()
        if (snap.state != RunState.Completed) {
            eprintln("流程未完成：${snap.state.toString()}")
            return 1
        }
        println(reportLine(env))
    }
    rc
}

func ensureDir(path: String): Unit {
    if (!exists(path)) {
        Directory.create(path, recursive: true)
    }
}

/**
 * 恢复：重放 → 查询回执 → 提交对账结论 → 继续流程。
 * 只读日志重放阶段不调用 port.submit；对账阶段只调用 port.query。
 */
func resume(dir: String): Int64 {
    let env = Env(dir)
    // 1) 只读重放 + 查询（不派发）
    let recoverer = RunRecoverer(env.store, env.port)
    let report = recoverer.inspect(TENANT, env.runId)
    println("RECOVER ${summary(env)}")
    println("REPORT executed=${report.executed().size} notExecuted=${report.notExecuted().size} " +
        "unknown=${report.unknown().size} comppending=${report.compensations.size}")
    // 2) 工具效果对账
    for (item in report.executed()) {
        let cmd = env.engine.outcomeCommand(item.stepId, item.effectIndex, item.attempt, item.outcome)
        let _ = env.engine.execute(env.grant, RunEnvelope("rc-exec-${item.stepId}-${item.effectIndex}-${item.attempt}", cmd))
    }
    for (item in report.notExecuted()) {
        let eff = match (report.snapshot.effect(item.stepId, item.effectIndex)) {
            case Some(e) => e
            case None => throw AgentException("恢复报告引用了不存在的效果")
        }
        if (eff.delivery == EffectDelivery.Reconcile) {
            // 不可幂等写：不自动重发，记录待人工决议
            println("HOLD-UNKNOWN ${item.stepId}#${item.effectIndex} reconcile-not-resubmitted")
            continue
        }
        // 可幂等写：允许新 attempt 重试（引擎会在提交后派发一次，attempt+1）
        let _ = env.engine.execute(env.grant,
            RunEnvelope("rc-retry-${item.stepId}-${item.effectIndex}-${item.attempt}",
                env.engine.outcomeCommand(item.stepId, item.effectIndex, item.attempt, item.outcome)))
    }
    for (item in report.unknown()) {
        println("HOLD-UNKNOWN ${item.stepId}#${item.effectIndex} ${item.outcome.toString()}")
    }
    // 3) 补偿对账
    for (comp in report.compensations) {
        match (comp.outcome) {
            case ToolOutcome.Executed(digest) =>
                let _ = env.engine.execute(env.grant, RunEnvelope("rc-comp-done-${comp.stepId}-${comp.effectIndex}",
                    CompleteCompensation(comp.stepId, comp.effectIndex, digest)))
            case ToolOutcome.NotExecuted =>
                let _ = env.engine.execute(env.grant, RunEnvelope("rc-comp-not-${comp.stepId}-${comp.effectIndex}",
                    ReconcileCompensation(comp.stepId, comp.effectIndex, false, "")))
            case ToolOutcome.Unknown(reason) =>
                let _ = env.engine.execute(env.grant, RunEnvelope("rc-comp-unk-${comp.stepId}-${comp.effectIndex}",
                    MarkCompensationUnknown(comp.stepId, comp.effectIndex, reason)))
        }
    }
    // 4) 继续流程（驱动到终态）
    let rc = driveToCompletion(env, "all")
    println(reportLine(env))
    rc
}

func status(dir: String): Int64 {
    let env = Env(dir)
    println("STATUS ${summary(env)}")
    0
}

main(args: Array<String>): Int64 {
    if (args.size < 2) {
        eprintln("用法: w14_agent flow <dir> <cutpoint> | resume <dir> | status <dir>")
        return 2
    }
    let mode = args[0]
    if (mode == "flow" && args.size >= 3) {
        return runFlow(args[1], args[2])
    }
    if (mode == "resume" && args.size >= 2) {
        return resume(args[1])
    }
    if (mode == "status" && args.size >= 2) {
        return status(args[1])
    }
    eprintln("未知模式: ${mode}")
    2
}
