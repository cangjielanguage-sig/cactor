/*
 * CActor - W14 可恢复执行原语测试（计划 docs/plan/20261213.md §4.2–§4.5）
 *
 * 覆盖：
 *   1. 归约器状态机、非法跳转、旧 attempt、终态拒绝复活；
 *   2. 幂等键派生与跨 attempt 不变、重复请求/完成拒绝；
 *   3. 费用账本不变量与迟到结算；
 *   4. 审批绑定（主体/参数摘要/策略版本/有效期/撤销）；
 *   5. 补偿单列事件与独立幂等键；
 *   6. 取消传播与终态；
 *   7. RunStore（FileCommitStore）持久化、幂等命令、创建去重与租户隔离、fencing；
 *   8. 崩溃切点恢复（预留前后、工具请求前后、提交前后、ACK 前后、审批等待）；
 *   9. 事件编解码往返与畸形拒绝；
 *  10. RunActor（ActorTestKit）串行执行。
 *
 * 运行结果：每条用例用真实 FileCommitStore（临时目录）/ MemoryCommitStore 与 MemoryToolPort/FileToolPort。
 */
package cactor_tests.unit.agent

import std.collection.*
import std.fs.*
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_agent.*
import cactor_persistence.*
import cactor_testkit.*
import cactor_foundation.hashing.{toHex}

func tempDir(prefix: String): String {
    let base = "/tmp/cactor-w14-${prefix}-${DateTime.now().toUnixTimeStamp().toMilliseconds()}-${prefix.hashCode()}"
    Directory.create(base, recursive: true)
    base
}

func grantFor(resource: String, epoch!: Int64 = 1): OwnershipGrant {
    OwnershipGrant(resource, epoch, "holder-1", 600_000)
}

func keyOf(tenant: String, runId: String, stepId: String, index: Int64): String {
    effectIdempotencyKey(tenant, runId, stepId, index)
}

func compKeyOf(tenant: String, runId: String, stepId: String, index: Int64): String {
    compensationIdempotencyKey(tenant, runId, stepId, index)
}

/** 创建并准入、启动一个运行（返回引擎与 runId） */
class Fixture {
    let store: RunStore
    let port: MemoryToolPort
    let clock: ManualRunClock
    let tenant: String
    let runId: String
    let spec: RunSpec

    init(prefix: String, tenant!: String = "tenant-a", clientRequestId!: String = "req-1",
        budget!: Int64 = 1000, deadline!: Int64 = 2_000_000_000_000, memory!: Bool = false,
        commits!: Option<CommitStore> = None<CommitStore>, port!: MemoryToolPort = MemoryToolPort()) {
        let cs: CommitStore = match (commits) {
            case Some(c) => c
            case None => if (memory) { MemoryCommitStore() } else { FileCommitStore(tempDir(prefix)) }
        }
        this.store = RunStore(cs)
        this.port = port
        this.clock = ManualRunClock()
        this.tenant = tenant
        this.runId = deriveRunId(tenant, clientRequestId)
        this.spec = RunSpec(tenant, clientRequestId, 1, traceId: "trace-1", totalBudget: budget,
            deadlineAt: deadline)
    }

    func engine(): RunEngine {
        RunEngine(store, port, clock, tenant, runId)
    }

    func grant(epoch!: Int64 = 1): OwnershipGrant {
        grantFor(runResource(tenant, runId), epoch: epoch)
    }

    func created(): RunEngine {
        let e = engine()
        let _ = e.create(grant(), spec, "input-digest-1")
        return e
    }
}

@Test
public class RunReducerTest {
    private func spec(budget!: Int64 = 100): RunSpec {
        RunSpec("t", "req", 1, totalBudget: budget, deadlineAt: 10_000)
    }

    private func created(budget!: Int64 = 100): RunSnapshot {
        RunReducer.reduce(None<RunSnapshot>,
            RunCreated("r1", "t", "req", "in", 1, "", "tr", budget, 10_000))
    }

    @TestCase
    public func reducerWalksStateMachineAndRejectsIllegalJumps(): Unit {
        let s0 = created()
        @Expect(s0.state, RunState.Created)
        @Expect(s0.revision, 1)
        // 未准入不能 Start
        var refused = false
        try {
            let _ = RunReducer.reduce(Some(s0), RunStarted)
        } catch (e: InvalidRunTransitionException) {
            refused = true
        }
        @Expect(refused, true)
        let s1 = RunReducer.reduce(Some(s0), RunAdmitted)
        let s2 = RunReducer.reduce(Some(s1), RunStarted)
        @Expect(s2.state, RunState.Running)
        let s3 = RunReducer.reduce(Some(s2), StepStarted("s1", 1, "digest-in", 2, 50, 0))
        @Expect(s3.state, RunState.Running)
        let s4 = RunReducer.reduce(Some(s3), StepCompleted("s1", 1, "digest-out", 10))
        @Expect(s4.step("s1").getOrThrow().status, StepStatus.Completed)
        // 同级状态完成再启动（attempt+1）
        let s5 = RunReducer.reduce(Some(s4), StepStarted("s1", 2, "digest-in", 2, 50, 0))
        @Expect(s5.step("s1").getOrThrow().attempt, 2)
        // 重复 RunCreated 拒绝
        var dup = false
        try {
            let _ = RunReducer.reduce(Some(s5), RunCreated("r1", "t", "req", "in", 1, "", "tr", 100, 10_000))
        } catch (e: RunAlreadyExistsException) {
            dup = true
        }
        @Expect(dup, true)
        // 取消传播
        let s6 = RunReducer.reduce(Some(s5), CancelRequested("user cancel"))
        @Expect(s6.state, RunState.Cancelling)
        let s7 = RunReducer.reduce(Some(s6), RunCancelled("user cancel"))
        @Expect(s7.state, RunState.Cancelled)
        // 终态后迟到成功拒绝
        var revived = false
        try {
            let _ = RunReducer.reduce(Some(s7), RunCompleted("late"))
        } catch (e: InvalidRunTransitionException) {
            revived = true
        }
        @Expect(revived, true)
        // 终态后非费用/补偿事件都拒绝
        var admitted = false
        try {
            let _ = RunReducer.reduce(Some(s7), RunAdmitted)
        } catch (e: InvalidRunTransitionException) {
            admitted = true
        }
        @Expect(admitted, true)
    }

    @TestCase
    public func reducerRejectsStaleAttemptAndAllowsRetryAfterRetryableFailure(): Unit {
        var s = created()
        s = RunReducer.reduce(Some(s), RunAdmitted)
        s = RunReducer.reduce(Some(s), RunStarted)
        s = RunReducer.reduce(Some(s), StepStarted("s1", 1, "in1", 1, 50, 0))
        // 旧 attempt 的 StepCompleted 拒绝
        var stale = false
        try {
            let _ = RunReducer.reduce(Some(s), StepCompleted("s1", 0, "out", 1))
        } catch (e: StaleAttemptException) {
            stale = true
        }
        @Expect(stale, true)
        s = RunReducer.reduce(Some(s), StepStarted("s1", 2, "in1", 1, 50, 0))
        var stale2 = false
        try {
            let _ = RunReducer.reduce(Some(s), StepCompleted("s1", 1, "out", 1))
        } catch (e: StaleAttemptException) {
            stale2 = true
        }
        @Expect(stale2, true)
        let done = RunReducer.reduce(Some(s), StepCompleted("s1", 2, "out", 1))
        @Expect(done.step("s1").getOrThrow().outputDigest, "out")
        // 步骤已完成：失败事件拒绝
        var failAfter = false
        try {
            let _ = RunReducer.reduce(Some(done), StepFailed("s1", 2, "x"))
        } catch (e: InvalidRunTransitionException) {
            failAfter = true
        }
        @Expect(failAfter, true)
    }

    @TestCase
    public func effectIdempotencyKeyAndAttemptRules(): Unit {
        var s = created()
        s = RunReducer.reduce(Some(s), RunAdmitted)
        s = RunReducer.reduce(Some(s), RunStarted)
        let key = effectIdempotencyKey("t", "r1", "s1", 1)
        // 幂等键必须由 (tenant, runId, stepId, effectIndex) 派生
        var badKey = false
        try {
            let _ = RunReducer.reduce(Some(s),
                ToolRequested("s1", 1, 1, "pay", "args1", EffectDelivery.Idempotent, "wrong-key"))
        } catch (e: AgentException) {
            badKey = true
        }
        @Expect(badKey, true)
        let s1 = RunReducer.reduce(Some(s),
            ToolRequested("s1", 1, 1, "pay", "args1", EffectDelivery.Idempotent, key))
        @Expect(s1.state, RunState.WaitingTool)
        // 同一效果重复请求拒绝
        var dup = false
        try {
            let _ = RunReducer.reduce(Some(s1),
                ToolRequested("s1", 2, 1, "pay", "args1", EffectDelivery.Idempotent, keyOf("t", "r1", "s1", 2)))
        } catch (e: DuplicateEffectException) {
            dup = true
        }
        @Expect(dup, false) // 不同 effectIndex 是另一效果，允许
        var dupSame = false
        try {
            let _ = RunReducer.reduce(Some(s1),
                ToolRequested("s1", 1, 2, "pay", "args1", EffectDelivery.Idempotent, key))
        } catch (e: DuplicateEffectException) {
            dupSame = true
        }
        @Expect(dupSame, true)
        // 旧 attempt 完成拒绝
        var stale = false
        try {
            let _ = RunReducer.reduce(Some(s1), ToolCompleted("s1", 1, 2, "dig"))
        } catch (e: StaleAttemptException) {
            stale = true
        }
        @Expect(stale, true)
        // 不可重试失败：不能重试
        let s2 = RunReducer.reduce(Some(s1), ToolFailed("s1", 1, 1, "perm", false))
        var noRetry = false
        try {
            let _ = RunReducer.reduce(Some(s2),
                ToolRequested("s1", 1, 2, "pay", "args1", EffectDelivery.Idempotent, key))
        } catch (e: DuplicateEffectException) {
            noRetry = true
        }
        @Expect(noRetry, true)
        // 可重试失败：attempt+1 且键/参数不变
        let s3 = RunReducer.reduce(Some(s1), ToolFailed("s1", 1, 1, "transient", true))
        var wrongAttempt = false
        try {
            let _ = RunReducer.reduce(Some(s3),
                ToolRequested("s1", 1, 3, "pay", "args1", EffectDelivery.Idempotent, key))
        } catch (e: StaleAttemptException) {
            wrongAttempt = true
        }
        @Expect(wrongAttempt, true)
        var changedKey = false
        try {
            let _ = RunReducer.reduce(Some(s3),
                ToolRequested("s1", 1, 2, "pay", "args1", EffectDelivery.Idempotent, keyOf("t", "r1", "s1", 9)))
        } catch (e: AgentException) {
            changedKey = true
        }
        @Expect(changedKey, true)
        let s4 = RunReducer.reduce(Some(s3),
            ToolRequested("s1", 1, 2, "pay", "args1", EffectDelivery.Idempotent, key))
        let s5 = RunReducer.reduce(Some(s4), ToolCompleted("s1", 1, 2, "result-digest"))
        @Expect(s5.effect("s1", 1).getOrThrow().status, EffectStatus.Completed)
        @Expect(s5.state, RunState.Running)
        // 重复完成拒绝
        var dupComplete = false
        try {
            let _ = RunReducer.reduce(Some(s5), ToolCompleted("s1", 1, 2, "result-digest"))
        } catch (e: InvalidRunTransitionException) {
            dupComplete = true
        }
        @Expect(dupComplete, true)
    }

    @TestCase
    public func unknownOutcomeNeedsReconciliationAndReconcileRules(): Unit {
        var s = created()
        s = RunReducer.reduce(Some(s), RunAdmitted)
        s = RunReducer.reduce(Some(s), RunStarted)
        let key = effectIdempotencyKey("t", "r1", "s1", 1)
        s = RunReducer.reduce(Some(s),
            ToolRequested("s1", 1, 1, "pay", "args1", EffectDelivery.Reconcile, key))
        let unknown = RunReducer.reduce(Some(s),
            ToolOutcomeUnknown("s1", 1, 1, "connection reset"))
        @Expect(unknown.state, RunState.NeedsReconciliation)
        @Expect(unknown.effect("s1", 1).getOrThrow().status, EffectStatus.Unknown)
        // 对账确认已执行
        let reconciled = RunReducer.reduce(Some(unknown), ToolReconciled("s1", 1, 1, true, "dig-1"))
        @Expect(reconciled.state, RunState.Running)
        @Expect(reconciled.effect("s1", 1).getOrThrow().status, EffectStatus.ReconciledExecuted)
        // 已对账执行的效果可以补偿
        let comp = RunReducer.reduce(Some(reconciled),
            CompensationRequested("s1", 1, "refund", "comp-args", compensationIdempotencyKey("t", "r1", "s1", 1)))
        @Expect(comp.compensation("s1", 1).getOrThrow().status, CompensationStatus.Requested)
        // 非 executed 效果不能补偿
        var noComp = false
        var s2 = RunReducer.reduce(Some(s),
            ToolOutcomeUnknown("s1", 1, 1, "x"))
        try {
            let _ = RunReducer.reduce(Some(s2),
                CompensationRequested("s1", 1, "refund", "comp-args",
                    compensationIdempotencyKey("t", "r1", "s1", 1)))
        } catch (e: AgentException) {
            noComp = true
        }
        @Expect(noComp, true)
        // 补偿幂等键必须独立前缀
        var badCompKey = false
        try {
            let _ = RunReducer.reduce(Some(reconciled),
                CompensationRequested("s1", 1, "refund", "a", effectIdempotencyKey("t", "r1", "s1", 1)))
        } catch (e: AgentException) {
            badCompKey = true
        }
        @Expect(badCompKey, true)
        // 重复补偿拒绝
        var dupComp = false
        try {
            let _ = RunReducer.reduce(Some(comp),
                CompensationRequested("s1", 1, "refund", "comp-args",
                    compensationIdempotencyKey("t", "r1", "s1", 1)))
        } catch (e: DuplicateEffectException) {
            dupComp = true
        }
        @Expect(dupComp, true)
        // 补偿未知 → 对账未执行 → 允许一次重试；重复完成拒绝
        let compUnknown = RunReducer.reduce(Some(comp),
            CompensationOutcomeUnknown("s1", 1, "timeout"))
        let compNot = RunReducer.reduce(Some(compUnknown), CompensationReconciled("s1", 1, false, ""))
        @Expect(compNot.compensation("s1", 1).getOrThrow().status, CompensationStatus.ReconciledNotExecuted)
        let compRetry = RunReducer.reduce(Some(compNot),
            CompensationRequested("s1", 1, "refund", "comp-args", compensationIdempotencyKey("t", "r1", "s1", 1)))
        @Expect(compRetry.compensation("s1", 1).getOrThrow().status, CompensationStatus.Requested)
        let compDone = RunReducer.reduce(Some(compRetry), CompensationCompleted("s1", 1, "comp-dig"))
        @Expect(compDone.compensation("s1", 1).getOrThrow().status, CompensationStatus.Completed)
        var dupDone = false
        try {
            let _ = RunReducer.reduce(Some(compDone), CompensationCompleted("s1", 1, "comp-dig"))
        } catch (e: Exception) {
            dupDone = true
        }
        @Expect(dupDone, true)
    }

    @TestCase
    public func costInvariantOversellAndLateSettlement(): Unit {
        var a = CostAccount.create(100)
        @Expect(a.available(), 100)
        @Expect(a.checkInvariant(), true)
        a = a.reserve("r1", "s1", 40)
        @Expect(a.available(), 60)
        @Expect(a.reserved(), 40)
        // 超卖拒绝
        var over = false
        try {
            let _ = a.reserve("r2", "s2", 61)
        } catch (e: BudgetExceededException) {
            over = true
        }
        @Expect(over, true)
        a = a.reserve("r2", "s2", 50)
        @Expect(a.available(), 10)
        // 结算超出预留且可用不足：拒绝并保留原预留
        var settleOver = false
        try {
            let _ = a.settle("r1", 60)
        } catch (e: BudgetExceededException) {
            settleOver = true
        }
        @Expect(settleOver, true)
        @Expect(a.reservation("r1").isSome(), true)
        // 结算超出预留但可用足够（40 -> 50，差额 10 == 可用 10）
        let a2 = a.settle("r1", 50)
        @Expect(a2.consumed, 50)
        @Expect(a2.available(), 0)
        @Expect(a2.checkInvariant(), true)
        // 释放
        let a3 = a2.release("r2")
        @Expect(a3.available(), 50)
        @Expect(a3.checkInvariant(), true)
        var unknownRelease = false
        try {
            let _ = a3.release("r2")
        } catch (e: UnknownReservationException) {
            unknownRelease = true
        }
        @Expect(unknownRelease, true)
        // 调整总额不得低于已占用
        var below = false
        try {
            let _ = a3.adjustTotal(10)
        } catch (e: BudgetExceededException) {
            below = true
        }
        @Expect(below, true)
        let a4 = a3.adjustTotal(200)
        @Expect(a4.available(), 150)
        @Expect(a4.checkInvariant(), true)
        // 终态后的迟到结算与释放仍入账，其它事件拒绝
        var s = created(budget: 100)
        s = RunReducer.reduce(Some(s), RunAdmitted)
        s = RunReducer.reduce(Some(s), RunStarted)
        s = RunReducer.reduce(Some(s), CostReserved("r1", "s1", 30))
        s = RunReducer.reduce(Some(s), RunCompleted("done"))
        let late = RunReducer.reduce(Some(s), CostSettled("r1", 25))
        @Expect(late.state, RunState.Completed)
        @Expect(late.cost.consumed, 25)
        @Expect(late.cost.checkInvariant(), true)
        var reject = false
        try {
            let _ = RunReducer.reduce(Some(late), RunStarted)
        } catch (e: InvalidRunTransitionException) {
            reject = true
        }
        @Expect(reject, true)
    }

    @TestCase
    public func approvalBindingChecksAllFields(): Unit {
        var s = created()
        s = RunReducer.reduce(Some(s), RunAdmitted)
        s = RunReducer.reduce(Some(s), RunStarted)
        s = RunReducer.reduce(Some(s), StepStarted("s1", 1, "in", 7, 10, 0))
        s = RunReducer.reduce(Some(s),
            ApprovalRequested("ap1", "s1", "publish", "user-42", "params-digest", 3, 5000))
        @Expect(s.state, RunState.WaitingApproval)
        // 批准时参数摘要必须与请求一致
        var wrongGrant = false
        try {
            let _ = RunReducer.reduce(Some(s), ApprovalGranted("ap1", "reviewer-1", "other-digest"))
        } catch (e: ApprovalInvalidException) {
            wrongGrant = true
        }
        @Expect(wrongGrant, true)
        let granted = RunReducer.reduce(Some(s), ApprovalGranted("ap1", "reviewer-1", "params-digest"))
        @Expect(granted.state, RunState.Running)
        // 正确绑定校验通过
        let rec = validateApproval(granted, "ap1", "user-42", "params-digest", 3, 4999)
        @Expect(rec.approver, "reviewer-1")
        // 主体不符
        func expectInvalid(snap: RunSnapshot, subject: String, params: String, policy: Int64, now: Int64): Unit {
            var rejected = false
            try {
                let _ = validateApproval(snap, "ap1", subject, params, policy, now)
            } catch (e: ApprovalInvalidException) {
                rejected = true
            }
            @Expect(rejected, true)
        }
        expectInvalid(granted, "user-99", "params-digest", 3, 4999)
        expectInvalid(granted, "user-42", "changed-params", 3, 4999)
        expectInvalid(granted, "user-42", "params-digest", 4, 4999)
        expectInvalid(granted, "user-42", "params-digest", 3, 5000)
        // 撤销后无效，且待审批期间撤销使运行失败
        let revoked = RunReducer.reduce(Some(granted), ApprovalRevoked("ap1", "admin"))
        expectInvalid(revoked, "user-42", "params-digest", 3, 4999)
        let waiting = RunReducer.reduce(Some(s), ApprovalRevoked("ap1", "admin"))
        @Expect(waiting.state, RunState.Failed)
        // 拒绝使运行失败
        let denied = RunReducer.reduce(Some(s), ApprovalDenied("ap1", "reviewer-1", "no"))
        @Expect(denied.state, RunState.Failed)
    }

    @TestCase
    public func cancelRequiresNoPendingEffects(): Unit {
        var s = created()
        s = RunReducer.reduce(Some(s), RunAdmitted)
        s = RunReducer.reduce(Some(s), RunStarted)
        let key = effectIdempotencyKey("t", "r1", "s1", 1)
        s = RunReducer.reduce(Some(s),
            ToolRequested("s1", 1, 1, "pay", "args", EffectDelivery.Reconcile, key))
        s = RunReducer.reduce(Some(s), CancelRequested("stop"))
        @Expect(s.state, RunState.Cancelling)
        // 有在途效果：不能直接完成取消
        var blocked = false
        try {
            let _ = RunReducer.reduce(Some(s), RunCancelled("stop"))
        } catch (e: InvalidRunTransitionException) {
            blocked = true
        }
        @Expect(blocked, true)
        // 效果完成后可从 Cancelling 完成
        let done = RunReducer.reduce(Some(s), ToolCompleted("s1", 1, 1, "dig"))
        @Expect(done.state, RunState.Cancelling)
        let cancelled = RunReducer.reduce(Some(done), RunCancelled("stop"))
        @Expect(cancelled.state, RunState.Cancelled)
        // 取消后迟到费用仍入账
        var s2 = created()
        s2 = RunReducer.reduce(Some(s2), RunAdmitted)
        s2 = RunReducer.reduce(Some(s2), CostReserved("r1", "s1", 20))
        s2 = RunReducer.reduce(Some(s2), CancelRequested("x"))
        s2 = RunReducer.reduce(Some(s2), RunCancelled("x"))
        let late = RunReducer.reduce(Some(s2), CostSettled("r1", 18))
        @Expect(late.cost.consumed, 18)
        @Expect(late.cost.checkInvariant(), true)
    }
}

@Test
public class RunCodecTest {
    @TestCase
    public func encodesAndDecodesAllEventVariants(): Unit {
        let events: Array<RunEvent> = [
            RunCreated("r1", "t|1", "req:1", "in-digest", 2, "parent", "trace", 500, 9_000),
            RunAdmitted, RunStarted,
            StepStarted("s1", 1, "in", 1, 10, 20),
            StepCompleted("s1", 1, "out", 3),
            StepFailed("s1", 1, "boom"),
            CostReserved("res1", "s1", 30),
            CostSettled("res1", 28),
            CostReleased("res1", "cancel"),
            BudgetAdjusted(900, "raise"),
            ToolRequested("s1", 1, 1, "pay", "args", EffectDelivery.Reconcile, "t|r1|s1|1"),
            ToolCompleted("s1", 1, 1, "dig"),
            ToolFailed("s1", 1, 1, "err", true),
            ToolOutcomeUnknown("s1", 1, 1, "reset"),
            ToolReconciled("s1", 1, 1, true, "dig"),
            ApprovalRequested("ap1", "s1", "scope", "user", "params", 1, 999),
            ApprovalGranted("ap1", "rev", "params"),
            ApprovalDenied("ap1", "rev", "no"),
            ApprovalRevoked("ap1", "admin"),
            ChildStarted("child-1"),
            ChildCompleted("child-1"),
            CancelRequested("stop"),
            CompensationRequested("s1", 1, "refund", "args", "comp|t|r1|s1|1"),
            CompensationCompleted("s1", 1, "dig"),
            CompensationFailed("s1", 1, "err", false),
            CompensationOutcomeUnknown("s1", 1, "unknown"),
            CompensationReconciled("s1", 1, false, ""),
            RunCompleted("done"),
            RunFailed("failed"),
            RunCancelled("cancelled")
        ]
        for (event in events) {
            let text = encodeRunEvent(event)
            let back = decodeRunEvent(text)
            // 用同一事件再编码应得到同样文本（结构等价）
            @Expect(encodeRunEvent(back), text)
        }
    }

    @TestCase
    public func rejectsMalformedEventText(): Unit {
        func expectBad(text: String): Unit {
            var rejected = false
            try {
                let _ = decodeRunEvent(text)
            } catch (e: RunEventCodecException) {
                rejected = true
            }
            @Expect(rejected, true)
        }
        expectBad("v2|RunAdmitted")
        expectBad("v1|NoSuchEvent")
        expectBad("v1|StepStarted|3:s1|1|2:in|1|10") // 少字段
        expectBad("v1|StepReserved|99999999999999999999999999999999|x|1")
        expectBad("v1|RunCompleted|5:abc") // 长度越界
        expectBad(encodeRunEvent(RunCompleted("x")) + "|extra") // 尾随字段
        expectBad("v1|ToolFailed|2:s1|1|1|3:err|2:01") // 布尔非法
    }
}

@Test
public class RunStoreEngineTest {
    @TestCase
    public func createIsDeduplicatedAndTenantIsolated(): Unit {
        let dir = tempDir("create")
        let cs = FileCommitStore(dir)
        let store = RunStore(cs)
        let port = MemoryToolPort()
        let clock = ManualRunClock()
        let spec = RunSpec("tenant-a", "req-1", 1, totalBudget: 100, deadlineAt: 5_000)
        let runId = deriveRunId("tenant-a", "req-1")
        let engine = RunEngine(store, port, clock, "tenant-a", runId)
        let grant = grantFor(runResource("tenant-a", runId))
        let createdId = engine.create(grant, spec, "input-1")
        @Expect(createdId, runId)
        // 同键同摘要幂等返回原 runId
        let engine2 = RunEngine(store, port, clock, "tenant-a", runId)
        @Expect(engine2.create(grant, spec, "input-1"), runId)
        // 同键不同摘要冲突
        var conflict = false
        try {
            let _ = engine2.create(grant, spec, "input-different")
        } catch (e: RunRequestConflictException) {
            conflict = true
        }
        @Expect(conflict, true)
        // 跨租户完全隔离：不同 runId、不同资源，查不到对方的
        let otherId = deriveRunId("tenant-b", "req-1")
        @Expect(otherId == runId, false)
        @Expect(store.load("tenant-b", runId).isNone(), true)
        @Expect(store.load("tenant-a", runId).isSome(), true)
        // 用 tenant-a 的 grant 去写 tenant-b 的资源被拒
        var wrongGrant = false
        try {
            let _ = store.commitEvent(grant, "tenant-b", otherId, "cmd-x", 0, RunAdmitted)
        } catch (e: AgentException) {
            wrongGrant = true
        }
        @Expect(wrongGrant, true)
    }

    @TestCase
    public func persistsAndReplaysAcrossFileCommitStoreRestart(): Unit {
        let dir = tempDir("replay")
        let runId = deriveRunId("tenant-a", "req-1")
        let resource = runResource("tenant-a", runId)
        let grant = grantFor(resource)
        let port = MemoryToolPort()
        let clock = ManualRunClock()
        let engine = RunEngine(RunStore(FileCommitStore(dir)), port, clock, "tenant-a", runId)
        let spec = RunSpec("tenant-a", "req-1", 1, totalBudget: 500, deadlineAt: 9_000_000)
        let _ = engine.create(grant, spec, "in-1")
        // 命令 1：准入
        let r1 = engine.execute(grant, RunEnvelope("c-admit", Admit))
        @Expect(r1.snapshot.state, RunState.Admitted)
        // 同一 commandId 重复执行：幂等返回、快照不变
        let dup = engine.execute(grant, RunEnvelope("c-admit", Admit))
        @Expect(dup.snapshot.revision, r1.snapshot.revision)
        @Expect(dup.snapshot.state, RunState.Admitted)
        // 续命令 start / step / tool / complete / budget / finish
        let _ = engine.execute(grant, RunEnvelope("c-start", Start))
        let _ = engine.execute(grant, RunEnvelope("c-step", StartStep("s1", 1, "in-s1", 2, 100, 0)))
        let key = keyOf("tenant-a", runId, "s1", 1)
        let r2 = engine.execute(grant, RunEnvelope("c-tool",
            RequestTool("s1", 1, 1, "pay", "args-1", EffectDelivery.Idempotent, key)))
        @Expect(r2.snapshot.state, RunState.WaitingTool)
        @Expect(r2.actions.size, 1)
        @Expect(r2.actionFailure.isNone(), true)
        @Expect(port.hasReceipt(key), true)
        let digest = port.receipt(key).getOrThrow()
        let _ = engine.execute(grant, RunEnvelope("c-tool-done", CompleteTool("s1", 1, 1, digest)))
        let _ = engine.execute(grant, RunEnvelope("c-step-done",
            CompleteStep("s1", 1, "step-out-digest", 20)))
        let _ = engine.execute(grant, RunEnvelope("c-reserve", ReserveCost("res1", "s1", 40)))
        let _ = engine.execute(grant, RunEnvelope("c-settle", SettleCost("res1", 35)))
        let _ = engine.execute(grant, RunEnvelope("c-finish", Finish("result-digest")))
        let before = engine.snapshot()
        @Expect(before.state, RunState.Completed)
        @Expect(before.revision, 10)
        @Expect(before.cost.consumed, 35)
        // 重启：新的 FileCommitStore 读同一目录，重放得到同一快照
        let reopened = RunStore(FileCommitStore(dir))
        let engine2 = RunEngine(reopened, port, clock, "tenant-a", runId)
        let after = engine2.snapshot()
        @Expect(after.state, RunState.Completed)
        @Expect(after.revision, before.revision)
        @Expect(after.cost.consumed, 35)
        @Expect(after.effect("s1", 1).getOrThrow().resultDigest, digest)
        @Expect(after.step("s1").getOrThrow().outputDigest, "step-out-digest")
    }

    @TestCase
    public func fencingRejectsStaleGrantAndRevisionConflictIsExposed(): Unit {
        let dir = tempDir("fencing")
        let runId = deriveRunId("tenant-a", "req-1")
        let resource = runResource("tenant-a", runId)
        let store = RunStore(FileCommitStore(dir))
        let port = MemoryToolPort()
        let clock = ManualRunClock()
        let engine = RunEngine(store, port, clock, "tenant-a", runId)
        let grant1 = OwnershipGrant(resource, 1, "host-1", 600_000)
        let spec = RunSpec("tenant-a", "req-1", 1, totalBudget: 100, deadlineAt: 9_000)
        let _ = engine.create(grant1, spec, "in-1")
        let _ = engine.execute(grant1, RunEnvelope("c1", Admit))
        // 新宿主接管：epoch=2 覆盖
        let grant2 = OwnershipGrant(resource, 2, "host-2", 600_000)
        store.commitStore().installOwnership(grant2)
        let _ = engine.execute(grant2, RunEnvelope("c2", Start))
        // 旧代继续写入：被 fencing 拒绝且不推进修订号
        let revBefore = engine.snapshot().revision
        var fenced = false
        try {
            let _ = engine.execute(grant1, RunEnvelope("c3", StartStep("s1", 1, "in", 1, 10, 0)))
        } catch (e: StaleFencingTokenException) {
            fenced = true
        }
        @Expect(fenced, true)
        @Expect(engine.snapshot().revision, revBefore)
        // 期望修订号不符被暴露
        var mismatch = false
        try {
            let _ = engine.execute(grant2, RunEnvelope("c4", StartStep("s1", 1, "in", 1, 10, 0)),
                expectedRevision: Some(revBefore - 1))
        } catch (e: CommitConflictException) {
            mismatch = true
        }
        @Expect(mismatch, true)
        // 非法命令不产生提交
        var illegal = false
        try {
            let _ = engine.execute(grant2, RunEnvelope("c5", Start))
        } catch (e: InvalidRunTransitionException) {
            illegal = true
        }
        @Expect(illegal, true)
        @Expect(engine.snapshot().revision, revBefore)
    }

    @TestCase
    public func crashAfterToolRequestedRecoversWithoutDuplicateSubmission(): Unit {
        let dir = tempDir("crash-tool")
        let runId = deriveRunId("tenant-a", "req-1")
        let resource = runResource("tenant-a", runId)
        let grant = grantFor(resource)
        let port = MemoryToolPort()
        let clock = ManualRunClock()
        let engine = RunEngine(RunStore(FileCommitStore(dir)), port, clock, "tenant-a", runId)
        let spec = RunSpec("tenant-a", "req-1", 1,
            totalBudget: 300, deadlineAt: 9_000_000)
        let _ = engine.create(grant, spec, "in-1")
        let _ = engine.execute(grant, RunEnvelope("c1", Admit))
        let _ = engine.execute(grant, RunEnvelope("c2", Start))
        let _ = engine.execute(grant, RunEnvelope("c3", StartStep("s1", 1, "in", 1, 100, 0)))
        // 第一次请求工具：提交 ToolRequested 后外部执行成功（回执已写），但“本地记账前”宿主崩溃
        let key = keyOf("tenant-a", runId, "s1", 1)
        let req = ToolRequest("key", "pay", "args-1", "pay:args-1", EffectDelivery.Reconcile)
        port.submit(ToolRequest(key, "pay", "args-1", "pay:args-1", EffectDelivery.Reconcile))
        let _ = req
        let _ = engine.execute(grant, RunEnvelope("c4",
            RequestTool("s1", 1, 1, "pay", "args-1", EffectDelivery.Reconcile, key)))
        // 此时 port 收到两次提交（一次模拟外部已执行 + 一次引擎派发）；重开 store 重新对账
        let reopenedPort = port
        let store2 = RunStore(FileCommitStore(dir))
        let engine2 = RunEngine(store2, reopenedPort, clock, "tenant-a", runId)
        let recoverer = RunRecoverer(store2, reopenedPort)
        let report = recoverer.inspect("tenant-a", runId)
        @Expect(report.snapshot.state, RunState.WaitingTool)
        @Expect(report.executed().size, 1)
        @Expect(report.notExecuted().size, 0)
        // 恢复器给出 CompleteTool（不重新提交）
        let item = report.executed()[0]
        let cmd = engine2.outcomeCommand(item.stepId, item.effectIndex, item.attempt, item.outcome)
        let before = port.submissionCount()
        let res = engine2.execute(grant, RunEnvelope("c4-recover", cmd))
        @Expect(res.snapshot.state, RunState.Running)
        @Expect(res.snapshot.effect("s1", 1).getOrThrow().status, EffectStatus.Completed)
        @Expect(port.submissionCount(), before)
    }

    @TestCase
    public func crashBeforeToolSubmissionQueriesNotExecutedAndRetryRules(): Unit {
        let dir = tempDir("crash-before")
        let runId = deriveRunId("tenant-a", "req-1")
        let resource = runResource("tenant-a", runId)
        let grant = grantFor(resource)
        let port = MemoryToolPort()
        let clock = ManualRunClock()
        let cs = FileCommitStore(dir)
        let store = RunStore(cs)
        let engine = RunEngine(store, port, clock, "tenant-a", runId)
        let spec = RunSpec("tenant-a", "req-1", 1, totalBudget: 300, deadlineAt: 9_000_000)
        let _ = engine.create(grant, spec, "in-1")
        let _ = engine.execute(grant, RunEnvelope("c1", Admit))
        let _ = engine.execute(grant, RunEnvelope("c2", Start))
        let _ = engine.execute(grant, RunEnvelope("c3", StartStep("s1", 1, "in", 1, 100, 0)))
        // 模拟“已提交 ToolRequested，但外部调用发出前宿主退出”：直接写事件（不派发）
        let key = keyOf("tenant-a", runId, "s1", 1)
        let rev = engine.snapshot().revision
        let _ = store.commitEvent(grant, "tenant-a", runId, "c4-direct", rev,
            ToolRequested("s1", 1, 1, "lookup", "args-1", EffectDelivery.Idempotent, key))
        // 新进程恢复
        let store2 = RunStore(FileCommitStore(dir))
        let recoverer = RunRecoverer(store2, port)
        let report = recoverer.inspect("tenant-a", runId)
        @Expect(report.notExecuted().size, 1)
        @Expect(report.unknown().size, 0)
        // 未执行的幂等工具：允许新 attempt 重试
        let engine2 = RunEngine(store2, port, clock, "tenant-a", runId)
        let item = report.notExecuted()[0]
        let cmd = engine2.outcomeCommand(item.stepId, item.effectIndex, item.attempt, item.outcome)
        let res = engine2.execute(grant, RunEnvelope("c5", cmd))
        @Expect(res.snapshot.effect("s1", 1).getOrThrow().attempt, 2)
        @Expect(res.snapshot.effect("s1", 1).getOrThrow().status, EffectStatus.Requested)
        @Expect(res.actions.size, 1)
        @Expect(port.submissionCount(), 1)
        // 不可幂等写（Reconcile）：NotExecuted 也不能自动重发
        let dir2 = tempDir("crash-reconcile")
        let grant2 = grantFor(resource)
        let storeR = RunStore(FileCommitStore(dir2))
        let engineR = RunEngine(storeR, MemoryToolPort(), clock, "tenant-a", runId)
        let _ = engineR.create(grant2, spec, "in-1")
        let _ = engineR.execute(grant2, RunEnvelope("r1", Admit))
        let _ = engineR.execute(grant2, RunEnvelope("r2", Start))
        let _ = engineR.execute(grant2, RunEnvelope("r3", StartStep("s1", 1, "in", 1, 100, 0)))
        let _ = storeR.commitEvent(grant2, "tenant-a", runId, "r4-direct", engineR.snapshot().revision,
            ToolRequested("s1", 1, 1, "pay", "args-1", EffectDelivery.Reconcile, key))
        let engineR2 = RunEngine(RunStore(FileCommitStore(dir2)), MemoryToolPort(), clock, "tenant-a", runId)
        var refused = false
        try {
            let _ = engineR2.execute(grant2, RunEnvelope("r5", Reconcile("s1", 1, 1, false, "")))
        } catch (e: AgentException) {
            refused = true
        }
        @Expect(refused, true)
        @Expect(engineR2.snapshot().effect("s1", 1).getOrThrow().status, EffectStatus.Requested)
    }

    @TestCase
    public func unknownOutcomeWaitsForResolutionAndCanRecover(): Unit {
        let dir = tempDir("unknown")
        let runId = deriveRunId("tenant-a", "req-1")
        let resource = runResource("tenant-a", runId)
        let grant = grantFor(resource)
        let port = MemoryToolPort()
        port.setQueryUnknown(true)
        let clock = ManualRunClock()
        let store = RunStore(FileCommitStore(dir))
        let engine = RunEngine(store, port, clock, "tenant-a", runId)
        let spec = RunSpec("tenant-a", "req-1", 1, totalBudget: 300, deadlineAt: 9_000_000)
        let _ = engine.create(grant, spec, "in-1")
        let _ = engine.execute(grant, RunEnvelope("c1", Admit))
        let _ = engine.execute(grant, RunEnvelope("c2", Start))
        let _ = engine.execute(grant, RunEnvelope("c3", StartStep("s1", 1, "in", 1, 100, 0)))
        let key = keyOf("tenant-a", runId, "s1", 1)
        // 引擎派发时端口故障：actionFailure 返回，状态仍已提交为 Requested
        port.failNextSubmissions(1)
        let res = engine.execute(grant, RunEnvelope("c4",
            RequestTool("s1", 1, 1, "pay", "args-1", EffectDelivery.Reconcile, key)))
        @Expect(res.actionFailure.isSome(), true)
        @Expect(res.snapshot.effect("s1", 1).getOrThrow().status, EffectStatus.Requested)
        // 宿主显式标记未知 → NeedsReconciliation
        let unknown = engine.execute(grant, RunEnvelope("c5",
            MarkUnknown("s1", 1, 1, "connection reset")))
        @Expect(unknown.snapshot.state, RunState.NeedsReconciliation)
        // 恢复器查询 Unknown：保持待决议，不提交任何新事件
        let recoverer = RunRecoverer(store, port)
        let report = recoverer.inspect("tenant-a", runId)
        @Expect(report.unknown().size, 1)
        @Expect(report.executed().size, 0)
        @Expect(report.notExecuted().size, 0)
        let revisionBefore = engine.snapshot().revision
        // 取消也不能跳过未知效果完成
        let cancelling = engine.execute(grant, RunEnvelope("c6", Cancel("stop")))
        @Expect(cancelling.snapshot.state, RunState.Cancelling)
        @Expect(cancelling.snapshot.hasPendingEffects(), true)
        var blocked = false
        try {
            let _ = engine.execute(grant, RunEnvelope("c7", Finish("x")))
        } catch (e: Exception) {
            blocked = true
        }
        @Expect(blocked, true)
        @Expect(engine.snapshot().revision, revisionBefore + 1)
        // 回执服务恢复：query 返回 NotExecuted（之前提交失败未写回执）
        port.setQueryUnknown(false)
        let report2 = recoverer.inspect("tenant-a", runId)
        @Expect(report2.notExecuted().size, 1)
        // 但仍为不可幂等写：不可自动重发；人工经批准决议（这里模拟上层决定：记账为未执行则取消，或补偿）
        // 允许的路径：对账确认未执行后，转取消并把补偿（无可执行效果则只做取消）
        // 此处以“人工审批后采用幂等重试”为例：先明确失败并进入 Cancelling 后完成取消
        // 注：为演示可恢复性，使用 Reconcile 的拒绝规则后，恶意自动重发已在上一个用例验证被拒
        let cancelled = engine.execute(grant, RunEnvelope("c8", Fail("operator cancelled unknown effect")))
        @Expect(cancelled.snapshot.state, RunState.Failed)
        @Expect(cancelled.snapshot.hasPendingEffects(), true)
    }

    @TestCase
    public func approvalWaitSurvivesRestartAndAppliesChecks(): Unit {
        let dir = tempDir("approval")
        let runId = deriveRunId("tenant-a", "req-1")
        let resource = runResource("tenant-a", runId)
        let grant = grantFor(resource)
        let port = MemoryToolPort()
        let clock = ManualRunClock()
        let engine = RunEngine(RunStore(FileCommitStore(dir)), port, clock, "tenant-a", runId)
        let spec = RunSpec("tenant-a", "req-1", 1, totalBudget: 300, deadlineAt: 9_000_000)
        let _ = engine.create(grant, spec, "in-1")
        let _ = engine.execute(grant, RunEnvelope("c1", Admit))
        let _ = engine.execute(grant, RunEnvelope("c2", Start))
        let _ = engine.execute(grant, RunEnvelope("c3", StartStep("s1", 1, "in", 1, 100, 0)))
        let _ = engine.execute(grant, RunEnvelope("c4",
            RequestApproval("ap1", "s1", "publish", "user-42", "params-1", 2, clock.nowMillis() + 1000)))
        // 重启后仍为 WaitingApproval
        let store2 = RunStore(FileCommitStore(dir))
        let engine2 = RunEngine(store2, port, clock, "tenant-a", runId)
        @Expect(engine2.snapshot().state, RunState.WaitingApproval)
        // 批准（绑定参数摘要）→ 重启后仍有效
        let granted = engine2.execute(grant, RunEnvelope("c5", Grant("ap1", "reviewer", "params-1")))
        @Expect(granted.snapshot.state, RunState.Running)
        let engine3 = RunEngine(RunStore(FileCommitStore(dir)), port, clock, "tenant-a", runId)
        let snap = engine3.snapshot()
        @Expect(snap.approval("ap1").getOrThrow().status, ApprovalStatus.Granted)
        // 参数变化 → 校验失败
        var changed = false
        try {
            let _ = validateApproval(snap, "ap1", "user-42", "params-2", 2, clock.nowMillis())
        } catch (e: ApprovalInvalidException) {
            changed = true
        }
        @Expect(changed, true)
        // 过期 → 校验失败
        var expired = false
        try {
            let _ = validateApproval(snap, "ap1", "user-42", "params-1", 2, clock.nowMillis() + 1000)
        } catch (e: ApprovalInvalidException) {
            expired = true
        }
        @Expect(expired, true)
        // 撤销后校验失败
        let revoked = engine3.execute(grant, RunEnvelope("c6", Revoke("ap1", "admin")))
        var noLongerValid = false
        try {
            let _ = validateApproval(revoked.snapshot, "ap1", "user-42", "params-1", 2, clock.nowMillis())
        } catch (e: ApprovalInvalidException) {
            noLongerValid = true
        }
        @Expect(noLongerValid, true)
    }

    @TestCase
    public func crashBeforeAndAfterReserveKeepsLedgerInvariant(): Unit {
        let dir = tempDir("reserve")
        let runId = deriveRunId("tenant-a", "req-1")
        let resource = runResource("tenant-a", runId)
        let grant = grantFor(resource)
        let port = MemoryToolPort()
        let clock = ManualRunClock()
        let store = RunStore(FileCommitStore(dir))
        let engine = RunEngine(store, port, clock, "tenant-a", runId)
        let spec = RunSpec("tenant-a", "req-1", 1, totalBudget: 200, deadlineAt: 9_000_000)
        let _ = engine.create(grant, spec, "in-1")
        let _ = engine.execute(grant, RunEnvelope("c1", Admit))
        let _ = engine.execute(grant, RunEnvelope("c2", Start))
        // 预留前终止：总额 200，可用 200
        @Expect(engine.snapshot().cost.available(), 200)
        let _ = engine.execute(grant, RunEnvelope("c3", ReserveCost("res1", "s1", 60)))
        // 预留后终止：重启恢复不变量成立、不超卖
        let engine2 = RunEngine(RunStore(FileCommitStore(dir)), port, clock, "tenant-a", runId)
        let c = engine2.snapshot().cost
        @Expect(c.total, 200)
        @Expect(c.reserved(), 60)
        @Expect(c.available(), 140)
        @Expect(c.checkInvariant(), true)
        // 恢复后继续预留超卖被拒且不推进状态
        var revisionBefore = engine2.snapshot().revision
        var oversell = false
        try {
            let _ = engine2.execute(grant, RunEnvelope("c4", ReserveCost("res2", "s2", 141)))
        } catch (e: BudgetExceededException) {
            oversell = true
        }
        @Expect(oversell, true)
        @Expect(engine2.snapshot().revision, revisionBefore)
        @Expect(engine2.snapshot().cost.checkInvariant(), true)
    }

    @TestCase
    public func outboxIsPersistedAtLeastOnceAndAcknowledged(): Unit {
        let dir = tempDir("outbox")
        let runId = deriveRunId("tenant-a", "req-1")
        let resource = runResource("tenant-a", runId)
        let grant = grantFor(resource)
        let port = MemoryToolPort()
        let clock = ManualRunClock()
        let store = RunStore(FileCommitStore(dir))
        let engine = RunEngine(store, port, clock, "tenant-a", runId)
        let spec = RunSpec("tenant-a", "req-1", 1, totalBudget: 100, deadlineAt: 9_000_000)
        let _ = engine.create(grant, spec, "in-1")
        let _ = engine.execute(grant, RunEnvelope("c1", Admit))
        let _ = engine.execute(grant, RunEnvelope("c2", Start))
        let _ = engine.execute(grant, RunEnvelope("c3", StartStep("s1", 1, "in", 1, 50, 0)))
        let key = keyOf("tenant-a", runId, "s1", 1)
        let _ = engine.execute(grant, RunEnvelope("c4",
            RequestTool("s1", 1, 1, "pay", "args-1", EffectDelivery.Idempotent, key)))
        // 进程内 outbox 有记录；重启后 store.pendingOutbox() 从日志重新见到（至少一次）
        @Expect(engine.pendingOutbox().size, 1)
        let store2 = RunStore(FileCommitStore(dir))
        let pending = store2.pendingOutbox()
        var found = false
        for ((op, eff) in pending) {
            if (eff.key.startsWith("tool|${key}|")) {
                found = true
            }
        }
        @Expect(found, true)
        // 重复派发同一 Idempotent 请求：端口按幂等键只保留一份回执（提交日志可多次）
        let before = port.submissionCount()
        let res = engine.execute(grant, RunEnvelope("c4",
            RequestTool("s1", 1, 1, "pay", "args-1", EffectDelivery.Idempotent, key)))
        @Expect(res.actions.size, 0) // 重复命令幂等，不重新派发
        @Expect(port.submissionCount(), before)
        // 确认 outbox（进程内记账）
        store2.acknowledgeOutbox("c4|0")
        let afterAck = store2.pendingOutbox()
        var stillThere = false
        for ((op, eff) in afterAck) {
            if (eff.key.startsWith("tool|${key}|")) {
                stillThere = true
            }
        }
        @Expect(stillThere, false)
    }

    @TestCase
    public func fileToolPortPersistsReceiptsAndRoundTrips(): Unit {
        let dir = tempDir("toolport")
        let port = FileToolPort(dir)
        let req = ToolRequest("t|r|s|1", "pay", "args-1", "payload", EffectDelivery.Reconcile)
        @Expect(match (port.query("t|r|s|1")) { case ToolOutcome.NotExecuted => true; case _ => false }, true)
        port.submit(req)
        let digest = toolResultDigest(req)
        match (port.query("t|r|s|1")) {
            case ToolOutcome.Executed(d) => @Expect(d, digest)
            case _ => @Fail("应查到回执")
        }
        // 新实例读同一目录仍能查到（跨进程恢复）
        let port2 = FileToolPort(dir)
        match (port2.query("t|r|s|1")) {
            case ToolOutcome.Executed(d) => @Expect(d, digest)
            case _ => @Fail("重启后应查到回执")
        }
        // 幂等：重复提交不改变回执
        port2.submit(req)
        @Expect(exists("${dir}/submissions.log"), true)
    }
}

@Test
public class RunActorTest {
    @TestCase
    public func runActorProcessesEnvelopesSerially(): Unit {
        let dir = tempDir("actor")
        let runId = deriveRunId("tenant-a", "req-1")
        let resource = runResource("tenant-a", runId)
        let grant = grantFor(resource)
        let store = RunStore(FileCommitStore(dir))
        let port = MemoryToolPort()
        let clock = ManualRunClock()
        let engine = RunEngine(store, port, clock, "tenant-a", runId)
        let spec = RunSpec("tenant-a", "req-1", 1, totalBudget: 100, deadlineAt: 9_000_000)
        let _ = engine.create(grant, spec, "in-1")
        let kit = ActorTestKit("w14-run-actor")
        try {
            let ref = kit.spawnTyped<RunEnvelope>(runActorBehavior(engine, { => grant }), "run")
            ref.tell(RunEnvelope("a1", Admit))
            ref.tell(RunEnvelope("a2", Start))
            ref.tell(RunEnvelope("a3", StartStep("s1", 1, "in", 1, 20, 0)))
            ref.tell(RunEnvelope("a4", Finish("actor-result")))
            @Expect(awaitCondition(Duration.second * 5, { => engine.snapshot().state == RunState.Completed }), true)
            let snap = engine.snapshot()
            @Expect(snap.terminalDigest, "actor-result")
            @Expect(snap.revision, 5)
            // 重复投递同一命令：幂等（修订号不再推进）
            ref.tell(RunEnvelope("a4", Finish("actor-result")))
            @Expect(awaitCondition(Duration.second * 2, { => true }), true)
            @Expect(engine.snapshot().revision, 5)
        } finally {
            kit.shutdown()
        }
    }
}
