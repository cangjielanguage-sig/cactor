/*
 * CActor - 经典 EventSourcedActor 恢复序号连续性（G0-5 / P1-3）
 *
 *   - 快照 seq=5、deleteTo(10) 后重启：快照之后的 6..10 已丢失，恢复必须失败（抛 PersistenceException），
 *     此前直接把序号提到最高序号，在少了 5 个事件的状态上静默继续；
 *   - 没有快照却删过事件（日志从 4 开始）同样拒绝恢复；
 *   - 正常场景照常：无快照全量重放、有快照重放其后事件、deleteTo 只删到快照（含快照之后没有事件）时序号不回退。
 *
 * 直接调用 preStart()（与运行时启动、监督重启 postRestart 走同一个 recover），同步断言，无需等待。
 */
package cactor_tests.unit.persistence

import std.sync.*
import std.convert.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_core.message.{Message, MessageResult}
import cactor_core.context.{ActorContext}
import cactor_persistence.{EventSourcedActor, EventStore, SnapshotStore, MemoryEventStore, MemorySnapshotStore,
    BasicEvent, BasicSnapshot, Event, PersistenceException}

/** 每个事件把 total 加上事件数据；快照保存 total */
class GapLedger <: EventSourcedActor {
    var total: Int64 = 0
    let completions: AtomicInt64

    init(events: EventStore, snapshots: SnapshotStore, completions: AtomicInt64) {
        super(events, snapshots, 0)
        this.completions = completions
    }

    public prop name: String { get() { "GapLedger" } }
    public prop description: String { get() { "GapLedger" } }

    public func persistenceId(): String { "gap-ledger" }

    public func handleCommand(message: Message, context: ActorContext): MessageResult {
        MessageResult.Handled
    }

    public func applyEvent(event: Event): Unit {
        total += Int64.parse(event.getEventData())
    }

    public func snapshotState(): Option<String> { Some("${total}") }

    public func restoreSnapshot(state: String): Unit {
        total = Int64.parse(state)
    }

    public func onRecoveryCompleted(): Unit {
        completions.fetchAdd(1)
        ()
    }
}

/** 写入 n 个数据为 "1" 的事件，序号 1..n */
func seedLedger(store: EventStore, n: Int64): Unit {
    let batch = Array<Event>(n, { i => BasicEvent("gap-${i + 1}", "gap-ledger", "Added", "1") })
    store.append("gap-ledger", batch, 0) |> ignoreCount
}

/** 跑一次恢复，返回恢复失败的异常（成功返回 None） */
func recoverFailure(actor: GapLedger): Option<PersistenceException> {
    try {
        actor.preStart()
        None
    } catch (e: PersistenceException) {
        Some(e)
    }
}

@Test
public class ClassicRecoveryGapTest {
    @TestCase
    func deleteBeyondSnapshotFailsRecovery(): Unit {
        let events = MemoryEventStore()
        let snaps = MemorySnapshotStore()
        seedLedger(events, 10)
        snaps.saveSnapshot(BasicSnapshot("gap-ledger", 5, "5"))
        events.deleteTo("gap-ledger", 10)
        let completions = AtomicInt64(0)
        let failure = recoverFailure(GapLedger(events, snaps, completions))
        @Expect(failure.isSome(), true)
        if (let Some(e) <- failure) {
            @Expect(e.message.contains("6..10"), true)
        }
        @Expect(completions.load(), 0)
    }

    @TestCase
    func snapshotAheadOfJournalFailsRecovery(): Unit {
        // P0-4：快照序号 10 领先日志最高序号 5（日志被截断 / 回滚到旧备份）。
        // 修复前：from>to 循环为空 + expected<=highest 不触发 → 静默"恢复成功"，此后每次 append 都冲突。
        // 修复后：显式拒绝，且错误信息点出两个序号，便于分辨"数据损坏"与"配置错误"。
        let events = MemoryEventStore()
        let snaps = MemorySnapshotStore()
        seedLedger(events, 5)
        snaps.saveSnapshot(BasicSnapshot("gap-ledger", 10, "10"))
        let completions = AtomicInt64(0)
        let failure = recoverFailure(GapLedger(events, snaps, completions))
        @Expect(failure.isSome(), true)
        if (let Some(e) <- failure) {
            @Expect(e.message.contains("领先"), true)
            @Expect(e.message.contains("10"), true)
            @Expect(e.message.contains("5"), true)
        }
        @Expect(completions.load(), 0)
    }

    @TestCase
    func gapInsideReplayFailsRecovery(): Unit {
        // 没有快照却删掉了 1..3：重放从 4 开始，缺口在重放过程中被发现
        let events = MemoryEventStore()
        seedLedger(events, 10)
        events.deleteTo("gap-ledger", 3)
        let completions = AtomicInt64(0)
        let failure = recoverFailure(GapLedger(events, MemorySnapshotStore(), completions))
        @Expect(failure.isSome(), true)
        if (let Some(e) <- failure) {
            @Expect(e.message.contains("1..3"), true)
        }
        @Expect(completions.load(), 0)
    }

    @TestCase
    func recoversWithoutSnapshot(): Unit {
        let events = MemoryEventStore()
        seedLedger(events, 10)
        let completions = AtomicInt64(0)
        let actor = GapLedger(events, MemorySnapshotStore(), completions)
        @Expect(recoverFailure(actor).isNone(), true)
        @Expect(actor.total, 10)
        @Expect(actor.lastSequenceNr(), 10)
        @Expect(actor.replayedEventCount(), 10)
        @Expect(completions.load(), 1)
    }

    @TestCase
    func recoversFromSnapshotPlusTail(): Unit {
        let events = MemoryEventStore()
        let snaps = MemorySnapshotStore()
        seedLedger(events, 10)
        snaps.saveSnapshot(BasicSnapshot("gap-ledger", 5, "5"))
        let actor = GapLedger(events, snaps, AtomicInt64(0))
        @Expect(recoverFailure(actor).isNone(), true)
        @Expect(actor.total, 10)
        @Expect(actor.lastSequenceNr(), 10)
        @Expect(actor.replayedEventCount(), 5)
    }

    @TestCase
    func deleteUpToSnapshotStillRecovers(): Unit {
        let events = MemoryEventStore()
        let snaps = MemorySnapshotStore()
        seedLedger(events, 10)
        snaps.saveSnapshot(BasicSnapshot("gap-ledger", 5, "5"))
        events.deleteTo("gap-ledger", 5)
        let actor = GapLedger(events, snaps, AtomicInt64(0))
        @Expect(recoverFailure(actor).isNone(), true)
        @Expect(actor.total, 10)
        @Expect(actor.lastSequenceNr(), 10)
        @Expect(actor.replayedEventCount(), 5)
    }

    @TestCase
    func snapshotCoveringWholeDeletedJournalKeepsSequence(): Unit {
        // 快照覆盖全部事件后 deleteTo(最高序号)：日志为空，但序号不回退，下一次追加接在 10 之后
        let events = MemoryEventStore()
        let snaps = MemorySnapshotStore()
        seedLedger(events, 10)
        snaps.saveSnapshot(BasicSnapshot("gap-ledger", 10, "10"))
        events.deleteTo("gap-ledger", 10)
        let actor = GapLedger(events, snaps, AtomicInt64(0))
        @Expect(recoverFailure(actor).isNone(), true)
        @Expect(actor.total, 10)
        @Expect(actor.lastSequenceNr(), 10)
        @Expect(actor.replayedEventCount(), 0)
    }

    @TestCase
    func restartRecoveryAlsoChecksGap(): Unit {
        // 监督重启走 postRestart → recover：恢复后日志被越界删除，再次恢复同样失败
        let events = MemoryEventStore()
        let snaps = MemorySnapshotStore()
        seedLedger(events, 10)
        snaps.saveSnapshot(BasicSnapshot("gap-ledger", 5, "5"))
        let actor = GapLedger(events, snaps, AtomicInt64(0))
        @Expect(recoverFailure(actor).isNone(), true)
        events.deleteTo("gap-ledger", 8)
        var failed = false
        try {
            actor.postRestart(Exception("处理器失败"))
        } catch (_: PersistenceException) {
            failed = true
        }
        @Expect(failed, true)
    }
}
