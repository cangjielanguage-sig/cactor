/*
 * CActor Platform.Lifecycle - 睡眠/唤醒（P2 / F1）验证
 *
 * 1. 睡 → 状态落盘、存活 Actor 数 −1；再投递则唤醒并恢复状态；
 * 2. 睡眠期间到达的消息被唤醒后处理，且每条只处理一次；
 * 3. SleepPolicy.Idle(d) 空闲自动睡，之后仍可正常唤醒。
 */
package cactor_tests.unit.platform.lifecycle

import std.sync.*
import std.time.*
import std.convert.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor.api.{CActorSystem, CActorSystemFactory}
import cactor_core.actor.{ActorContext}
import cactor_core.message.{Message, MessageResult, StringMessage}
import cactor_platform.lifecycle.*
import cactor_testkit.*

class CountSession <: SleepableActor {
    let observed: AtomicInt64
    var count: Int64 = 0

    init(restored: Option<String>, observed: AtomicInt64) {
        super(restored)
        this.observed = observed
        match (restored) {
            case Some(s) => count = Int64.parse(s)
            case None => count = 0
        }
    }

    public prop name: String {
        get() { "count-session" }
    }

    public prop description: String {
        get() { "sleepable counter" }
    }

    public func state(): String {
        count.toString()
    }

    public func restore(state: String): Unit {
        count = Int64.parse(state)
    }

    public func onMessage(message: Message, context: ActorContext): MessageResult {
        match (message) {
            case m: StringMessage where m.getContent() == "read-count" =>
                context.reply(StringMessage("${count}"))
                MessageResult.Handled
            case _: StringMessage =>
                count++
                observed.store(count)
                MessageResult.Handled
            case _ => MessageResult.Unhandled
        }
    }
}

/** 带外部资源（用 attached 模拟沙箱句柄）的会话：睡前 detach、醒后 reattach */
class SandboxSession <: SleepableActor {
    let attached: AtomicBool
    let detaches: AtomicInt64
    let reattaches: AtomicInt64
    let attachedSeen: AtomicInt64
    let observed: AtomicInt64
    var count: Int64 = 0

    init(restored: Option<String>, attached: AtomicBool, detaches: AtomicInt64, reattaches: AtomicInt64,
        attachedSeen: AtomicInt64, observed: AtomicInt64) {
        super(restored)
        this.attached = attached
        this.detaches = detaches
        this.reattaches = reattaches
        this.attachedSeen = attachedSeen
        this.observed = observed
        match (restored) {
            case Some(s) => count = Int64.parse(s)
            case None => count = 0
        }
    }

    public prop name: String {
        get() { "sandbox-session" }
    }

    public prop description: String {
        get() { "sleepable sandbox session" }
    }

    public func state(): String {
        count.toString()
    }

    public func restore(state: String): Unit {
        count = Int64.parse(state)
    }

    public override func detachResources(): Unit {
        detaches.fetchAdd(1)
        attached.store(false)
    }

    public override func reattachResources(): Unit {
        reattaches.fetchAdd(1)
        attached.store(true)
    }

    public func onMessage(message: Message, context: ActorContext): MessageResult {
        match (message) {
            case _: StringMessage =>
                if (attached.load()) {
                    attachedSeen.fetchAdd(1)
                }
                count++
                observed.store(count)
                MessageResult.Handled
            case _ => MessageResult.Unhandled
        }
    }
}

@Test
public class SleepableTest {
    @TestCase
    public func actorSleepsAndWakesWithState(): Unit {
        let system = CActorSystemFactory.create("sleep-state")
        let registry = SleepRegistry(system, "sessions")
        try {
            let baseline = system.actorBudgetUsage().liveActors
            let observed = AtomicInt64(0)
            let handle = registry.handle("s1", { restored => CountSession(restored, observed) })
            handle.tell(StringMessage("a"))
            handle.tell(StringMessage("b"))
            handle.tell(StringMessage("c"))
            @Expect(awaitCondition(Duration.second * 10, { => observed.load() == 3 }), true)
            // 会话实例存活：比基线多 1 个 Actor
            @Expect(system.actorBudgetUsage().liveActors, baseline + 1)

            handle.sleep()
            // 睡：会话实例停止，存活数回到基线（状态只留在存储里）
            @Expect(awaitCondition(Duration.second * 10, { => system.actorBudgetUsage().liveActors == baseline }), true)

            // 醒：状态恢复后继续计数
            handle.tell(StringMessage("d"))
            @Expect(awaitCondition(Duration.second * 10, { => observed.load() == 4 }), true)
        } finally {
            registry.stop()
            system.terminate()
        }
    }

    @TestCase
    public func messageDuringWakeupIsNotLost(): Unit {
        let system = CActorSystemFactory.create("sleep-wakeup")
        let registry = SleepRegistry(system, "wakeup")
        try {
            let baseline = system.actorBudgetUsage().liveActors
            let observed = AtomicInt64(0)
            let handle = registry.handle("s1", { restored => CountSession(restored, observed) })
            handle.tell(StringMessage("first"))
            @Expect(awaitCondition(Duration.second * 10, { => observed.load() == 1 }), true)
            handle.sleep()
            @Expect(awaitCondition(Duration.second * 10, { => system.actorBudgetUsage().liveActors == baseline }), true)

            // 睡眠期间连续到达：第一条触发唤醒，其余按顺序处理；每条恰好一次
            let n: Int64 = 50
            for (i in 0..n) {
                handle.tell(StringMessage("m${i}"))
            }
            // 查询与前面的消息经过同一会话句柄，计数在会话处理完这一批后读取。
            let probe = TestProbe(system, "wakeup-count")
            handle.tell(StringMessage("read-count"), probe.ref)
            @Expect(probe.expectMsgType<StringMessage>(Duration.second * 10).getContent(), "${1 + n}")
            @Expect(awaitCondition(Duration.millisecond * 200, { => observed.load() != 1 + n }), false)
        } finally {
            registry.stop()
            system.terminate()
        }
    }

    @TestCase
    public func idlePolicySleepsAfterTimeout(): Unit {
        let system = CActorSystemFactory.create("sleep-idle")
        let registry = SleepRegistry(system, "idle",
            policy: SleepPolicy.Idle(Duration.millisecond * 100))
        try {
            let baseline = system.actorBudgetUsage().liveActors
            let observed = AtomicInt64(0)
            let handle = registry.handle("s-idle", { restored => CountSession(restored, observed) })
            handle.tell(StringMessage("x"))
            @Expect(awaitCondition(Duration.second * 10, { => observed.load() == 1 }), true)
            // 空闲 100ms 后自动睡
            @Expect(awaitCondition(Duration.second * 10, { => system.actorBudgetUsage().liveActors == baseline }), true)
            // 唤醒后状态继续
            handle.tell(StringMessage("y"))
            @Expect(awaitCondition(Duration.second * 10, { => observed.load() == 2 }), true)
        } finally {
            registry.stop()
            system.terminate()
        }
    }

    /** F1 延伸：睡时释放外部资源、醒后重新挂载（对标 Rivet "睡醒后工具仍可用"） */
    @TestCase
    public func wakeReattachesExternalResources(): Unit {
        let system = CActorSystemFactory.create("sleep-reattach")
        let registry = SleepRegistry(system, "reattach")
        try {
            let baseline = system.actorBudgetUsage().liveActors
            let attached = AtomicBool(false)
            let detaches = AtomicInt64(0)
            let reattaches = AtomicInt64(0)
            let attachedSeen = AtomicInt64(0)
            let observed = AtomicInt64(0)
            let handle = registry.handle("s1", { restored =>
                SandboxSession(restored, attached, detaches, reattaches, attachedSeen, observed)
            })
            handle.tell(StringMessage("a"))
            @Expect(awaitCondition(Duration.second * 10, { => observed.load() == 1 }), true)
            // 首次创建不调用 reattach（首次挂载由 factory 负责）
            @Expect(reattaches.load(), 0)

            handle.sleep()
            @Expect(awaitCondition(Duration.second * 10, { => detaches.load() == 1 }), true)
            @Expect(awaitCondition(Duration.second * 10, { => system.actorBudgetUsage().liveActors == baseline }), true)
            @Expect(attached.load(), false)

            // 唤醒：restore 之后、首条消息之前重新挂载，消息处理时资源已可用
            handle.tell(StringMessage("b"))
            @Expect(awaitCondition(Duration.second * 10, { => observed.load() == 2 }), true)
            @Expect(reattaches.load(), 1)
            @Expect(attachedSeen.load(), 1)
            @Expect(attached.load(), true)
        } finally {
            registry.stop()
            system.terminate()
        }
    }
}
