/*
 * Copyright (c) 2024. All rights reserved.
 * CActor - R4 测试：有界邮箱满时的三种处理方式（DropNew / Fail / Block），以及 ctx.log 的来源标签
 */
package cactor_tests.unit.runtime.backpressure

import std.sync.*
import std.collection.*
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_core.actor.*
import cactor_core.message.{Message, MessageResult, StringMessage}
import cactor_foundation.logging.{Logging, MemorySink, StderrSink, LogLevel}
import cactor_testkit.*

/** 处理每条消息前等待 gate 打开，然后计数 */
class Gated <: Actor {
    let gate: AtomicBool
    let delay: Duration
    let count: AtomicInt64
    // 已取出、正在 gate 处等待或已处理的消息数
    let entered = AtomicInt64(0)
    init(gate: AtomicBool, delay: Duration, count: AtomicInt64) {
        this.gate = gate
        this.delay = delay
        this.count = count
    }
    public prop name: String { get() { "gated" } }
    public prop description: String { get() { "gated" } }
    public func receive(message: Message, context: ActorContext): MessageResult {
        entered.fetchAdd(1)
        let _ = awaitCondition(Duration.second * 30, { => gate.load() })
        if (delay > Duration.Zero) {
            // 消费者减速：Block 策略下"发送方被限速"用例的被测前提（每条约 2ms），必须真实耗时
            sleep(delay)
        }
        count.fetchAdd(1)
        MessageResult.Handled
    }
}

let TEST_EPOCH: MonoTime = MonoTime.now()

func monoNow(): Int64 {
    (MonoTime.now() - TEST_EPOCH).toNanoseconds()
}

/** 同 Gated（无延迟），另在 postStop 记下停止时刻：postStop 紧挨在停止排空之前执行 */
class GatedStopAware <: Actor {
    let gate: AtomicBool
    let count: AtomicInt64
    let stopNanos: AtomicInt64
    let entered = AtomicInt64(0)
    init(gate: AtomicBool, count: AtomicInt64, stopNanos: AtomicInt64) {
        this.gate = gate
        this.count = count
        this.stopNanos = stopNanos
    }
    public prop name: String { get() { "gated-stop" } }
    public prop description: String { get() { "gated-stop" } }
    public func receive(message: Message, context: ActorContext): MessageResult {
        entered.fetchAdd(1)
        let _ = awaitCondition(Duration.second * 30, { => gate.load() })
        count.fetchAdd(1)
        MessageResult.Handled
    }
    public func postStop(): Unit {
        stopNanos.store(monoNow())
    }
}

class LogsOnMessage <: Actor {
    public prop name: String { get() { "logger" } }
    public prop description: String { get() { "logger" } }
    public func receive(message: Message, context: ActorContext): MessageResult {
        context.log().warn("got message")
        MessageResult.Handled
    }
}

func gatedProps(gate: AtomicBool, delay: Duration, count: AtomicInt64, overflow: MailboxOverflow): Props<Actor> {
    PropsFactory.create<Actor>({ => Gated(gate, delay, count) })
        .withBoundedMailbox(4, overflow)
        .withDispatcher("blocking")
}

@Test
public class BackpressureTest {
    @TestCase
    public func testFailThrowsToSender(): Unit {
        let kit = ActorTestKit("bp-fail")
        let gate = AtomicBool(false)
        let count = AtomicInt64(0)
        let r = kit.actorOf(gatedProps(gate, Duration.Zero, count, MailboxOverflow.Fail), "fail")
        var failures: Int64 = 0
        for (i in 0..20) {
            try {
                r << StringMessage("${i}")
            } catch (_: MailboxFullException) {
                failures++
            }
        }
        // 容量 4，外加一条可能已被取出正在等待 gate 的消息
        @Expect(failures >= 15 && failures <= 16, true)
        @Expect(kit.system.deadLetterCount() >= failures, true)
        gate.store(true)
        let expected = 20 - failures
        @Expect(awaitCondition(Duration.second * 3, { => count.load() == expected }), true)
        kit.shutdown()
    }

    @TestCase
    public func testBlockAppliesBackpressureWithoutLoss(): Unit {
        let kit = ActorTestKit("bp-block")
        let gate = AtomicBool(true)
        let count = AtomicInt64(0)
        let r = kit.actorOf(gatedProps(gate, Duration.millisecond * 2, count, MailboxOverflow.Block(Duration.second * 5)), "block")
        let start = MonoTime.now()
        for (i in 0..60) {
            r << StringMessage("${i}")
        }
        let elapsed = MonoTime.now() - start
        // 发送方被限速：60 条、每条 2ms，容量只有 4，发送至少要等待约 (60-5)*2ms
        @Expect(elapsed >= Duration.millisecond * 80, true)
        @Expect(awaitCondition(Duration.second * 5, { => count.load() == 60 }), true)
        @Expect(kit.system.deadLetterCount(), 0)
        kit.shutdown()
    }

    @TestCase
    public func testBlockTimesOutToDeadLetter(): Unit {
        let kit = ActorTestKit("bp-block-timeout")
        let gate = AtomicBool(false)
        let count = AtomicInt64(0)
        let g = Gated(gate, Duration.Zero, count)
        let r = kit.actorOf(PropsFactory.create<Actor>({ => g }).withBoundedMailbox(4, MailboxOverflow.Block(Duration.millisecond * 50))
            .withDispatcher("blocking"), "bt")
        // 先让 Actor 取出第一条并卡在 gate，再填满容量 4 的邮箱（不依赖 Actor 启动的快慢）
        r << StringMessage("0")
        @Expect(awaitCondition(Duration.second * 5, { => g.entered.load() == 1 }), true)
        for (i in 1..5) {
            r << StringMessage("${i}")
        }
        let before = kit.system.deadLetterCount()
        let start = MonoTime.now()
        r << StringMessage("overflow-1")
        r << StringMessage("overflow-2")
        let waited = MonoTime.now() - start
        @Expect(waited >= Duration.millisecond * 90, true)
        @Expect(kit.system.deadLetterCount() - before, 2)
        gate.store(true)
        kit.shutdown()
    }

    @TestCase
    public func testDropNewIsDefault(): Unit {
        let kit = ActorTestKit("bp-drop")
        let gate = AtomicBool(false)
        let count = AtomicInt64(0)
        let r = kit.actorOf(PropsFactory.create<Actor>({ => Gated(gate, Duration.Zero, count) }).withBoundedMailbox(4)
            .withDispatcher("blocking"), "drop")
        for (i in 0..20) {
            r << StringMessage("${i}")
        }
        @Expect(kit.system.deadLetterCount() >= 15, true)
        gate.store(true)
        kit.shutdown()
    }

    /**
     * G1-4 / P1-5：Block 策略邮箱已满、外部生产者阻塞时停止 Actor，生产者必须被立即唤醒并计死信。
     *
     * 修复前停止排空不归还占位、不唤醒等待者，生产者只能靠 50ms 一段的分段超时自己发现 TERM_BIT。
     * 生产者按 10ms 错开进入等待，各自的分段重查相位因此铺满 0–50ms：修复前至少一个生产者
     * 要在停止后再等约 40ms 才返回；修复后全部在停止排空时被唤醒。
     */
    @TestCase
    public func testBlockedProducersWokenOnStop(): Unit {
        let kit = ActorTestKit("bp-block-stop")
        let gate = AtomicBool(false)
        let count = AtomicInt64(0)
        let stopNanos = AtomicInt64(0)
        let g = GatedStopAware(gate, count, stopNanos)
        let r = kit.actorOf(PropsFactory.create<Actor>({ => g }).withBoundedMailbox(4, MailboxOverflow.Block(Duration.second * 10))
            .withDispatcher("blocking"), "bs")
        // 第一条被取出卡在 gate，再填满容量 4
        r << StringMessage("0")
        @Expect(awaitCondition(Duration.second * 5, { => g.entered.load() == 1 }), true)
        for (i in 1..5) {
            r << StringMessage("${i}")
        }
        let before = kit.system.deadLetterCount()
        let producers: Int64 = 5
        let returnNanos = Array<AtomicInt64>(producers, { _ => AtomicInt64(0) })
        let futures = ArrayList<Future<Unit>>()
        for (p in 0..producers) {
            futures.add(spawn {
                r << StringMessage("blocked-${p}")
                returnNanos[p].store(monoNow())
            })
            // 错开进入等待的时刻，使各自的 50ms 分段重查相位不同（这是测量手段，不是等待异步结果）
            sleep(Duration.millisecond * 10)
        }
        // 等最后一个 producer 也进入阻塞的 tell，再断言"仍在阻塞"（确认未返回，属测量手段）
        sleep(Duration.millisecond * 20)
        for (p in 0..producers) {
            // 仍阻塞中：10s 超时远未到
            @Expect(returnNanos[p].load(), 0)
        }
        kit.system.stop(r)
        gate.store(true)
        for (f in futures) {
            f.get()
        }
        @Expect(stopNanos.load() > 0, true)
        var maxLagMs: Int64 = 0
        for (p in 0..producers) {
            let lag = (returnNanos[p].load() - stopNanos.load()) / 1_000_000
            if (lag > maxLagMs) {
                maxLagMs = lag
            }
        }
        // 修复后应接近 0；留足调度抖动余量，但仍明显低于修复前的约 40ms 下限
        @Expect(maxLagMs < 25, true)
        if (maxLagMs >= 25) {
            println("[bp-block-stop] 停止后生产者最长滞留 ${maxLagMs}ms")
        }
        // 4 条排队消息 + 5 条阻塞生产者的消息全部计死信；只处理了卡在 gate 的第一条
        @Expect(awaitCondition(Duration.second * 3, { => kit.system.deadLetterCount() - before == 4 + producers }), true)
        @Expect(count.load(), 1)
        kit.shutdown()
    }

    @TestCase
    public func testContextLogIsTaggedWithActorPath(): Unit {
        let sink = MemorySink()
        Logging.setSink(sink)
        let kit = ActorTestKit("bp-log")
        let r = kit.actorOf({ => LogsOnMessage() }, "logger")
        r << StringMessage("x")
        @Expect(awaitCondition(Duration.second * 3, { => sink.count(LogLevel.Warn, "got message") == 1 }), true)
        @Expect(sink.snapshot()[0].source, "/user/logger")
        Logging.setSink(StderrSink())
        kit.shutdown()
    }
}
