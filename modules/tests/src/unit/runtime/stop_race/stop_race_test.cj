/*
 * Copyright (c) 2024. All rights reserved.
 * CActor - 停止与并发发送的回归测试
 *
 * 停止 Actor 时，邮箱的"关闭"判定必须在入队同一把锁内完成：
 * 否则"发送方刚检查完 terminated"与"Cell 排空邮箱"之间的窗口里到达的消息
 * 会滞留在邮箱中——既不投递给用户，也不计为死信（静默丢失）。
 *
 * 不变量：并发发送 N 条并同时停止 Actor，最终"被处理数 + 死信数 == N"。
 */
package cactor_tests.unit.runtime.stop_race

import std.sync.*
import std.time.*
import std.collection.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor.api.{CActorSystem, CActorSystemFactory}
import cactor_core.actor.{Actor, ActorContext, ActorRef, PropsFactory}
import cactor_core.message.{Message, MessageResult, StringMessage}
import cactor_runtime.DispatcherDiagnostics
import cactor_testkit.{awaitCondition}

class Counter <: Actor {
    let processed: AtomicInt64
    let stopped: AtomicBool
    init(processed: AtomicInt64, stopped: AtomicBool) {
        this.processed = processed
        this.stopped = stopped
    }
    public prop name: String { get() { "counter" } }
    public prop description: String { get() { "计数" } }
    public func receive(message: Message, context: ActorContext): MessageResult {
        processed.fetchAdd(1)
        MessageResult.Handled
    }
    public func postStop(): Unit {
        stopped.store(true)
    }
}

private func waitUntil(cond: () -> Bool, timeout: Duration): Bool {
    awaitCondition(timeout, cond)
}

@Test
public class StopRaceTestSuite {
    /**
     * 并发发送与停止交错：不允许出现滞留消息
     * （修复前：滞留消息既不计入 processed 也不计入死信，总数对不上）
     */
    @TestCase
    public func testNoMessageLostWhenStoppingConcurrently(): Unit {
        let system = CActorSystemFactory.create("stop-race")
        let processed = AtomicInt64(0)
        let stopped = AtomicBool(false)
        let ref = system.actorOf({ => Counter(processed, stopped) }, "counter")
        let total: Int64 = 20000

        // 4 个发送线程持续发送，同时另一个线程停止该 Actor
        let senders = ArrayList<Future<Unit>>()
        for (_ in 0..4) {
            senders.add(spawn {
                for (_ in 0..total / 4) {
                    ref.tell(StringMessage("x"))
                }
            })
        }
        let stopper = spawn {
            system.stop(ref)
        }
        for (f in senders) {
            f.get()
        }
        stopper.get()
        // 停止后死信可能还在补记，等计数稳定
        waitUntil({ => stopped.load() }, Duration.second * 5)
        waitUntil({ => processed.load() + system.deadLetterCount() >= total }, Duration.second * 5)

        let got = processed.load() + system.deadLetterCount()
        @Assert(got, total)
        system.terminate()
    }

    /**
     * G0-4 / P0-5 高强度回归：多轮"多发送线程持续 tell + 并发 stop"。
     *
     * 窗口位置：发送方已持邮箱锁、读到 TERM_BIT=0，但还没为"一批首条"置 INCOMING_BIT；
     * 此时停止方锁外置 TERM_BIT，排空走 refill 的锁外快速路径读到 INCOMING_BIT=0 就结束——
     * 随后发送方入队成功，这条消息既不投递也不计死信。只有 incoming 为空时才可能命中，
     * 所以发送方每隔几条让出一次 CPU，让 Actor 经常把邮箱处理空。
     * 每轮各自核对 processed + 死信增量 == 本轮发送数，最后断言失配轮数为 0。
     */
    @TestCase
    public func testStopDrainStress(): Unit {
        let system = CActorSystemFactory.create("stop-race-stress")
        let rounds: Int64 = 400
        let senderCount: Int64 = 4
        let perSender: Int64 = 400
        var badRounds: Int64 = 0
        var lostTotal: Int64 = 0
        for (round in 0..rounds) {
            let processed = AtomicInt64(0)
            let stopped = AtomicBool(false)
            let dlBefore = system.deadLetterCount()
            let ref = system.actorOf({ => Counter(processed, stopped) }, "c${round}")
            let go = AtomicBool(false)
            let senders = ArrayList<Future<Unit>>()
            for (_ in 0..senderCount) {
                senders.add(spawn {
                    while (!go.load()) {}
                    for (i in 0..perSender) {
                        ref.tell(StringMessage("x"))
                        if (i % 4 == 0) {
                            // 零时长只是让出一次 CPU 的调度点（不是等待时长）：让 Actor 经常把邮箱处理空，
                            // 以便命中"incoming 为空"的停止竞态窗口，属于本用例的复现手段
                            sleep(Duration.Zero)
                        }
                    }
                })
            }
            // 停止时刻随轮次错开：有的轮在发送早期停，有的在中后期停
            let stopAfter = (round % 8) * 40
            let stopper = spawn {
                while (!go.load()) {}
                while (processed.load() < stopAfter && !stopped.load()) {
                    // 零时长是让出 CPU 的调度点，让停止时刻随轮次落在不同处理阶段（复现手段，非定时等待）
                    sleep(Duration.Zero)
                }
                system.stop(ref)
            }
            go.store(true)
            for (f in senders) {
                f.get()
            }
            stopper.get()
            let sent = senderCount * perSender
            waitUntil({ => stopped.load() }, Duration.second * 5)
            waitUntil({ => processed.load() + system.deadLetterCount() - dlBefore >= sent }, Duration.millisecond * 500)
            let got = processed.load() + system.deadLetterCount() - dlBefore
            if (got != sent) {
                badRounds++
                lostTotal += sent - got
            }
        }
        if (badRounds > 0) {
            println("[stop-drain-stress] 失配轮数 ${badRounds}/${rounds}，丢失消息 ${lostTotal}")
        }
        @Assert(badRounds, 0)
        system.terminate()
    }

    /**
     * 停止后发送的消息必须计为死信（而不是静默丢弃或滞留）
     */
    @TestCase
    public func testMessagesAfterStopAreDeadLettered(): Unit {
        let system = CActorSystemFactory.create("stop-race-after")
        let processed = AtomicInt64(0)
        let stopped = AtomicBool(false)
        let ref = system.actorOf({ => Counter(processed, stopped) }, "counter")
        system.stop(ref)
        // 等 Actor 真正停止后再发送
        @Assert(waitUntil({ => stopped.load() }, Duration.second * 5), true)
        let before = system.deadLetterCount()
        for (_ in 0..100) {
            ref.tell(StringMessage("x"))
        }
        @Assert(system.deadLetterCount(), before + 100)
        @Assert(processed.load(), 0)
        system.terminate()
    }

    /**
     * 多生产者持续争用下的调度握手不丢消息（P2-1 状态字合并 / P2-4 提示位的回归锚点）：
     * 发送方"锁内入队并置 INCOMING 提示 → 读/置调度位"与消费方"清调度位 → 读提示位"
     * 在同一原子字上配对，任意交错下每条消息必须恰好被处理一次。不带停止（与停止竞态
     * 用例互补），专门压"提示位已置→跳过→消费方换批清位后补调度"这条最易丢失唤醒的路径。
     */
    @TestCase
    public func testMultiProducerNoMessageLost(): Unit {
        let system = CActorSystemFactory.create("sched-word-race")
        let processed = AtomicInt64(0)
        let stopped = AtomicBool(false)
        let ref = system.actorOf({ => Counter(processed, stopped) }, "counter")
        let total: Int64 = 200000

        let senders = ArrayList<Future<Unit>>()
        for (_ in 0..4) {
            senders.add(spawn {
                for (_ in 0..total / 4) {
                    ref.tell(StringMessage("x"))
                }
            })
        }
        for (f in senders) {
            f.get()
        }
        @Assert(waitUntil({ => processed.load() >= total }, Duration.second * 10), true)
        @Assert(processed.load(), total)
        system.terminate()
    }

    /**
     * G2-7：注入抢占点后**确定性**暴露停止排空竞态（G0-4 的回归锚点）。
     *
     * 注入点：mboxAdd 持邮箱锁、读到 TERM_BIT=0 之后（DispatcherDiagnostics.setStopRaceHook）。
     * 编排：
     *   1) 让 Cell 线程忙在 receive 里，使先投递的 SysTerminate 排在它后面、TERM 尚未置位；
     *   2) 发送方进入 mboxAdd、读到 TERM=0 后在钩子里暂停（仍持锁）；
     *   3) 放行 receive → Cell 处理 SysTerminate → finishTerminate：postStop → 置 TERM →
     *      mboxClose（修复后加锁作屏障，会被发送方持锁挡住）→ 排空；
     *   4) 钩子看到 postStop 已执行后再多停 30ms，保证"mboxClose 为空"的旧实现已把邮箱排空，然后放行。
     * 修复后：mboxClose 屏障使排空发生在发送方入队之后 → 消息计死信；旧实现（mboxClose 空函数）：
     * 排空先于入队 → 消息既非处理也非死信。临时把 mboxClose() 改回空函数，本用例必须变红。
     */
    @TestCase
    public func testStopDrainInjectionDeterministic(): Unit {
        let system = CActorSystemFactory.create("stop-race-inject")
        let busy = AtomicBool(false)
        let releaseBusy = AtomicBool(false)
        let stopped = AtomicBool(false)
        let processed = AtomicInt64(0)
        let ref = system.actorOf({ => GateActor(busy, releaseBusy, stopped, processed) }, "gate")
        // 1) 占住 Cell 线程：停止请求的 SysTerminate 会排在 receive 之后
        ref.tell(StringMessage("hold"))
        @Expect(awaitCondition(Duration.second * 5, { => busy.load() }), true)
        // 2) 先把停止请求投递到系统队列（Cell 忙于 receive，暂不处理，TERM 尚未置位）
        let stopper = spawn { system.stop(ref) }
        stopper.get()
        let pBefore = processed.load()
        let dlBefore = system.deadLetterCount()
        // 3) 发送方在 mboxAdd 持锁、读到 TERM=0 后由钩子暂停
        let armed = AtomicBool(true)
        let entered = AtomicBool(false)
        DispatcherDiagnostics.setStopRaceHook(Some({ =>
            if (busy.load() && armed.compareAndSwap(true, false)) {
                entered.store(true)
                // 等停止方跑到 finishTerminate 的 postStop（stopped 置位 → 即将置 TERM / 排空），
                // 再多停 30ms 保证"mboxClose 为空"的旧实现已把邮箱排空
                let _ = awaitCondition(Duration.second * 2, { => stopped.load() })
                sleep(Duration.millisecond * 30)
            }
        }))
        let sender = spawn { ref.tell(StringMessage("during-stop")) }
        @Expect(awaitCondition(Duration.second * 5, { => entered.load() }), true)
        // 4) 放行 receive → Cell 处理排队的 SysTerminate
        releaseBusy.store(true)
        sender.get()
        @Expect(awaitCondition(Duration.second * 5, { => stopped.load() }), true)
        // 5) 不变量：这条消息要么被处理、要么计死信，绝不能丢
        @Expect(awaitCondition(Duration.second * 5,
            { => processed.load() - pBefore + system.deadLetterCount() - dlBefore >= 1 }), true)
        @Assert(processed.load() - pBefore + system.deadLetterCount() - dlBefore, 1)
        DispatcherDiagnostics.setStopRaceHook(None)
        system.terminate()
    }

    /**
     * G2-7 附带：优先级邮箱的 close 与并发 add 加压。
     * 与默认邮箱同一不变量：并发发送 + 停止后，处理数 + 死信数 == 发送数，不能有滞留。
     */
    @TestCase
    public func testPriorityMailboxCloseAddStress(): Unit {
        let system = CActorSystemFactory.create("priority-close-add")
        let rounds: Int64 = 60
        let senderCount: Int64 = 4
        let perSender: Int64 = 200
        var badRounds: Int64 = 0
        var lostTotal: Int64 = 0
        for (round in 0..rounds) {
            let processed = AtomicInt64(0)
            let stopped = AtomicBool(false)
            let dlBefore = system.deadLetterCount()
            let props = PropsFactory.create<Actor>({ => Counter(processed, stopped) })
                .withMailbox("priority")
            let ref = system.actorOf(props, "p${round}")
            let go = AtomicBool(false)
            let senders = ArrayList<Future<Unit>>()
            for (_ in 0..senderCount) {
                senders.add(spawn {
                    while (!go.load()) {}
                    for (i in 0..perSender) {
                        ref.tell(StringMessage("x"))
                        if (i % 4 == 0) {
                            sleep(Duration.Zero)
                        }
                    }
                })
            }
            let stopper = spawn {
                while (!go.load()) {}
                sleep(Duration.Zero)
                system.stop(ref)
            }
            go.store(true)
            for (f in senders) {
                f.get()
            }
            stopper.get()
            let sent = senderCount * perSender
            waitUntil({ => stopped.load() }, Duration.second * 5)
            waitUntil({ => processed.load() + system.deadLetterCount() - dlBefore >= sent }, Duration.millisecond * 500)
            let got = processed.load() + system.deadLetterCount() - dlBefore
            if (got != sent) {
                badRounds++
                lostTotal += sent - got
            }
        }
        if (badRounds > 0) {
            println("[priority-close-add] 失配轮数 ${badRounds}/${rounds}，丢失消息 ${lostTotal}")
        }
        @Assert(badRounds, 0)
        system.terminate()
    }
}

/**
 * 占住自己调度线程的 Actor：收到消息后置 busy，直到 releaseBusy 才返回；
 * postStop 置 stopped，供注入用例编排"postStop 已执行、TERM/排空即将发生"。
 */
class GateActor <: Actor {
    let busy: AtomicBool
    let releaseBusy: AtomicBool
    let stopped: AtomicBool
    let processed: AtomicInt64

    init(busy: AtomicBool, releaseBusy: AtomicBool, stopped: AtomicBool, processed: AtomicInt64) {
        this.busy = busy
        this.releaseBusy = releaseBusy
        this.stopped = stopped
        this.processed = processed
    }

    public prop name: String { get() { "gate" } }
    public prop description: String { get() { "holds its scheduler thread" } }

    public func receive(message: Message, context: ActorContext): MessageResult { // blocking-ok: 故意占住调度线程以编排停止竞态
        match (message) {
            case _: StringMessage =>
                processed.fetchAdd(1)
                busy.store(true)
                let _ = awaitCondition(Duration.second * 10, { => releaseBusy.load() })
                MessageResult.Handled
            case _ => MessageResult.Handled
        }
    }

    public func postStop(): Unit {
        stopped.store(true)
    }
}
