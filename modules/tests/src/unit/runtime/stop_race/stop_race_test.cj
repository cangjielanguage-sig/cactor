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
import cactor_core.actor.{Actor, ActorContext, ActorRef}
import cactor_core.message.{Message, MessageResult, StringMessage}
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
}
