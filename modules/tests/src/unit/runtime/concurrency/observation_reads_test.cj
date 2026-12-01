/*
 * CActor - G2-5：跨线程观测读（pendingCount）稳定、非负、最终归零
 *
 * pending()/mboxCount 改为读持有者线程发布的原子快照后，监控线程在 Actor 高速处理时
 * 反复读取应始终得到非负值（不会因撕裂/竞态出现负数或越界），处理完后归零。
 * 这不是精确计数用例（mboxCount 本就近似），只做"不出错、能收敛"的回归。
 */
package cactor_tests.unit.runtime.concurrency

import std.sync.*
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor.api.{CActorSystem}
import cactor_core.actor.{Actor, ActorRef}
import cactor_core.message.{Message, MessageResult, StringMessage}
import cactor_core.context.{ActorContext}
import cactor_testkit.{ActorTestKit}

/** 与其他文件里同名 helper 区分，避免包内重名 */
func obsAwait(timeout: Duration, cond: () -> Bool): Bool {
    let deadline = MonoTime.now() + timeout
    while (MonoTime.now() < deadline) {
        if (cond()) {
            return true
        }
        sleep(Duration.Zero)
    }
    cond()
}

class ObsCounter <: Actor {
    let handled: AtomicInt64
    init(handled: AtomicInt64) {
        this.handled = handled
    }
    public prop name: String { get() { "obs-counter" } }
    public prop description: String { get() { "counts messages for observation test" } }
    public func receive(message: Message, context: ActorContext): MessageResult {
        match (message) {
            case _: StringMessage => handled.fetchAdd(1)
            case _ => ()
        }
        MessageResult.Handled
    }
}

@Test
public class ObservationReadsTest {
    @TestCase
    public func pendingCountReadsAreStableFromAnotherThread(): Unit {
        let kit = ActorTestKit("obs-reads")
        try {
            let handled = AtomicInt64(0)
            let ref = kit.actorOf({ => ObsCounter(handled) }, "obs")
            let done = AtomicBool(false)
            // 监控线程持续读 pendingCount（跨线程走 mboxCount → 原子快照 + 锁内 inCount）
            let monitor = spawn {
                var sawNegative = false
                while (!done.load()) {
                    if (ref.pendingCount() < 0) {
                        sawNegative = true
                    }
                    sleep(Duration.Zero)
                }
                sawNegative
            }
            let total: Int64 = 20000
            for (i in 0..total) {
                ref.tell(StringMessage("x"))
            }
            @Expect(obsAwait(Duration.second * 30, { => handled.load() == total }), true)
            done.store(true)
            @Expect(monitor.get(), false)  // 从未读到负值
            @Expect(obsAwait(Duration.second * 10, { => ref.pendingCount() == 0 }), true)
        } finally {
            kit.shutdown()
        }
    }
}
