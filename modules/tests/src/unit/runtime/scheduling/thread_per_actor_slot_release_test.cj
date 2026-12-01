/*
 * CActor - G1-10：ThreadPerActor 专属线程槽"终止即归还"回归
 *
 * 旧行为：Actor 停止后，专属线程要空闲约 10s（CACTOR_THREAD_PER_ACTOR_IDLE_MS）才回收；
 * 连续"创建—停止"大量 ThreadPerActor Actor 时，线程槽会被长期占满，后续 Actor 静默回退到共享池。
 *
 * 覆盖：
 *   1) 把空闲回收阈值调到很大（模拟"不会靠空闲超时回收"），创建并停止大量 Actor 后，
 *      live 线程数应立即回落、新 Actor 仍能拿到专属线程，且回退计数不增长；
 *   2) 把线程上限调小到 1，两个并存的 ThreadPerActor Actor 必然有一个回退——回退计数递增
 *      （此前是静默降级，只靠 Prometheus 无从发现）。
 *
 * 注：本文件与 thread_per_actor_test.cj 同包，复用其中定义的 ModePing / CountingActor。
 */
package cactor_tests.unit.runtime.scheduling

import std.sync.*
import std.time.*
import std.collection.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_core.actor.*
import cactor_runtime.*
import cactor_testkit.*

@Test
public class ThreadPerActorSlotReleaseTest {
    /**
     * 大量"创建—停止"后槽位立即归还：live 线程数立刻回落到 0，新 Actor 仍走专属线程（不回退）。
     */
    @TestCase
    public func slotsReleasedOnStopWithoutIdleWait(): Unit {
        // 空闲回收调到 10 分钟：若未在终止时立即归还，live 线程数在用例时限内不会回落
        DispatcherDiagnostics.setThreadPerActorIdleMillis(600000)
        let releasedBefore = DispatcherDiagnostics.threadPerActorReleased()
        let kit = ActorTestKit("tpa-slot-release")
        try {
            let n: Int64 = 64
            let handled = AtomicInt64(0)
            let createdBefore = DispatcherDiagnostics.threadPerActorCreated()
            let refs = ArrayList<ActorRef>()
            for (i in 0..n) {
                let ref = kit.actorOf(
                    PropsFactory.create<Actor>({ => CountingActor(handled) })
                        .withDispatcherMode(DispatcherMode.ThreadPerActor), "slot${i}")
                refs.add(ref)
                ref << ModePing()
            }
            @Expect(awaitCondition(Duration.second * 30, { => handled.load() == n }), true)
            // 每个 Actor 都拿到过一根专属线程
            @Expect(DispatcherDiagnostics.threadPerActorCreated() - createdBefore >= n, true)

            // 依次停止所有 Actor：专属线程槽应在终止时立即归还（不等空闲超时）
            for (r in refs) {
                kit.system.stop(r)
            }
            @Expect(awaitCondition(Duration.second * 30, { => DispatcherDiagnostics.threadPerActorThreads() == 0 }), true)
            @Expect(DispatcherDiagnostics.threadPerActorReleased() - releasedBefore >= n, true)

            // 停止大量 Actor 后，新 Actor 仍能拿到专属线程（没有因槽位耗尽而回退）
            let lateHandled = AtomicInt64(0)
            let createdBefore2 = DispatcherDiagnostics.threadPerActorCreated()
            let fallbackBefore = DispatcherDiagnostics.threadPerActorFallbacks()
            let late = kit.actorOf(
                PropsFactory.create<Actor>({ => CountingActor(lateHandled) })
                    .withDispatcherMode(DispatcherMode.ThreadPerActor), "late")
            late << ModePing()
            @Expect(awaitCondition(Duration.second * 10, { => lateHandled.load() == 1 }), true)
            @Expect(DispatcherDiagnostics.threadPerActorCreated() - createdBefore2 >= 1, true)
            @Expect(DispatcherDiagnostics.threadPerActorFallbacks() - fallbackBefore, 0)
        } finally {
            DispatcherDiagnostics.setThreadPerActorIdleMillis(10000)
            kit.shutdown()
        }
    }

    /**
     * 线程上限=1、两个并存 Actor：至少一个回退到共享池，回退计数必须递增（不再静默）。
     */
    @TestCase
    public func fallbackIsCountedWhenThreadLimitHit(): Unit {
        DispatcherDiagnostics.setThreadPerActorIdleMillis(600000)
        DispatcherDiagnostics.setThreadPerActorMax(1)
        let kit = ActorTestKit("tpa-fallback")
        try {
            let h1 = AtomicInt64(0)
            let h2 = AtomicInt64(0)
            // 回退计数可能在"创建后首次调度"时就发生（execute 同步调用），因此在创建前取基线
            let fbBefore = DispatcherDiagnostics.threadPerActorFallbacks()
            let a = kit.actorOf(
                PropsFactory.create<Actor>({ => CountingActor(h1) })
                    .withDispatcherMode(DispatcherMode.ThreadPerActor), "fb-a")
            let b = kit.actorOf(
                PropsFactory.create<Actor>({ => CountingActor(h2) })
                    .withDispatcherMode(DispatcherMode.ThreadPerActor), "fb-b")
            a << ModePing()
            b << ModePing()
            @Expect(awaitCondition(Duration.second * 10, { => h1.load() == 1 && h2.load() == 1 }), true)
            // 只有一个专属线程槽，两个 Cell 必然有一个回退到共享池
            @Expect(DispatcherDiagnostics.threadPerActorFallbacks() - fbBefore >= 1, true)
        } finally {
            DispatcherDiagnostics.setThreadPerActorMax(1024)
            DispatcherDiagnostics.setThreadPerActorIdleMillis(10000)
            kit.shutdown()
        }
    }
}
