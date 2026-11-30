/*
 * CActor Platform.Exec - 受监督执行（P1）验证
 *
 * 1. 失败按策略重启并重新执行 work（前两次失败、第三次成功）；
 * 2. 超时以明确异常失败，并置位取消令牌；
 * 3. 一次调用失败不影响其他调用；
 * 4. 大量调用后不泄漏 Actor（协调者与工作者都停止）；
 * 5. 超时不等 work：work 仍在运行时 Promise 已失败；work 返回后结果被丢弃、Actor 全部回收（G1-3）；
 * 6. 取消后 work 抛异常不触发监督重启（只执行一次）；
 * 7. IsolationLevel.Process 构造即拒绝，错误信息说明未实现与替代方案。
 */
package cactor_tests.unit.platform.exec

import std.sync.*
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor.api.{CActorSystem, CActorSystemFactory}
import cactor_core.typed.{TypedSupervisorStrategy}
import cactor_platform.exec.*
import cactor_testkit.*

@Test
public class SupervisedCallTest {
    @TestCase
    public func supervisedCallRestartsOnFailure(): Unit {
        let system = CActorSystemFactory.create("supervised-restart")
        try {
            let exec = SupervisedCall<String>(system.typed(), timeout: Duration.second * 10)
            let attempts = AtomicInt64(0)
            let promise = exec.submit("flaky", { _ =>
                let n = attempts.fetchAdd(1) + 1
                if (n < 3) {
                    throw Exception("第 ${n} 次失败")
                }
                "ok-${n}"
            })
            @Expect(promise.get(Duration.second * 10), "ok-3")
            @Expect(attempts.load(), 3)
        } finally {
            system.terminate()
        }
    }

    @TestCase
    public func supervisedCallTimesOutAndCancels(): Unit {
        let system = CActorSystemFactory.create("supervised-timeout")
        try {
            let exec = SupervisedCall<String>(system.typed(),
                timeout: Duration.millisecond * 200,
                isolation: IsolationLevel.ThreadPerTask)
            let observedCancel = AtomicBool(false)
            let promise = exec.submit("slow", { token =>
                while (!token.isCancellationRequested()) {
                    sleep(Duration.millisecond * 5)
                }
                observedCancel.store(true)
                "cancelled"
            })
            var timedOut = false
            try {
                let _ = promise.get(Duration.second * 5)
            } catch (e: SupervisedCallTimeoutException) {
                timedOut = true
            }
            @Expect(timedOut, true)
            // 取消是协作式的：令牌置位后工作函数应尽快退出
            @Expect(awaitCondition(Duration.second * 5, { => observedCancel.load() }), true)
        } finally {
            system.terminate()
        }
    }

    @TestCase
    public func supervisedCallIsolatesFailure(): Unit {
        let system = CActorSystemFactory.create("supervised-isolate")
        try {
            // 只重启 1 次，失败调用尽快结束
            let policy = TypedSupervisorStrategy.restart().withLimit(1, Duration.second * 10)
            let exec = SupervisedCall<String>(system.typed(), policy: policy, timeout: Duration.second * 10)
            let bad = exec.submit("bad", { _ => throw Exception("boom") })
            let good = exec.submit("good", { _ => "fine" })
            @Expect(good.get(Duration.second * 10), "fine")
            var failed = false
            try {
                let _ = bad.get(Duration.second * 10)
            } catch (e: SupervisedCallFailedException) {
                failed = true
            }
            @Expect(failed, true)
        } finally {
            system.terminate()
        }
    }

    @TestCase
    public func supervisedCallDoesNotLeakActors(): Unit {
        let system = CActorSystemFactory.create("supervised-leak")
        try {
            let baseline = system.actorBudgetUsage().liveActors
            let exec = SupervisedCall<Int64>(system.typed(), timeout: Duration.second * 10)
            let n: Int64 = 1000
            var ok = true
            for (i in 0..n) {
                let v = exec.submit("call-${i}", { _ => i }).get(Duration.second * 10)
                if (v != i) {
                    ok = false
                }
            }
            @Expect(ok, true)
            @Expect(awaitCondition(Duration.second * 20, { => system.actorBudgetUsage().liveActors == baseline }), true)
        } finally {
            system.terminate()
        }
    }

    @TestCase
    public func supervisedCallTimeoutFailsWithoutWaitingForWorkAndReleasesActors(): Unit {
        let system = CActorSystemFactory.create("supervised-timeout-release")
        try {
            let baseline = system.actorBudgetUsage().liveActors
            let exec = SupervisedCall<String>(system.typed(),
                timeout: Duration.millisecond * 200,
                isolation: IsolationLevel.ThreadPerTask)
            let release = AtomicBool(false)
            let workReturned = AtomicBool(false)
            let sawCancel = AtomicBool(false)
            // work 故意不看令牌、直到测试放行才返回：模拟一段暂时不响应取消的阻塞调用
            let promise = exec.submit("blocking", { token =>
                while (!release.load()) {
                    sleep(Duration.millisecond * 2)
                }
                sawCancel.store(token.isCancellationRequested())
                workReturned.store(true)
                "late-result"
            })
            var timedOut = false
            try {
                let _ = promise.get(Duration.second * 5)
            } catch (e: SupervisedCallTimeoutException) {
                timedOut = true
            } catch (e: Exception) {
                // 断言失败也要放行 work，否则它会一直占着线程、拖住 system.terminate
                release.store(true)
                throw e
            }
            @Expect(timedOut, true)
            // Promise 失败时 work 还没返回：超时不依赖 work 配合
            @Expect(workReturned.load(), false)
            release.store(true)
            @Expect(awaitCondition(Duration.second * 5, { => workReturned.load() }), true)
            @Expect(sawCancel.load(), true)
            // work 返回后结果被丢弃：Promise 仍是超时失败，不会被晚到的结果改写
            var stillTimeout = false
            try {
                let _ = promise.get(Duration.second)
            } catch (e: SupervisedCallTimeoutException) {
                stillTimeout = true
            }
            @Expect(stillTimeout, true)
            // 工作 Actor 与协调 Actor 都停止（线程随之回收）
            @Expect(awaitCondition(Duration.second * 10, { => system.actorBudgetUsage().liveActors == baseline }), true)
        } finally {
            system.terminate()
        }
    }

    @TestCase
    public func supervisedCallDoesNotRestartCancelledWork(): Unit {
        let system = CActorSystemFactory.create("supervised-cancel-no-restart")
        try {
            let baseline = system.actorBudgetUsage().liveActors
            // 默认策略会重启 3 次；取消后的异常不应触发它
            let exec = SupervisedCall<String>(system.typed(), timeout: Duration.millisecond * 150)
            let attempts = AtomicInt64(0)
            let promise = exec.submit("cancel-throws", { token =>
                attempts.fetchAdd(1)
                while (!token.isCancellationRequested()) {
                    sleep(Duration.millisecond * 2)
                }
                throw Exception("响应取消")
            })
            var timedOut = false
            try {
                let _ = promise.get(Duration.second * 5)
            } catch (e: SupervisedCallTimeoutException) {
                timedOut = true
            }
            @Expect(timedOut, true)
            @Expect(awaitCondition(Duration.second * 10, { => system.actorBudgetUsage().liveActors == baseline }), true)
            // Actor 全部停止后不可能再有重启，此时次数就是最终次数
            @Expect(attempts.load(), 1)
        } finally {
            system.terminate()
        }
    }

    @TestCase
    public func supervisedCallRejectsProcessIsolationClearly(): Unit {
        let system = CActorSystemFactory.create("supervised-process")
        try {
            var message = ""
            try {
                let _ = SupervisedCall<String>(system.typed(), isolation: IsolationLevel.Process)
            } catch (e: IllegalArgumentException) {
                message = e.message
            }
            @Expect(message.contains("IsolationLevel.Process"), true)
            @Expect(message.contains("尚未实现"), true)
            @Expect(message.contains("ThreadPerTask"), true)
        } finally {
            system.terminate()
        }
    }
}
