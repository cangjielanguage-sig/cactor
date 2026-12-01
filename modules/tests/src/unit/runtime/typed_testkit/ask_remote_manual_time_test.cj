/*
 * CActor - P2-6b askRemote 超时可虚拟化
 *
 * askRemote 的超时改走可注入的 ActorScheduler（默认 RealTimeScheduler）。注入 ManualTime 后，
 * 只有 timePasses 才会触发超时，不需要 sleep 真实时间。
 */
package cactor_tests.unit.runtime.typed_testkit

import std.unittest.*
import std.unittest.testmacro.*
import std.time.*
import cactor_core.message.{StringMessage}
import cactor_core.typed.*
import cactor_testkit.*

// 收到请求后不回复，让 askRemote 只能以超时结束
func silent(): TypedBehavior<StringMessage> {
    TypedBehaviors.receiveMessage<StringMessage>({ _ => TypedBehaviors.same<StringMessage>() })
}

@Test
public class AskRemoteManualTimeTest {
    @TestCase
    public func testAskRemoteTimeoutFollowsVirtualClock(): Unit {
        let kit = ActorTestKit("askremote-manual")
        let sys = kit.system.typed()
        let time = ManualTime()
        let target = sys.actorOf(silent(), "silent")
        let timeout = Duration.second * 5
        let p = TypedAsk.askRemote<StringMessage, StringMessage>(target, StringMessage("ping"), timeout, scheduler: time)
        // 虚拟时间未推进：超时尚未触发
        @Expect(p.isCompleted(), false)
        @Expect(time.pendingCount() >= 1, true)
        time.timePasses(timeout)
        @Expect(p.isCompleted(), true)
        let outcome = p.outcome().getOrThrow()
        match (outcome) {
            case AskOutcome.Failed(e) => @Expect(e is TypedAskTimeoutException, true)
            case AskOutcome.Replied(_) => @Fail("askRemote 应当超时失败，而不是收到回复")
        }
        kit.shutdown()
    }
}
