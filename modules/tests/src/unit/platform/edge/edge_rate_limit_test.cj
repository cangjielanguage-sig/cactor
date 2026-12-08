/*
 * CActor Platform.Edge - 可选限流（G1-12 / P1-14）
 *
 * 覆盖：Edge 握手按调用方计数，超限返回 429（拒绝语义）；窗口过后恢复（注入时钟不 sleep）；
 * 不同调用方互不影响。
 */
package cactor_tests.unit.platform.edge

import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_core.actor.{Actor, ActorContext}
import cactor_core.message.{Message, MessageResult}
import cactor_persistence.{MemoryDurableStateStore}
import cactor_platform.edge.*
import cactor_platform.limit.*
import cactor_testkit.*

/** 只为让 deliver 能解析到会话 Actor；不关心消息内容 */
class EdgeRateSink <: Actor {
    public prop name: String {
        get() { "edge-rate-sink" }
    }

    public prop description: String {
        get() { "edge rate sink" }
    }

    public func receive(message: Message, context: ActorContext): MessageResult {
        MessageResult.Handled
    }
}

class EdgeManualClock {
    var now: Int64

    init(start: Int64) {
        this.now = start
    }

    func read(): Int64 {
        now
    }

    func advance(ms: Int64) {
        now += ms
    }
}

@Test
public class EdgeRateLimitTest {
    @TestCase
    public func connectReturns429AndRecoversAfterWindow(): Unit {
        let kit = ActorTestKit("edge-rate")
        let clock = EdgeManualClock(1_000)
        let limiter = RateLimiter(RateLimitPolicy(2, 60_000), clock: { => clock.read() })
        let router = EdgeRouter(kit.system, MemoryDurableStateStore(), LocalEdgeResolver(), "edge-secret",
            rateLimiter: Some(limiter))

        @Expect(connectAllowed(router, "a", "10.0.0.1"), true)
        @Expect(connectAllowed(router, "a", "10.0.0.1"), true)
        match (router.connect("a", callerId: "10.0.0.1")) {
            case Unauthorized(status, reason) =>
                @Expect(status, 429)
                @Expect(reason.contains("频繁"), true)
            case Connected(_) => @Fail("超过上限的握手应被限流")
        }

        // 另一个调用方不受影响
        @Expect(connectAllowed(router, "b", "10.0.0.2"), true)

        // 窗口过后恢复
        clock.advance(60_000)
        @Expect(connectAllowed(router, "a", "10.0.0.1"), true)
        kit.shutdown()
    }

    /**
     * P2-9：投递路径纳入限流。此前只限 connect，客户端建连后可以无上限刷消息。
     */
    @TestCase
    public func deliverOverLimitReturnsOverloaded(): Unit {
        let kit = ActorTestKit("edge-deliver-rate")
        let clock = EdgeManualClock(1_000)
        let limiter = RateLimiter(RateLimitPolicy(1, 60_000), clock: { => clock.read() })
        let resolver = LocalEdgeResolver()
        resolver.bind("d", kit.actorOf({ => EdgeRateSink() }, "edge-rate-sink-d"))
        let router = EdgeRouter(kit.system, MemoryDurableStateStore(), resolver, "edge-secret",
            rateLimiter: Some(limiter))

        let conn = match (router.connect("d")) {
            case Connected(c) => c
            case Unauthorized(_, reason) => throw Exception("建连失败: ${reason}")
        }
        // 未鉴权按会话 id 计数，limit=1：首条放行，第二条超限
        match (conn.deliver("hi")) {
            case Delivered => ()
            case _ => @Fail("首条投递应放行")
        }
        match (conn.deliver("again")) {
            case Overloaded(ms) => @Expect(ms > 0, true)
            case _ => @Fail("超限的投递应返回 Overloaded")
        }
        // 窗口过后恢复
        clock.advance(60_000)
        match (conn.deliver("again")) {
            case Delivered => ()
            case _ => @Fail("窗口过后投递应恢复")
        }
        kit.shutdown()
    }

    /** P2-9：出站 publish 按会话独立预算限流；超限抛 RateLimitExceededException */
    @TestCase
    public func publishOverLimitThrows(): Unit {
        let kit = ActorTestKit("edge-publish-rate")
        let clock = EdgeManualClock(1_000)
        let limiter = RateLimiter(RateLimitPolicy(1, 60_000), clock: { => clock.read() })
        let router = EdgeRouter(kit.system, MemoryDurableStateStore(), LocalEdgeResolver(), "edge-secret",
            rateLimiter: Some(limiter))

        @Expect(router.publish("p", "one") > 0, true)
        var threw = false
        try {
            router.publish("p", "two")
        } catch (e: RateLimitExceededException) {
            threw = true
            @Expect(e.retryAfterMillis > 0, true)
        }
        @Expect(threw, true)
        clock.advance(60_000)
        @Expect(router.publish("p", "three") > 0, true)
        kit.shutdown()
    }

    @TestCase
    public func noLimiterKeepsLegacyBehavior(): Unit {
        let kit = ActorTestKit("edge-rate-off")
        let router = EdgeRouter(kit.system, MemoryDurableStateStore(), LocalEdgeResolver(), "edge-secret")
        for (i in 0..10) {
            @Expect(connectAllowed(router, "s${i}", "10.0.0.1"), true)
        }
        kit.shutdown()
    }
}

func connectAllowed(router: EdgeRouter, sessionId: String, callerId: String): Bool {
    match (router.connect(sessionId, callerId: callerId)) {
        case Connected(_) => true
        case Unauthorized(_, _) => false
    }
}
