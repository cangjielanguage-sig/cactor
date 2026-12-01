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
import cactor_persistence.{MemoryDurableStateStore}
import cactor_platform.edge.*
import cactor_platform.limit.*
import cactor_testkit.*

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
