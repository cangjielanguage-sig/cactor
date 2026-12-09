/*
 * CActor Platform.Limit - 固定窗口限流器（G1-12 / P1-14）
 *
 * 覆盖：窗口内放行到上限后拒绝并给出重试时间；窗口过后恢复（注入虚拟时钟，不 sleep）；
 * 不同调用方互不影响；记录表有上限，调用方再多也不会无界增长。
 */
package cactor_tests.unit.platform.limit

import std.collection.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_platform.kv.{MemoryKvStore}
import cactor_platform.limit.*

/** 可手动推进的毫秒时钟（测试注入，避免 sleep） */
class ManualClock {
    var now: Int64

    init(start: Int64) {
        this.now = start
    }

    func read(): Int64 {
        now
    }

    func advance(ms: Int64): Unit {
        now += ms
    }
}

@Test
public class RateLimiterTest {
    @TestCase
    public func fixedWindowBlocksThenRecovers(): Unit {
        let clock = ManualClock(1_000)
        let limiter = RateLimiter(RateLimitPolicy(2, 1_000), clock: { => clock.read() })
        @Expect(limiter.tryAcquire("a").allowed, true)
        @Expect(limiter.tryAcquire("a").allowed, true)
        let denied = limiter.tryAcquire("a")
        @Expect(denied.allowed, false)
        @Expect(denied.retryAfterMillis > 0, true)

        // 窗口未过仍是拒绝
        clock.advance(999)
        @Expect(limiter.tryAcquire("a").allowed, false)
        // 窗口过后恢复
        clock.advance(1)
        @Expect(limiter.tryAcquire("a").allowed, true)
    }

    @TestCase
    public func differentCallersAreIndependent(): Unit {
        let clock = ManualClock(5_000)
        let limiter = RateLimiter(RateLimitPolicy(1, 1_000), clock: { => clock.read() })
        @Expect(limiter.tryAcquire("sub:alice").allowed, true)
        @Expect(limiter.tryAcquire("sub:alice").allowed, false)
        // bob 不受 alice 影响
        @Expect(limiter.tryAcquire("sub:bob").allowed, true)
        @Expect(limiter.tryAcquire("sub:bob").allowed, false)
    }

    @TestCase
    public func tableIsBounded(): Unit {
        let clock = ManualClock(0)
        // 很长的窗口、永不因过期被清理，只能靠容量上限兜底
        let limiter = RateLimiter(RateLimitPolicy(1, 1_000_000, maxKeys: 3), clock: { => clock.read() })
        for (i in 0..50) {
            let _ = limiter.tryAcquire("caller-${i}")
        }
        @Expect(limiter.trackedKeys() <= 3, true)
    }

    @TestCase
    public func invalidPolicyIsRejected(): Unit {
        var zeroLimit = false
        try {
            let _ = RateLimitPolicy(0, 1_000)
        } catch (e: IllegalArgumentException) {
            zeroLimit = true
        }
        @Expect(zeroLimit, true)

        var zeroWindow = false
        try {
            let _ = RateLimitPolicy(1, 0)
        } catch (e: IllegalArgumentException) {
            zeroWindow = true
        }
        @Expect(zeroWindow, true)

        var zeroKeys = false
        try {
            let _ = RateLimitPolicy(1, 1_000, maxKeys: 0)
        } catch (e: IllegalArgumentException) {
            zeroKeys = true
        }
        @Expect(zeroKeys, true)
    }

    /** P2-9：共享后端——两个 limiter 实例共用同一 KV（模拟多实例），额度共享、超限一致 */
    @TestCase
    public func sharedBackendEnforcesAcrossInstances(): Unit {
        let clock = ManualClock(10_000)
        let kv = MemoryKvStore()
        let a = RateLimiter(RateLimitPolicy(3, 1_000), clock: { => clock.read() }, sharedStore: Some(kv))
        let b = RateLimiter(RateLimitPolicy(3, 1_000), clock: { => clock.read() }, sharedStore: Some(kv))
        @Expect(a.isShared(), true)
        // 同一窗口内两次经 a、一次经 b：合计 3 次放行
        @Expect(a.tryAcquire("k").allowed, true)
        @Expect(a.tryAcquire("k").allowed, true)
        @Expect(b.tryAcquire("k").allowed, true)
        // 第 4 次（任一实例）被拒：额度是全局共享的
        @Expect(b.tryAcquire("k").allowed, false)
        @Expect(a.tryAcquire("k").allowed, false)
    }

    /** P2-9：两桶加权滑动窗口——窗口边界不再允许 2×limit 突发 */
    @TestCase
    public func slidingWindowSmoothsBoundaryBurst(): Unit {
        let clock = ManualClock(0)
        let kv = MemoryKvStore()
        let limiter = RateLimiter(RateLimitPolicy(4, 1_000), clock: { => clock.read() }, sharedStore: Some(kv))
        // 第一个窗口用满 4 次
        for (_ in 0..4) {
            @Expect(limiter.tryAcquire("k").allowed, true)
        }
        @Expect(limiter.tryAcquire("k").allowed, false)
        // 跨到下一窗口极早期：上一窗口 4 次几乎全额计入估计，这里应几乎全部拒绝（固定窗口旧实现会再放 4 次）
        clock.advance(1_000)
        var allowedAtBoundary = 0
        for (_ in 0..4) {
            if (limiter.tryAcquire("k").allowed) {
                allowedAtBoundary++
            }
        }
        @Expect(allowedAtBoundary <= 1, true)
        // 过了整个窗口后恢复
        clock.advance(1_000)
        @Expect(limiter.tryAcquire("k").allowed, true)
    }

    /** P2-9：prune 回收过期桶，键数不随窗口无限增长 */
    @TestCase
    public func pruneRemovesExpiredSharedBuckets(): Unit {
        let clock = ManualClock(0)
        let kv = MemoryKvStore()
        let limiter = RateLimiter(RateLimitPolicy(10, 1_000), clock: { => clock.read() }, sharedStore: Some(kv))
        limiter.tryAcquire("k1")
        limiter.tryAcquire("k2")
        @Expect(kv.list("ratelimit/").size >= 2, true)
        clock.advance(5_000)
        let removed = limiter.prune(kv, clock.read())
        @Expect(removed >= 2, true)
    }
}
