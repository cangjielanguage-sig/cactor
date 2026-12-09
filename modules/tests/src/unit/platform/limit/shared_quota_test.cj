/*
 * P1-26 后半段：分层共享配额（租户层 + 会话/代理层）
 *
 * 覆盖：两层配额分别生效；会话层超限不占用租户额度（补偿回退）；窗口过后恢复（注入虚拟时钟）；
 * 多实例共享同一 KvStore 时计数互通；pruneBefore 回收过期窗口桶。
 */
package cactor_tests.unit.platform.limit

import std.collection.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_platform.kv.*
import cactor_platform.limit.*

class QuotaClock {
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
public class SharedQuotaTest {
    private func quotaOf(store: KvStore, clock: QuotaClock): SharedQuota {
        SharedQuota(store,
            tenantPolicy: QuotaPolicy(10, 60_000),
            scopePolicy: QuotaPolicy(3, 60_000),
            clock: { => clock.read() })
    }

    /** 会话层先于租户层触顶；被拒的调用不占用租户额度 */
    @TestCase
    public func scopeLayerBlocksBeforeTenantAndRefundsTenant(): Unit {
        let clock = QuotaClock(0)
        let store = MemoryKvStore()
        let quota = quotaOf(store, clock)
        // 同一会话连续 3 次放行，第 4 次因会话层超限被拒
        for (_ in 0..3) {
            @Expect(quota.tryAcquire("acme", "session:a").allowed, true)
        }
        let denied = quota.tryAcquire("acme", "session:a")
        @Expect(denied.allowed, false)
        @Expect(denied.limit, 3)
        @Expect(denied.retryAfterMillis > 0, true)
        // 被拒的调用已从租户层回退：租户层仍只用了 3
        @Expect(quota.tenantUsed("acme"), 3)
        // 另一会话仍可继续用剩余租户额度
        @Expect(quota.tryAcquire("acme", "session:b").allowed, true)
        @Expect(quota.tenantUsed("acme"), 4)
    }

    /** 租户层触顶后，即使换成新会话也被拒（防单租户打满系统） */
    @TestCase
    public func tenantLayerBlocksAcrossScopes(): Unit {
        let clock = QuotaClock(0)
        let store = MemoryKvStore()
        // 会话层放大，只让租户层成为瓶颈
        let quota = SharedQuota(store,
            tenantPolicy: QuotaPolicy(5, 60_000),
            scopePolicy: QuotaPolicy(100, 60_000),
            clock: { => clock.read() })
        var allowed = 0
        for (i in 0..10) {
            if (quota.tryAcquire("acme", "session:${i}").allowed) {
                allowed++
            }
        }
        @Expect(allowed, 5)
        @Expect(quota.tenantUsed("acme"), 5)
        // 另一个租户不受影响
        @Expect(quota.tryAcquire("beta", "session:a").allowed, true)
    }

    /** 窗口过后计数归零，配额恢复（虚拟时钟，不 sleep） */
    @TestCase
    public func windowResetsAndAllowsAgain(): Unit {
        let clock = QuotaClock(1_000)
        let store = MemoryKvStore()
        let quota = SharedQuota(store,
            tenantPolicy: QuotaPolicy(2, 1_000),
            scopePolicy: QuotaPolicy(2, 1_000),
            clock: { => clock.read() })
        @Expect(quota.tryAcquire("acme", "s").allowed, true)
        @Expect(quota.tryAcquire("acme", "s").allowed, true)
        @Expect(quota.tryAcquire("acme", "s").allowed, false)
        clock.advance(1_000)
        // 新窗口：旧桶不再命中，重新放行
        @Expect(quota.tryAcquire("acme", "s").allowed, true)
        @Expect(quota.tenantUsed("acme"), 1)
    }

    /** 多实例共享同一 KV（如 DData）：一侧消耗的额度另一侧可见 */
    @TestCase
    public func quotaSharedAcrossInstances(): Unit {
        let clock = QuotaClock(0)
        let shared = MemoryKvStore()
        let a = quotaOf(shared, clock)
        let b = quotaOf(shared, clock)
        @Expect(a.tryAcquire("acme", "s").allowed, true)
        @Expect(a.tryAcquire("acme", "s").allowed, true)
        @Expect(b.tryAcquire("acme", "s").allowed, true)  // 共享计数已达 3 上限
        @Expect(b.tryAcquire("acme", "s").allowed, false) // 第 4 次被拒
        @Expect(b.tenantUsed("acme"), 3)
    }

    /** pruneBefore 回收过期窗口桶，键数不随窗口无界增长 */
    @TestCase
    public func pruneRemovesExpiredBuckets(): Unit {
        let clock = QuotaClock(0)
        let store = MemoryKvStore()
        let quota = SharedQuota(store,
            tenantPolicy: QuotaPolicy(100, 1_000),
            scopePolicy: QuotaPolicy(100, 1_000),
            clock: { => clock.read() })
        quota.tryAcquire("acme", "s")
        quota.tryAcquire("acme", "s")
        let before = store.keys().size
        @Expect(before >= 2, true)  // tenant 桶 + scope 桶
        clock.advance(2_000)
        let removed = quota.pruneBefore(clock.read())
        @Expect(removed >= 2, true)
        @Expect(store.keys().size, 0)
    }
}
