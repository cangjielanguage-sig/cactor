/*
 * CActor - 混合逻辑时钟（P1-10，cactor_foundation.coordination）
 *
 * 覆盖：
 *   - 同一物理毫秒内多次 now 严格递增（靠逻辑位）；
 *   - 物理时钟回退时仍单调递增；
 *   - observe 远端时间戳后，后续 now 严格大于它（因果单调，修复"看到新值又用更小时间戳覆盖"）；
 *   - observe 较小/非正时间戳不会让时钟回退；
 *   - 同一毫秒内逻辑位用尽时推进物理段，仍递增。
 */
package cactor_tests.unit.foundation

import std.unittest.*
import std.unittest.testmacro.*
import cactor_foundation.coordination.{HybridLogicalClock}

@Test
public class HybridLogicalClockTest {
    @TestCase
    public func sameMillisecondIsStrictlyIncreasing(): Unit {
        let fixed: Int64 = 1_700_000_000_000
        let hlc = HybridLogicalClock(physical: { => fixed })
        let a = hlc.now()
        let b = hlc.now()
        let c = hlc.now()
        @Expect(a < b, true)
        @Expect(b < c, true)
    }

    @TestCase
    public func clockRegressionStillMonotonic(): Unit {
        // 物理时钟依次返回 2000, 1000, 1000, 1000：第二次开始回退
        let values = [2_000, 1_000, 1_000, 1_000]
        let idx = Array<Int64>(1, repeat: 0)
        let hlc = HybridLogicalClock(physical: { =>
            let v = values[Int64(idx[0] % Int64(values.size))]
            idx[0] = idx[0] + 1
            v
        })
        let a = hlc.now()
        let b = hlc.now()
        let c = hlc.now()
        @Expect(a < b, true)
        @Expect(b < c, true)
    }

    @TestCase
    public func observeRemoteThenNowIsGreater(): Unit {
        let fixed: Int64 = 1_700_000_000_000
        let hlc = HybridLogicalClock(physical: { => fixed })
        let remote = hlc.now()
        // 另一个时钟观察到远端时间戳后，下一个时间戳必须严格更大
        let other = HybridLogicalClock(physical: { => fixed })
        other.observe(remote)
        @Expect(other.now() > remote, true)
    }

    @TestCase
    public func observeSmallerDoesNotRegress(): Unit {
        let fixed: Int64 = 1_700_000_000_000
        let hlc = HybridLogicalClock(physical: { => fixed })
        let big = hlc.now()
        hlc.observe(1)          // 更小的时间戳不应让时钟回退
        hlc.observe(-5)         // 非正数忽略
        let next = hlc.now()
        @Expect(next > big, true)
        @Expect(hlc.lastTimestamp() >= next, true)
    }

    @TestCase
    public func counterOverflowAdvancesPhysical(): Unit {
        let fixed: Int64 = 1_700_000_000_000
        let hlc = HybridLogicalClock(physical: { => fixed })
        var prev = hlc.now()
        var ok = true
        // 超过单毫秒逻辑位上限（65535）的连续调用：溢出时推进物理段，仍必须严格递增
        for (_ in 0..70_000) {
            let next = hlc.now()
            if (next <= prev) {
                ok = false
                break
            }
            prev = next
        }
        @Expect(ok, true)
    }
}
