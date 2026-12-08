/*
 * CActor Foundation.Coordination - 混合逻辑时钟（HLC，P1-10）
 *
 * LWW 系列的跨节点决胜依赖时间戳。若直接用调用方墙钟时间戳，时钟偏慢的节点在**已经看到**
 * 更新值之后写入，仍可能给出更小的时间戳，把旧值"覆盖回来"。HLC（Kulkarni et al.）用一个
 * 物理毫秒段 + 同一毫秒内的逻辑计数编码时间戳：既接近墙钟，又能保证"已观察到的写之后，
 * 本地 next 时间戳一定更大"（observe → now 的因果单调）。
 *
 * 编码：timestamp = (physicalMillis << 16) | (counter & 0xFFFF)。物理段约到公元 10000 年才溢出 Int64。
 * 注意：HLC 时间戳远大于裸墙钟毫秒，混部新旧版本（旧版本写裸毫秒）时 HLC 值恒胜；跨版本升级需整集群同版本。
 */
package cactor_foundation.coordination

import std.sync.*
import std.time.*

let HLC_COUNTER_BITS: Int64 = 16
let HLC_COUNTER_MASK: Int64 = (1 << 16) - 1

func hlcEncode(physicalMillis: Int64, counter: Int64): Int64 {
    (physicalMillis << HLC_COUNTER_BITS) | (counter & HLC_COUNTER_MASK)
}

func hlcDecode(timestamp: Int64): (Int64, Int64) {
    (timestamp >> HLC_COUNTER_BITS, timestamp & HLC_COUNTER_MASK)
}

/**
 * 混合逻辑时钟（线程安全、物理时钟可注入）。
 * - `now()`：生成严格大于此前所有 now/observe 的时间戳；
 * - `observe(ts)`：观察到远端时间戳后推进本地时钟，使后续 `now()` 大于它。
 */
public class HybridLogicalClock {
    private let lock = Mutex()
    private var lastPhysical: Int64 = 0
    private var counter: Int64 = 0
    private let physical: () -> Int64

    public init(physical!: () -> Int64 = { => DateTime.now().toUnixTimeStamp().toMilliseconds() }) {
        this.physical = physical
    }

    /** 生成一个严格单调递增的时间戳 */
    public func now(): Int64 {
        synchronized(lock) {
            let pt = physical()
            if (pt > lastPhysical) {
                lastPhysical = pt
                counter = 0
            } else {
                // 物理时间未前进（同一毫秒或墙钟回退）：逻辑计数 +1 保证单调
                counter++
                if (counter > HLC_COUNTER_MASK) {
                    // 同一毫秒内逻辑位用尽：推进物理段，回到计数 0，仍保证更大
                    lastPhysical++
                    counter = 0
                }
            }
            hlcEncode(lastPhysical, counter)
        }
    }

    /** 观察远端时间戳；非正数（无意义）忽略 */
    public func observe(remoteTimestamp: Int64): Unit {
        if (remoteTimestamp <= 0) {
            return
        }
        synchronized(lock) {
            let (rp, rc) = hlcDecode(remoteTimestamp)
            if (rp > lastPhysical || (rp == lastPhysical && rc > counter)) {
                lastPhysical = rp
                counter = rc
            }
        }
    }

    /** 当前已生成/观察到的最大时间戳（诊断；未产生时为 0） */
    public func lastTimestamp(): Int64 {
        synchronized(lock) {
            hlcEncode(lastPhysical, counter)
        }
    }
}
