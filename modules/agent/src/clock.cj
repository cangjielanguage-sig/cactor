/*
 * CActor Agent - 时间注入（计划 20261213 §4.1 RunClock）
 *
 * 重放与过期判定禁止使用隐式墙钟：deadline、审批有效期与租约一律读取注入的 RunClock，
 * 测试用 ManualRunClock 才能得到确定性重放。
 */
package cactor_agent

import std.time.*

/** 运行层时钟：只暴露墙钟毫秒（跨主机比较只能用墙钟） */
public interface RunClock {
    func nowMillis(): Int64
}

/** 系统墙钟（默认） */
public class SystemRunClock <: RunClock {
    public init() {}

    public func nowMillis(): Int64 {
        DateTime.now().toUnixTimeStamp().toMilliseconds()
    }
}

/** 手动时钟：测试与重放用，只有显式 advance 才前进 */
public class ManualRunClock <: RunClock {
    private var current: Int64

    public init(startMillis!: Int64 = 1_700_000_000_000) {
        this.current = startMillis
    }

    public func nowMillis(): Int64 {
        current
    }

    public func set(millis: Int64): Unit {
        if (millis < current) {
            throw IllegalArgumentException("ManualRunClock 只能前进：${current} -> ${millis}")
        }
        current = millis
    }

    public func advance(millis: Int64): Unit {
        if (millis < 0) {
            throw IllegalArgumentException("advance 不能为负: ${millis}")
        }
        current += millis
    }
}
