/*
 * CActor Foundation.Network - 拥塞窗口（W09，计划 §7.1 传输能力矩阵 / §10.1 第 4 条）
 *
 * 语义：对标 RFC 9002 的思路但**不是** RFC 9002 实现，也不声称互通：
 *   - 慢启动：cwnd 随对端返还的信用线性增长，直到 ssthresh；
 *   - 拥塞避免：cwnd 按 MSS 比例缓慢增长；
 *   - 拥塞事件（写失败、超时）：ssthresh 减半、cwnd 回落；
 *   - 超时（黑洞）：cwnd 回到最小值。
 *
 * 这里的"确认"信号是**对端返还的流控信用**（WINDOW_UPDATE）：对端消费了数据才会返还信用，
 * 所以信用返还既是流控也是拥塞信号。真实 QUIC 用的是包级 ACK，本实现不声称等价。
 */
package cactor_foundation.network

import std.sync.*

/** 拥塞窗口的观测快照 */
public class CongestionSnapshot {
    public let cwnd: Int64
    public let ssthresh: Int64
    public let inFlight: Int64
    public let ackedBytes: Int64
    public let congestionEvents: Int64
    public let timeoutEvents: Int64

    public init(cwnd: Int64, ssthresh: Int64, inFlight: Int64, ackedBytes: Int64, congestionEvents: Int64,
        timeoutEvents: Int64) {
        this.cwnd = cwnd
        this.ssthresh = ssthresh
        this.inFlight = inFlight
        this.ackedBytes = ackedBytes
        this.congestionEvents = congestionEvents
        this.timeoutEvents = timeoutEvents
    }
}

/**
 * AIMD 拥塞窗口。线程安全。
 */
public class CongestionWindow {
    private let mutex = Mutex()
    private let minCwnd: Int64
    private let mss: Int64
    private var cwndValue: Int64
    private var ssthreshValue: Int64
    private var inFlightValue: Int64 = 0
    private var acked: Int64 = 0
    private var congestionEvents: Int64 = 0
    private var timeoutEvents: Int64 = 0

    /**
     * @param initialCwnd 初始拥塞窗口（字节）
     * @param minCwnd 拥塞后的下限，避免窗口塌到 0 后无法恢复
     * @param mss 最大报文段（拥塞避免阶段每确认一格按 MSS 记）
     * @param ssthresh 慢启动终点；<=0 时取 initialCwnd 的两倍
     */
    public init(initialCwnd: Int64, minCwnd: Int64, mss: Int64, ssthresh!: Int64 = 0) {
        if (initialCwnd <= 0 || minCwnd <= 0 || mss <= 0) {
            throw IllegalArgumentException("拥塞窗口参数必须为正：initial=${initialCwnd} min=${minCwnd} mss=${mss}")
        }
        if (minCwnd > initialCwnd) {
            throw IllegalArgumentException("拥塞窗口下限不能大于初始窗口")
        }
        this.minCwnd = minCwnd
        this.mss = mss
        this.cwndValue = initialCwnd
        this.ssthreshValue = if (ssthresh > 0) { ssthresh } else { initialCwnd * 2 }
    }

    /** 当前可再发送的字节数（不小于 0） */
    public func available(): Int64 {
        synchronized(mutex) {
            let left = cwndValue - inFlightValue
            if (left < 0) { 0 } else { left }
        }
    }

    public func cwnd(): Int64 {
        synchronized(mutex) { cwndValue }
    }

    public func ssthresh(): Int64 {
        synchronized(mutex) { ssthreshValue }
    }

    public func inFlight(): Int64 {
        synchronized(mutex) { inFlightValue }
    }

    /** 记一次在途发送 */
    public func onSend(bytes: Int64): Unit {
        if (bytes <= 0) { return }
        synchronized(mutex) { inFlightValue += bytes }
    }

    /**
     * 对端返还信用（等价于"这段数据被消费了"）：减少在途量并按 AIMD 放大窗口。
     * bytes 为对端确认消费的字节数。
     */
    public func onAck(bytes: Int64): Unit {
        if (bytes <= 0) { return }
        synchronized(mutex) {
            inFlightValue -= bytes
            if (inFlightValue < 0) { inFlightValue = 0 }
            acked += bytes
            if (cwndValue < ssthreshValue) {
                // 慢启动：每个新确认字节都放大窗口，最多涨到 ssthresh
                var next = cwndValue + bytes
                if (next > ssthreshValue) { next = ssthreshValue }
                cwndValue = next
            } else {
                // 拥塞避免：按 MSS 比例增长，至少 1 字节，保证窗口不会停住
                var inc = (mss * bytes) / cwndValue
                if (inc < 1) { inc = 1 }
                cwndValue += inc
            }
        }
    }

    /** 拥塞事件（写失败、对端报告重置等）：窗口减半 */
    public func onCongestion(): Unit {
        synchronized(mutex) {
            congestionEvents++
            var half = cwndValue / 2
            if (half < minCwnd) { half = minCwnd }
            ssthreshValue = half
            cwndValue = half
        }
    }

    /** 超时（路径黑洞）：窗口回到下限 */
    public func onTimeout(): Unit {
        synchronized(mutex) {
            timeoutEvents++
            var half = cwndValue / 2
            if (half < minCwnd) { half = minCwnd }
            ssthreshValue = half
            cwndValue = minCwnd
        }
    }

    public func snapshot(): CongestionSnapshot {
        synchronized(mutex) {
            CongestionSnapshot(cwndValue, ssthreshValue, inFlightValue, acked, congestionEvents, timeoutEvents)
        }
    }
}
