/*
 * CActor Foundation.Network - MTU / 载荷上限策略（W09，计划 §7.2 第 3 条）
 *
 * 规则（计划原话）：应用载荷上限取"协商值、路径可用载荷、本地预算"三者的最小值；超限拒绝或显式改走流，
 * 不依赖 IP 分片。
 *
 * 诚实说明：这里**不是 RFC 8899 DPLPMTUD**。它用"保守的探测反馈 + 单调阶梯下降"近似：
 *   - 初始取保守值（1150 B，IPv6 最小 MTU 1280 扣除头部与隧道余量）；
 *   - 探测成功可按步长缓慢上调（上限为协商值），失败立即下调并按阶梯记录；
 *   - 路径 MTU 变化只能通过显式 observePathMtu 或探测失败反映，不能自动发现黑洞。
 * 生产若接入 QUIC，应由其 DPLPMTUD 实现替换本策略，而不是继续外推。
 */
package cactor_foundation.network

import std.sync.*
import std.convert.*

/** 载荷超限：调用方应拒绝或改走可靠流 */
public class PayloadTooLargeException <: Exception {
    public let size: Int64
    public let limit: Int64

    public init(size: Int64, limit: Int64) {
        super("应用载荷 ${size} 字节超过路径上限 ${limit} 字节（不依赖 IP 分片，请拒绝或改走可靠流）")
        this.size = size
        this.limit = limit
    }
}

/** MTU 策略：协商值、路径观测值、本地预算三者的最小值生效 */
public class MtuPolicy {
    private let mutex = Mutex()
    private let negotiated: Int64
    private let localBudget: Int64
    private var pathObserved: Int64
    private var lastProbe: Int64
    private var decreases: Int64 = 0
    private var increases: Int64 = 0

    /**
     * @param negotiated 协商值（例如 QUIC/TCP 对端声明的上限）；<=0 表示未知
     * @param localBudget 本地预算（例如应用配置的单条数据报预算）
     * @param conservativeStart 初始路径估计（默认 1150，IPv6 最小 MTU 的保守扣除）
     */
    public init(negotiated: Int64, localBudget: Int64, conservativeStart!: Int64 = 1150) {
        let start = if (conservativeStart <= 0) { 1150 } else { conservativeStart }
        this.negotiated = if (negotiated <= 0) { start } else { negotiated }
        this.localBudget = if (localBudget <= 0) { start } else { localBudget }
        this.pathObserved = start
        this.lastProbe = start
    }

    /** 当前生效的应用载荷上限：min(协商值, 路径观测, 本地预算) */
    public func effectivePayload(): Int64 {
        synchronized(mutex) {
            var v = negotiated
            if (pathObserved < v) {
                v = pathObserved
            }
            if (localBudget < v) {
                v = localBudget
            }
            v
        }
    }

    public func check(size: Int64): Unit {
        let limit = effectivePayload()
        if (size > limit) {
            throw PayloadTooLargeException(size, limit)
        }
    }

    /**
     * 探测反馈：成功则按 maxStep 缓慢上调（不超过协商值）；失败则把路径观测下调到成功过的最大探测值，
     * 并记录一次下降。返回新的有效上限。
     */
    public func observeProbe(probeBytes: Int64, success: Bool, maxStep!: Int64 = 64): Int64 {
        synchronized(mutex) {
            if (success) {
                // 成功的探测只能把"已知可用"抬高到本次探测大小，最多每次 maxStep
                let cap = if (negotiated < localBudget) { negotiated } else { localBudget }
                var next = pathObserved
                if (probeBytes > next) {
                    let delta = probeBytes - next
                    next = if (delta > maxStep) { next + maxStep } else { probeBytes }
                }
                if (next > cap) {
                    next = cap
                }
                if (next > pathObserved) {
                    pathObserved = next
                    increases++
                }
                lastProbe = probeBytes
            } else {
                // 失败：路径观测回落到"本次探测之前已知可用"的值（至少上一次成功值）
                let next = if (lastProbe < pathObserved) { lastProbe } else { pathObserved - 1 }
                if (next < pathObserved) {
                    pathObserved = if (next < 576) { 576 } else { next }
                    decreases++
                }
            }
            var v = negotiated
            if (pathObserved < v) {
                v = pathObserved
            }
            if (localBudget < v) {
                v = localBudget
            }
            v
        }
    }

    /** 显式路径 MTU 变化（例如探测到更小的链路 MTU）：直接下调，不依赖后续探测 */
    public func observePathMtu(bytes: Int64): Int64 {
        if (bytes <= 0) {
            throw IllegalArgumentException("路径 MTU 必须为正: ${bytes}")
        }
        synchronized(mutex) {
            if (bytes < pathObserved) {
                pathObserved = bytes
                decreases++
            }
            var v = negotiated
            if (pathObserved < v) {
                v = pathObserved
            }
            if (localBudget < v) {
                v = localBudget
            }
            v
        }
    }

    public func negotiatedLimit(): Int64 {
        negotiated
    }

    public func localBudgetLimit(): Int64 {
        localBudget
    }

    /** (下降次数, 上升次数)，用于观测路径 MTU 变化 */
    public func changeCounts(): (Int64, Int64) {
        synchronized(mutex) { (decreases, increases) }
    }
}
