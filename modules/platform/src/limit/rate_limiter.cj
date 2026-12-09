/*
 * CActor Platform.Limit - 平台 HTTP 入口的可选速率限制（G1-12 / P1-14）
 *
 * 默认不启用：入口的 limiter 参数默认为 None，行为与之前完全一致；配置后才生效。
 * 本文件只做"按调用方标识计数 + 给出 Retry-After"，不绑定 HTTP 框架：
 *   - 固定窗口算法：每个 key 一个 [windowStart, count]；到期计数归零；
 *   - 表有上限：记录数达到 maxKeys 时先清理过期窗口，仍超限则淘汰最早窗口的一条，
 *     调用方标识再多也不会让表无界增长；
 *   - 时钟可注入：`clock` 返回毫秒，测试用虚拟时钟验证"窗口过后恢复"，不 sleep。
 *
 * 标识由入口决定：MCP/Edge 已鉴权时用令牌 subject，否则用对端地址（或会话 id 兜底）。
 */
package cactor_platform.limit

import std.collection.*
import std.convert.*
import std.sync.*
import std.time.*
import cactor_platform.kv.{KvStore}

/** 限流决策：allowed=false 时 retryAfterMillis 给出建议等待时间（入口转成 Retry-After） */
public struct RateLimitDecision {
    public let allowed: Bool
    public let retryAfterMillis: Int64

    public init(allowed: Bool, retryAfterMillis: Int64) {
        this.allowed = allowed
        this.retryAfterMillis = retryAfterMillis
    }
}

/** 限流策略（固定窗口）：windowMillis 内最多 limit 次，最多跟踪 maxKeys 个调用方 */
public struct RateLimitPolicy {
    public let limit: Int64
    public let windowMillis: Int64
    public let maxKeys: Int64

    public init(limit: Int64, windowMillis: Int64, maxKeys!: Int64 = 10000) {
        if (limit <= 0) {
            throw IllegalArgumentException("限流上限必须为正数: ${limit}")
        }
        if (windowMillis <= 0) {
            throw IllegalArgumentException("限流窗口必须为正数: ${windowMillis}")
        }
        if (maxKeys <= 0) {
            throw IllegalArgumentException("限流表容量必须为正数: ${maxKeys}")
        }
        this.limit = limit
        this.windowMillis = windowMillis
        this.maxKeys = maxKeys
    }

    /**
     * "严格"预设（P1-13）：面向公网 HTTP 入口的保守默认——每个调用方每秒 100 次、最多跟踪 10 万个 key。
     * 对 MCP / Edge 这类暴露给外部客户端的入口，建议显式用 `RateLimiter(RateLimitPolicy.strict())` 开启限流，
     * 而不是依赖"默认不启用"。
     */
    public static func strict(): RateLimitPolicy {
        RateLimitPolicy(100, 1000, maxKeys: 100_000)
    }
}

/**
 * 限流拒绝异常：入口在某些路径上无法返回结构化结果（如 publish 返回 offset、
 * 回复 sink 直接调用）时用它表达"当前超限"，携带建议重试毫秒数。
 * 能返回结构化结果的路径（如 Edge.deliver）优先返回 Overloaded，不必抛异常。
 */
public class RateLimitExceededException <: Exception {
    public let retryAfterMillis: Int64

    public init(retryAfterMillis: Int64) {
        super("请求过于频繁，请在 ${retryAfterMillis}ms 后重试")
        this.retryAfterMillis = retryAfterMillis
    }
}

/** 一个调用方的固定窗口状态 */
class RateWindow {
    var windowStart: Int64
    var count: Int64

    init(nowMillis: Int64) {
        this.windowStart = nowMillis
        this.count = 0
    }
}

/**
 * 固定窗口限流器（线程安全、表有上限、时钟可注入）。
 *
 * 用法：
 * ```cangjie
 * let limiter = RateLimiter(RateLimitPolicy(100, 1000))  // 每秒 100 次
 * let d = limiter.tryAcquire("sub:alice")
 * if (!d.allowed) { /* 429 + Retry-After */ }
 * ```
 */
public class RateLimiter {
    private let policy: RateLimitPolicy
    private let clock: () -> Int64
    private let lock = Mutex()
    private let windows = HashMap<String, RateWindow>()
    private var lastSweep: Int64 = 0
    // 可选的共享 KV 后端（P2-9）：配置后计数落在共享存储，多实例/多节点共享同一份额度；
    // 同时用"两桶加权滑动窗口"消除固定窗口在边界处的 2 倍突发
    private let sharedStore: Option<KvStore>
    private let sharedPrefix: String

    /**
     * @param clock 毫秒时钟；默认取系统墙钟。测试注入虚拟时钟即可验证窗口恢复
     * @param sharedStore 可选共享 KV（如 `DDataKvStore`）：把计数放到共享存储，让多实例共享额度
     * @param sharedPrefix 共享计数的键前缀（不同入口/环境隔离）
     */
    public init(policy: RateLimitPolicy,
        clock!: () -> Int64 = { => DateTime.now().toUnixTimeStamp().toMilliseconds() },
        sharedStore!: Option<KvStore> = None, sharedPrefix!: String = "ratelimit") {
        this.policy = policy
        this.clock = clock
        this.lastSweep = clock()
        this.sharedStore = sharedStore
        if (sharedPrefix.isEmpty() || sharedPrefix.contains("|")) {
            throw IllegalArgumentException("限流共享前缀不能为空或包含 '|': ${sharedPrefix}")
        }
        this.sharedPrefix = sharedPrefix
    }

    /** 当前策略（诊断用；字段名 policy 与方法名不能重名，故叫 policyValue） */
    public func policyValue(): RateLimitPolicy {
        policy
    }

    /** 是否使用共享后端（诊断） */
    public func isShared(): Bool {
        sharedStore.isSome()
    }

    /** 记一次调用并判定是否放行；拒绝时给出建议等待毫秒数 */
    public func tryAcquire(key: String): RateLimitDecision {
        match (sharedStore) {
            case Some(store) => tryAcquireShared(store, key)
            case None => tryAcquireLocal(key)
        }
    }

    /** 进程内固定窗口（旧实现，保 1.x 行为） */
    private func tryAcquireLocal(key: String): RateLimitDecision {
        let now = clock()
        synchronized(lock) {
            sweepIfNeeded(now)
            let w = match (windows.get(key)) {
                case Some(existing) =>
                    advance(existing, now)
                    existing
                case None =>
                    if (Int64(windows.size) >= policy.maxKeys) {
                        evictOldest()
                    }
                    let created = RateWindow(now)
                    windows[key] = created
                    created
            }
            if (w.count >= policy.limit) {
                let remaining = w.windowStart + policy.windowMillis - now
                return RateLimitDecision(false, if (remaining < 0) { 0 } else { remaining })
            }
            w.count++
            RateLimitDecision(true, 0)
        }
    }

    /**
     * 共享后端 + 两桶加权滑动窗口（P2-9）。
     *
     * 为什么两桶：固定窗口在窗口边界允许"上一窗口末尾 + 下一窗口开头"合计 2×limit 次突发。
     * 这里把当前窗口计数与上一窗口计数按"当前窗口已过去比例"加权：`previous * (1 - elapsed/窗口) + current`，
     * 等价于对最近一个窗口做滑动估计，边界突发被平滑到约 1×limit。
     *
     * 一致性与原子性边界：先 `incr` 再判定、超限时 `incr(-1)` 补偿。DData 的 PNCounter 是多主最终一致，
     * 并发极端场景下可能短暂略超上限、或不同实例看到略不同的和（不会永久漂移）；需要严格全局语义应接强一致 KV。
     * 键必须包含共享前缀，避免与其它业务计数冲突；过期桶由调用方经 `prune(KvStore, nowMillis)` 回收。
     */
    private func tryAcquireShared(store: KvStore, key: String): RateLimitDecision {
        let now = clock()
        let window = policy.windowMillis
        let bucket = now / window
        let currentKey = "${sharedPrefix}/${key}#${bucket}"
        let previousKey = "${sharedPrefix}/${key}#${bucket - 1}"
        let used = store.incr(currentKey, 1)
        let previous = store.counterValue(previousKey)
        let elapsed = now % window
        // 剩余权重 = 上一窗口还"影响"当前估计的比例（向下取整到整数计数，避免频繁小写入抖动）
        let carried = previous - (previous * elapsed) / window
        let estimate = carried + used
        if (estimate > policy.limit) {
            store.incr(currentKey, -1)
            let retry = window - elapsed
            return RateLimitDecision(false, if (retry < 0) { 0 } else { retry })
        }
        RateLimitDecision(true, 0)
    }

    /**
     * 回收早于 `nowMillis` 所在窗口的共享计数桶（过期桶不再参与估计）。
     * 仅在使用共享后端时有效；建议由定时任务周期调用，避免键无界增长。返回删除的键数。
     */
    public func prune(store: KvStore, nowMillis: Int64): Int64 {
        let window = policy.windowMillis
        let oldestBucket = nowMillis / window - 1
        var removed: Int64 = 0
        for (k in store.list("${sharedPrefix}/")) {
            let hashIndex = k.lastIndexOf("#")
            if (let Some(i) <- hashIndex) {
                if (let Some(b) <- Int64.tryParse(k[(i + 1)..])) {
                    if (b < oldestBucket) {
                        if (store.delete(k)) {
                            removed++
                        }
                    }
                }
            }
        }
        removed
    }

    /** 当前跟踪的调用方数量（测试与诊断） */
    public func trackedKeys(): Int64 {
        synchronized(lock) {
            Int64(windows.size)
        }
    }

    /** 窗口到点归零（惰性，每次访问该 key 时判定） */
    private func advance(w: RateWindow, now: Int64): Unit {
        if (now - w.windowStart >= policy.windowMillis) {
            w.windowStart = now
            w.count = 0
        }
    }

    /** 每过一个窗口做一次全表过期清理，避免每次请求都全表扫描 */
    private func sweepIfNeeded(now: Int64): Unit {
        if (now - lastSweep < policy.windowMillis) {
            return
        }
        lastSweep = now
        let expired = ArrayList<String>()
        for ((k, w) in windows) {
            if (now - w.windowStart >= policy.windowMillis) {
                expired.add(k)
            }
        }
        for (k in expired) {
            windows.remove(k)
        }
    }

    /** 表满：移除窗口起点最早的一条，保证记录数始终不超过 maxKeys */
    private func evictOldest(): Unit {
        var oldestKey: Option<String> = None
        var oldestStart: Int64 = Int64.Max
        for ((k, w) in windows) {
            if (w.windowStart < oldestStart) {
                oldestStart = w.windowStart
                oldestKey = Some<String>(k)
            }
        }
        match (oldestKey) {
            case Some(k) => windows.remove(k)
            case None => ()
        }
    }
}
