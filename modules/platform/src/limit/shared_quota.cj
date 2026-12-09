/*
 * CActor Platform.Limit - 分层共享配额（P1-26 / B4 的后半段）
 *
 * 进程内固定窗口限流（RateLimiter）只在单实例生效；多实例/多节点部署下，各实例各算一份，
 * 实际放行量是"每实例上限 × 实例数"。这里把计数放进共享 `KvStore`，让同一租户/会话的配额
 * 在集群范围内（最终一致地）共享：
 *   - 接入 `DDataKvStore`：各节点按 gossip 合并计数，非强一致（见下方一致性说明）；
 *   - 接入 `FileKvStore`：单节点精确；接入外部强一致 KV 即获得该 KV 的一致性级别。
 *
 * 分层：一次调用同时受"租户"与"会话/代理"两层约束（tenant → agent/session），任一层超限即拒绝，
 * 避免单个会话打满整租户，也避免一个租户打满整个系统。
 *
 * 一致性边界（如实声明）：
 * - DData 的 PNCounter 是多主最终一致、只增不减，无法做严格的"检查-再递增"原子性；
 *   本实现先递增再判定，超限时通过补偿递减回退，因此**并发极端场景下短时间可能略超上限**，
 *   但不会因单个实例的计数泄漏而永久超限。需要严格配额应接强一致 KV（如外部数据库）。
 * - 窗口用"桶键"（`<prefix>/<tenant>/<scope>#<bucket>`）实现：过期桶需要由 `pruneBefore` 回收，
 *   否则键数随窗口数线性增长；建议由运维定时任务或调用方定期清理。
 */
package cactor_platform.limit

import std.convert.*
import std.time.*
import cactor_platform.kv.{KvStore}

/** 单层配额：windowMillis 内最多 limit 次 */
public struct QuotaPolicy {
    public let limit: Int64
    public let windowMillis: Int64

    public init(limit: Int64, windowMillis: Int64) {
        if (limit <= 0) {
            throw IllegalArgumentException("配额上限必须为正数: ${limit}")
        }
        if (windowMillis <= 0) {
            throw IllegalArgumentException("配额窗口必须为正数: ${windowMillis}")
        }
        this.limit = limit
        this.windowMillis = windowMillis
    }
}

/** 配额判定结果：拒绝时给出当前用量与建议等待毫秒数 */
public struct QuotaDecision {
    public let allowed: Bool
    public let used: Int64
    public let limit: Int64
    public let retryAfterMillis: Int64

    public init(allowed: Bool, used: Int64, limit: Int64, retryAfterMillis: Int64) {
        this.allowed = allowed
        this.used = used
        this.limit = limit
        this.retryAfterMillis = retryAfterMillis
    }
}

/**
 * 分层共享配额：租户层 + 会话/代理层。
 *
 * 典型用法：
 * ```cangjie
 * let quota = SharedQuota(ddataKv, tenantPolicy: QuotaPolicy(100_000, 60_000),
 *     scopePolicy: QuotaPolicy(1_000, 60_000))
 * let d = quota.tryAcquire("acme", "session:abc")
 * if (!d.allowed) { 返回 429，Retry-After: d.retryAfterMillis }
 * ```
 */
public class SharedQuota {
    private let store: KvStore
    private let tenantPolicy: QuotaPolicy
    private let scopePolicy: QuotaPolicy
    private let keyPrefix: String
    private let clock: () -> Int64

    /**
     * @param tenantPolicy 每个租户在窗口内的最大调用量
     * @param scopePolicy 每个会话/代理在窗口内的最大调用量
     * @param keyPrefix 计数键前缀（不同业务/环境隔离）
     * @param clock 毫秒时钟；测试注入虚拟时钟即可验证窗口恢复（不 sleep）
     */
    public init(store: KvStore, tenantPolicy!: QuotaPolicy, scopePolicy!: QuotaPolicy,
        keyPrefix!: String = "quota", clock!: () -> Int64 = { => DateTime.now().toUnixTimeStamp().toMilliseconds() }) {
        if (keyPrefix.isEmpty() || keyPrefix.contains("|")) {
            throw IllegalArgumentException("配额键前缀不能为空或包含 '|': ${keyPrefix}")
        }
        this.store = store
        this.tenantPolicy = tenantPolicy
        this.scopePolicy = scopePolicy
        this.keyPrefix = keyPrefix
        this.clock = clock
    }

    /** 一次调用同时计入租户层与会话/代理层；任一层超限则整体拒绝并补偿回退 */
    public func tryAcquire(tenantId: String, scopeId: String, amount!: Int64 = 1): QuotaDecision {
        if (amount <= 0) {
            throw IllegalArgumentException("配额增量必须为正数: ${amount}")
        }
        if (tenantId.isEmpty() || scopeId.isEmpty()) {
            throw IllegalArgumentException("租户与作用域标识不能为空")
        }
        let now = clock()
        let tenantKey = bucketKey("tenant", tenantId, tenantPolicy.windowMillis, now)
        let scopeKey = bucketKey("scope", "${tenantId}/${scopeId}", scopePolicy.windowMillis, now)

        let tenantUsed = store.incr(tenantKey, amount)
        if (tenantUsed > tenantPolicy.limit) {
            store.incr(tenantKey, -amount)
            return denied(tenantUsed - amount, tenantPolicy, now)
        }
        let scopeUsed = store.incr(scopeKey, amount)
        if (scopeUsed > scopePolicy.limit) {
            store.incr(scopeKey, -amount)
            // 租户层也已经加过，必须回退，否则拒绝的请求仍占用租户额度
            store.incr(tenantKey, -amount)
            return denied(scopeUsed - amount, scopePolicy, now)
        }
        // 两层都通过：返回更紧的那一层用量（调用方据此决定是否提前告警）
        let tight = if (tenantUsed * scopePolicy.limit >= scopeUsed * tenantPolicy.limit) {
            QuotaDecision(true, tenantUsed, tenantPolicy.limit, 0)
        } else {
            QuotaDecision(true, scopeUsed, scopePolicy.limit, 0)
        }
        tight
    }

    /**
     * 当前窗口内租户层已用次数（诊断用）。
     * 注意：DData 的 `incr` 落在独立的 PNCounter 键、`get` 读的是 LWWMap，二者键空间不同，
     * 故 DData 下这里返回 0；请以 `tryAcquire` 返回的 `used` 为准。File/Memory 实现有效。
     */
    public func tenantUsed(tenantId: String): Int64 {
        match (store.get(bucketKey("tenant", tenantId, tenantPolicy.windowMillis, clock()))) {
            case Some(v) => parseCount(v)
            case None => 0
        }
    }

    /** 当前窗口内某会话/代理层已用次数（诊断；DData 下返回 0，原因同 `tenantUsed`） */
    public func scopeUsed(tenantId: String, scopeId: String): Int64 {
        match (store.get(bucketKey("scope", "${tenantId}/${scopeId}", scopePolicy.windowMillis, clock()))) {
            case Some(v) => parseCount(v)
            case None => 0
        }
    }

    /**
     * 回收早于 `nowMillis` 所在窗口的计数桶（过期窗口不再需要）。
     * DData 下删除是最终一致的；建议由定时任务周期调用，避免键无界增长。
     */
    public func pruneBefore(nowMillis: Int64): Int64 {
        var removed: Int64 = 0
        for (key in store.list("${keyPrefix}/")) {
            match (bucketOf(key)) {
                case Some((_, windowMillis, bucket)) =>
                    if (bucket * windowMillis + windowMillis <= nowMillis) {
                        if (store.delete(key)) {
                            removed++
                        }
                    }
                case None => ()
            }
        }
        removed
    }

    private func bucketKey(layer: String, id: String, windowMillis: Int64, nowMillis: Int64): String {
        let bucket = nowMillis / windowMillis
        "${keyPrefix}/${layer}/${id}#${bucket}"
    }

    /** 从键尾解析 `#<bucket>` 与窗口长度（窗口长度编码在层名后不可得，改由调用方传入的层策略推断） */
    private func bucketOf(key: String): Option<(String, Int64, Int64)> {
        let hashIndex = key.lastIndexOf("#")
        match (hashIndex) {
            case Some(i) =>
                match (Int64.tryParse(key[(i + 1)..])) {
                    case Some(bucket) =>
                        // 窗口长度按层推断：tenant 层用 tenantPolicy，其余用 scopePolicy
                        let layer = if (key.startsWith("${keyPrefix}/tenant/")) { "tenant" } else { "scope" }
                        let windowMillis = if (layer == "tenant") { tenantPolicy.windowMillis } else {
                            scopePolicy.windowMillis
                        }
                        Some((layer, windowMillis, bucket))
                    case None => None<(String, Int64, Int64)>
                }
            case None => None<(String, Int64, Int64)>
        }
    }
    private func parseCount(text: String): Int64 {
        match (Int64.tryParse(text)) {
            case Some(v) => if (v < 0) { 0 } else { v }
            case None => 0
        }
    }

    private func denied(used: Int64, policy: QuotaPolicy, nowMillis: Int64): QuotaDecision {
        let elapsed = nowMillis % policy.windowMillis
        let retry = policy.windowMillis - elapsed
        QuotaDecision(false, if (used < 0) { 0 } else { used }, policy.limit, retry)
    }
}
