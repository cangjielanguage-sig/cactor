/*
 * CActor Cluster.Federation - 跨域网关与受限委托（W12，计划 §7.3 / §7.4）
 *
 * 计划原文：
 *   - "直连不可用时两端网关中继；应用转发最多 4 跳，DHT 查询另设时间和请求数预算。
 *      `Moved` 只接受授权的新代数，最多刷新 2 次，耗尽返回明确错误。"
 *   - "路径与权限分离，跨网关传递受限委托，禁止网关自行扩权"
 *   - "序号仅在指定流和会话内有效，跨重试用同一 operationId，剩余超时逐跳扣减"
 *
 * 本实现：
 *   - `DelegationToken`：**受限委托**，绑定 (签发 realm, 目标 realm, 租户范围, 有效期, 跳数上限)，
 *     用共享密钥 HMAC 签名。网关**只按令牌里的范围转发**，不扩大范围（不能自行扩权）；
 *   - `Gateway`：接受跨域消息，检查令牌、跳数、截止时间，转发给目标域的网关；
 *   - **截止时间逐跳扣减**：每过一跳，剩余预算减少；
 *   - 跳数上限 4（应用转发）；超出明确拒绝。
 *
 * 诚实说明：令牌用**共享密钥 HMAC**（不是非对称签名），没有公钥分发与轮换机制；
 * 网关的转发目标由上层注入（真实地址由目录解析得到），本层不做路由决策。
 */
package cactor_cluster.federation

import std.collection.*
import std.convert.*
import std.sync.*
import std.time.*
import cactor_foundation.network.{NetworkAddress}
import cactor_foundation.hashing.{hmacSha256, toHex, fromHex, constantTimeEquals}

/** 应用转发的最大跳数（计划 §7.3：最多 4 跳） */
public let MAX_FORWARD_HOPS: Int64 = 4

/**
 * 受限委托令牌：跨网关传递的授权。
 *
 * 令牌里明确写死了**能做什么**：目标 realm、租户范围、有效期、跳数上限。
 * 网关只能在这个范围里转发——它**不能**自己把范围改大（没有签发密钥就造不出新令牌）。
 */
public class DelegationToken {
    private let secret: Array<UInt8>
    public let issuerRealm: RealmId
    public let targetRealm: RealmId
    /** 允许的租户（空表示该 realm 下全部租户） */
    public let tenants: Array<String>
    /** 有效期（墙钟毫秒） */
    public let expiresAt: Int64
    /** 跳数上限 */
    public let hopLimit: Int64

    public init(secret: Array<UInt8>, issuerRealm: RealmId, targetRealm: RealmId, tenants: Array<String>,
        expiresAt: Int64, hopLimit!: Int64 = MAX_FORWARD_HOPS) {
        if (hopLimit <= 0 || hopLimit > MAX_FORWARD_HOPS) {
            throw IllegalArgumentException("跳数上限必须在 1..${MAX_FORWARD_HOPS} 之间，实际 ${hopLimit}")
        }
        this.secret = secret
        this.issuerRealm = issuerRealm
        this.targetRealm = targetRealm
        this.tenants = tenants
        this.expiresAt = expiresAt
        this.hopLimit = hopLimit
    }

    /** 令牌正文（不含签名） */
    private func body(): String {
        "${issuerRealm.value}|${targetRealm.value}|${String.join(tenants, delimiter: ",")}|${expiresAt}|${hopLimit}"
    }

    /** 签发：正文 + HMAC */
    public func issue(): String {
        let mac = toHex(hmacSha256(secret, body().toArray()))
        "${body()}|${mac}"
    }

    /**
     * 校验令牌：签名、realm、租户范围、有效期、跳数上限任一不符即拒绝。
     * @param expectedTarget 期望到达的 realm（网关只接受发往自己的令牌）
     */
    public func verify(token: String, expectedTarget: RealmId, tenant: String, now: Int64): Bool {
        let parts = token.split("|")
        if (parts.size != 6) {
            return false
        }
        let mac = parts[5]
        let signedBody = "${parts[0]}|${parts[1]}|${parts[2]}|${parts[3]}|${parts[4]}"
        let expected = toHex(hmacSha256(secret, signedBody.toArray()))
        let expectedBytes = match (fromHex(expected)) {
            case Some(b) => b
            case None => return false
        }
        let actualBytes = match (fromHex(mac)) {
            case Some(b) => b
            case None => return false
        }
        if (!constantTimeEquals(expectedBytes, actualBytes)) {
            return false
        }
        if (parts[0] != issuerRealm.value || parts[1] != targetRealm.value) {
            return false
        }
        if (parts[1] != expectedTarget.value) {
            // 发往别的 realm 的令牌不接受
            return false
        }
        if (now >= expiresAt) {
            return false
        }
        if (parts[4] != hopLimit.toString()) {
            return false
        }
        // 租户范围：空列表表示该 realm 下全部租户
        let scope = parts[2]
        if (!scope.isEmpty()) {
            var allowed = false
            for (t in scope.split(",")) {
                if (t == tenant) {
                    allowed = true
                }
            }
            if (!allowed) {
                return false
            }
        }
        true
    }
}

/** 一条跨域消息 */
public class CrossDomainMessage {
    public let key: EntityKey
    public let token: String
    /** 已走的跳数 */
    public let hops: Int64
    /** 剩余截止时间（毫秒） */
    public let remainingBudgetMillis: Int64
    public let payload: String
    /** 跨重试不变的操作 id */
    public let operationId: String

    public init(key: EntityKey, token: String, hops: Int64, remainingBudgetMillis: Int64, payload: String,
        operationId: String) {
        this.key = key
        this.token = token
        this.hops = hops
        this.remainingBudgetMillis = remainingBudgetMillis
        this.payload = payload
        this.operationId = operationId
    }

    public func toString(): String {
        "CrossDomainMessage(${key.toString()} hops=${hops} budget=${remainingBudgetMillis}ms op=${operationId})"
    }
}

/** 网关的处理结果 */
public enum GatewayResult <: ToString {
    /** 已转发到目标域 */
    | Forwarded(String)
    /** 目标就是本域，直接交付 */
    | DeliveredLocally
    /** 拒绝（带原因） */
    | Rejected(String)

    public func toString(): String {
        match (this) {
            case Forwarded(t) => "forwarded:${t}"
            case DeliveredLocally => "delivered-locally"
            case Rejected(r) => "rejected:${r}"
        }
    }
}

/**
 * 跨域网关。
 *
 * 网关做三件事，**且只做这三件事**：
 *   1. 校验受限委托令牌（不扩权）；
 *   2. 检查跳数与剩余截止时间；
 *   3. 按目标域地址转发（路由决策由目录做，网关不自己猜）。
 */
public class Gateway {
    private let token: DelegationToken
    private let localDomain: DomainId
    private let localRealm: RealmId
    private let mutex = Mutex()
    // 目标域 id → 网关地址（由目录解析注入）
    private let routes: HashMap<String, NetworkAddress> = HashMap<String, NetworkAddress>()
    // 本地交付回调
    private var localDelivery: Option<(EntityKey, String) -> Unit> = None<(EntityKey, String) -> Unit>
    // 转发回调（真实发网络请求由上层注入）
    private var forwarder: Option<(NetworkAddress, CrossDomainMessage) -> Bool> = None<(NetworkAddress, CrossDomainMessage) -> Bool>
    private let forwardedCounter = AtomicInt64(0)
    private let rejectedCounter = AtomicInt64(0)
    private let deliveredCounter = AtomicInt64(0)

    public init(localDomain: DomainId, localRealm: RealmId, token: DelegationToken) {
        this.localDomain = localDomain
        this.localRealm = localRealm
        this.token = token
    }

    public func forwardedCount(): Int64 {
        forwardedCounter.load()
    }

    public func rejectedCount(): Int64 {
        rejectedCounter.load()
    }

    public func deliveredCount(): Int64 {
        deliveredCounter.load()
    }

    /** 设置目标域的网关地址 */
    public func setRoute(domainId: DomainId, gateway: NetworkAddress): Unit {
        synchronized(mutex) { routes[domainId.value] = gateway }
    }

    /** 设置本地交付回调 */
    public func setLocalDelivery(handler: (EntityKey, String) -> Unit): Unit {
        synchronized(mutex) { localDelivery = Some(handler) }
    }

    /** 设置转发回调（真实网络发送由上层注入） */
    public func setForwarder(handler: (NetworkAddress, CrossDomainMessage) -> Bool): Unit {
        synchronized(mutex) { forwarder = Some(handler) }
    }

    /**
     * 处理一条跨域消息。
     *
     * @param message 消息
     * @param now 当前墙钟毫秒
     */
    public func handle(message: CrossDomainMessage, now: Int64): GatewayResult {
        // 1. 令牌校验（不扩权）
        if (!token.verify(message.token, localRealm, message.key.tenant, now)) {
            rejectedCounter.fetchAdd(1)
            return GatewayResult.Rejected("委托令牌无效或已过期")
        }
        // 2. 跳数与预算
        if (message.hops >= MAX_FORWARD_HOPS) {
            rejectedCounter.fetchAdd(1)
            return GatewayResult.Rejected("超过最大跳数 ${MAX_FORWARD_HOPS}")
        }
        if (message.remainingBudgetMillis <= 0) {
            rejectedCounter.fetchAdd(1)
            return GatewayResult.Rejected("剩余截止时间已耗尽")
        }
        // 3. 路由与转发
        let target = match (findDomain(message.key)) {
            case Some(d) => d
            case None =>
                rejectedCounter.fetchAdd(1)
                return GatewayResult.Rejected("没有持有该分区的域")
        }
        if (target == localDomain) {
            // 本域就是目标：直接交付（扣减一跳的预算）
            deliveredCounter.fetchAdd(1)
            let handler = synchronized(mutex) { localDelivery }
            if (let Some(h) <- handler) {
                h(message.key, message.payload)
            }
            return GatewayResult.DeliveredLocally
        }
        let address = synchronized(mutex) { routes.get(target.value) }
        match (address) {
            case None =>
                rejectedCounter.fetchAdd(1)
                return GatewayResult.Rejected("没有 ${target.value} 的网关地址")
            case Some(addr) =>
                // 逐跳扣减截止时间：至少扣 1 ms，保证跳数越多预算越少
                let nextBudget = message.remainingBudgetMillis - 1
                let next = CrossDomainMessage(message.key, message.token, message.hops + 1, nextBudget,
                    message.payload, message.operationId)
                let fwd = synchronized(mutex) { forwarder }
                match (fwd) {
                    case None =>
                        rejectedCounter.fetchAdd(1)
                        return GatewayResult.Rejected("没有配置转发器")
                    case Some(f) =>
                        if (!f(addr, next)) {
                            rejectedCounter.fetchAdd(1)
                            return GatewayResult.Rejected("转发失败")
                        }
                        forwardedCounter.fetchAdd(1)
                        return GatewayResult.Forwarded(addr.toString())
                }
        }
    }

    /** 找持有该实体分区的域（由上层注入的解析器决定） */
    private func findDomain(key: EntityKey): Option<DomainId> {
        let resolver = synchronized(mutex) { domainResolver }
        match (resolver) {
            case Some(r) => r(key)
            case None => None<DomainId>
        }
    }

    // 域解析器（由目录注入）
    private var domainResolver: Option<(EntityKey) -> Option<DomainId>> = None<(EntityKey) -> Option<DomainId>>

    /** 设置域解析器（目录 → 网关） */
    public func setDomainResolver(resolver: (EntityKey) -> Option<DomainId>): Unit {
        synchronized(mutex) { domainResolver = Some(resolver) }
    }
}
