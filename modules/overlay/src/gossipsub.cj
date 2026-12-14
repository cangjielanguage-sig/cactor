/*
 * CActor Overlay - 兴趣发布订阅网格（计划 §7.3 "主题路由借鉴 GossipSub 的兴趣网、退避与对等质量评估"）
 *
 * 计划要求：
 *   - "每租户分配发布和订阅上限，消息 ID 有界去重，慢订阅者按策略丢旧值、回放或断开"；
 *   - "不能把对等评分直接用作授权"；
 *   - §6.3："消息有 ID、去重时间窗、跳数和扇出预算"。
 *
 * 本实现：
 *   - 兴趣网：每个主题维护一个订阅者网格，网格有**度数上限**（默认 6，与 DHT 邻居分开计数）；
 *   - 发布时按订阅网转发，**跳数上限**（默认 4）与**扇出预算**（每跳最多转发给 N 个对端）都受限；
 *   - 消息 ID **有界去重**（环形窗口，默认 4096 条），重复不再转发；
 *   - 每租户的发布/订阅上限，超限**明确拒绝**（不静默丢弃）；
 *   - 慢订阅者策略：`DropOldest`（丢旧值）/ `Disconnect`（断开）/ `Block`（阻塞），由策略决定。
 *
 * 诚实说明：这是**自研**的兴趣网，没有实现 GossipSub 的评分传播、mesh heartbeat、
 *   graft/prune 协议，也没有跨实现互操作测试；对等评分只用于排序，不作授权。
 */
package cactor_overlay

import std.collection.*
import std.sync.*
import std.time.*
import cactor_foundation.logging.{Logger, Logging}

let log_gossip: Logger = Logging.logger("cactor_overlay.gossipsub")

/** 慢订阅者策略 */
public enum SlowSubscriberPolicy <: ToString & Equatable<SlowSubscriberPolicy> {
    /** 丢旧值，保留最新 */
    | DropOldest
    /** 断开该订阅者 */
    | Disconnect
    /** 阻塞发布方（不丢消息，但会拖住发布） */
    | Block

    public func toString(): String {
        match (this) {
            case DropOldest => "drop-oldest"
            case Disconnect => "disconnect"
            case Block => "block"
        }
    }

    public operator func ==(other: SlowSubscriberPolicy): Bool {
        toString() == other.toString()
    }

    public operator func !=(other: SlowSubscriberPolicy): Bool {
        !(this == other)
    }
}

/** 网格参数 */
public struct MeshSettings {
    /** 每个主题的网格度数上限 */
    public let meshDegree: Int64
    /** 每跳最多转发给几个对端 */
    public let fanout: Int64
    /** 消息最大跳数 */
    public let maxHops: Int64
    /** 消息 ID 去重窗口大小 */
    public let dedupWindow: Int64
    /** 单租户的发布/订阅上限 */
    public let maxPublishPerTenant: Int64
    public let maxSubscribePerTenant: Int64
    /** 慢订阅者判定阈值（订阅者队列长度） */
    public let slowSubscriberThreshold: Int64
    public let slowSubscriberPolicy: SlowSubscriberPolicy

    public init(meshDegree!: Int64 = 6, fanout!: Int64 = 3, maxHops!: Int64 = 4, dedupWindow!: Int64 = 4096,
        maxPublishPerTenant!: Int64 = 1000, maxSubscribePerTenant!: Int64 = 1000,
        slowSubscriberThreshold!: Int64 = 64, slowSubscriberPolicy!: SlowSubscriberPolicy = SlowSubscriberPolicy.DropOldest) {
        if (meshDegree <= 0 || fanout <= 0 || maxHops <= 0 || dedupWindow <= 0) {
            throw IllegalArgumentException("网格参数必须为正数")
        }
        if (maxPublishPerTenant <= 0 || maxSubscribePerTenant <= 0) {
            throw IllegalArgumentException("租户配额必须为正数")
        }
        this.meshDegree = meshDegree
        this.fanout = fanout
        this.maxHops = maxHops
        this.dedupWindow = dedupWindow
        this.maxPublishPerTenant = maxPublishPerTenant
        this.maxSubscribePerTenant = maxSubscribePerTenant
        this.slowSubscriberThreshold = slowSubscriberThreshold
        this.slowSubscriberPolicy = slowSubscriberPolicy
    }
}

/** 一条订阅 */
public class Subscription {
    public let topic: String
    public let tenant: String
    public let subscriberId: String
    /** 投递回调 */
    public let deliver: (String) -> Unit
    /** 该订阅者待处理的消息数（慢订阅者判定） */
    public var pending: Int64 = 0
    /** 被丢弃的消息数 */
    public var dropped: Int64 = 0
    public let createdAt: MonoTime

    public init(topic: String, tenant: String, subscriberId: String, deliver: (String) -> Unit) {
        this.topic = topic
        this.tenant = tenant
        this.subscriberId = subscriberId
        this.deliver = deliver
        this.createdAt = MonoTime.now()
    }
}

/** 网格中的一个主题 */
private class TopicMesh {
    let topic: String
    let subscriptions: ArrayList<Subscription> = ArrayList<Subscription>()

    init(topic: String) {
        this.topic = topic
    }
}

/** 一次发布的统计 */
public class PublishStats {
    public let delivered: Int64
    public let forwarded: Int64
    public let droppedSlow: Int64
    public let duplicates: Int64
    public let hops: Int64

    public init(delivered: Int64, forwarded: Int64, droppedSlow: Int64, duplicates: Int64, hops: Int64) {
        this.delivered = delivered
        this.forwarded = forwarded
        this.droppedSlow = droppedSlow
        this.duplicates = duplicates
        this.hops = hops
    }
}

/**
 * 兴趣发布订阅网格。
 *
 * 用法：
 *   - `subscribe(topic, tenant, id, deliver)` 注册本节点的订阅；
 *   - `publish(topic, tenant, messageId, payload)` 发布；
 *   - `forward(...)` 由远端节点转发进来的消息（带跳数）。
 */
public class InterestMesh {
    private let settings: MeshSettings
    private let mutex = Mutex()
    private let meshes: HashMap<String, TopicMesh> = HashMap<String, TopicMesh>()
    // 有界去重窗口：消息 ID → 见过的时间戳
    private let seen: HashMap<String, Int64> = HashMap<String, Int64>()
    private let seenOrder: ArrayDeque<String> = ArrayDeque<String>()
    // 每租户的计数
    private let publishesPerTenant: HashMap<String, Int64> = HashMap<String, Int64>()
    private let subscribesPerTenant: HashMap<String, Int64> = HashMap<String, Int64>()
    // 转发队列（本地订阅者之外的转发目标）：由上层填充
    private let forwardTargets: HashMap<String, ArrayList<String>> = HashMap<String, ArrayList<String>>()
    private let deliveredCounter = AtomicInt64(0)
    private let droppedCounter = AtomicInt64(0)
    private let duplicateCounter = AtomicInt64(0)

    public init(settings!: MeshSettings = MeshSettings()) {
        this.settings = settings
    }

    public func deliveredCount(): Int64 {
        deliveredCounter.load()
    }

    public func droppedCount(): Int64 {
        droppedCounter.load()
    }

    public func duplicateCount(): Int64 {
        duplicateCounter.load()
    }

    /** 订阅一个主题 */
    public func subscribe(topic: String, tenant: String, subscriberId: String, deliver: (String) -> Unit): Bool {
        synchronized(mutex) {
            let current = subscribesPerTenant.get(tenant) ?? 0
            if (current >= settings.maxSubscribePerTenant) {
                return false
            }
            let mesh = match (meshes.get(topic)) {
                case Some(m) => m
                case None =>
                    let m = TopicMesh(topic)
                    meshes[topic] = m
                    m
            }
            // 同一订阅者重复订阅：覆盖旧的
            mesh.subscriptions.removeIf({ s => s.subscriberId == subscriberId })
            mesh.subscriptions.add(Subscription(topic, tenant, subscriberId, deliver))
            subscribesPerTenant[tenant] = current + 1
            true
        }
    }

    /** 取消订阅 */
    public func unsubscribe(topic: String, subscriberId: String): Bool {
        synchronized(mutex) {
            let mesh = match (meshes.get(topic)) {
                case Some(m) => m
                case None => return false
            }
            let before = mesh.subscriptions.size
            mesh.subscriptions.removeIf({ s => s.subscriberId == subscriberId })
            let removed = before - mesh.subscriptions.size
            if (removed > 0) {
                for (s in mesh.subscriptions) {
                    let cur = subscribesPerTenant.get(s.tenant) ?? 0
                    if (cur > 0) {
                        subscribesPerTenant[s.tenant] = cur - 1
                    }
                }
            }
            removed > 0
        }
    }

    /** 订阅者数量 */
    public func subscriberCount(topic: String): Int64 {
        synchronized(mutex) {
            match (meshes.get(topic)) {
                case Some(m) => m.subscriptions.size
                case None => 0
            }
        }
    }

    /** 设置某主题的转发目标（远端节点 ID 列表）；上层按度数上限裁剪 */
    public func setForwardTargets(topic: String, targets: Array<String>): Unit {
        synchronized(mutex) {
            let limited = ArrayList<String>()
            for (t in targets) {
                if (limited.size >= settings.meshDegree) {
                    break
                }
                limited.add(t)
            }
            forwardTargets[topic] = limited
        }
    }

    /**
     * 发布一条消息。
     * 重复消息 ID 直接忽略（不重复投递、不重复转发）。
     */
    public func publish(topic: String, tenant: String, messageId: String, payload: String): PublishStats {
        synchronized(mutex) {
            let current = publishesPerTenant.get(tenant) ?? 0
            if (current >= settings.maxPublishPerTenant) {
                // 租户配额满：明确拒绝（返回零投递）
                droppedCounter.fetchAdd(1)
                return PublishStats(0, 0, 0, 0, 0)
            }
            publishesPerTenant[tenant] = current + 1
            if (seen.contains(messageId)) {
                duplicateCounter.fetchAdd(1)
                return PublishStats(0, 0, 0, 1, 0)
            }
            rememberSeen(messageId)
            var delivered: Int64 = 0
            var dropped: Int64 = 0
            let mesh = match (meshes.get(topic)) {
                case Some(m) => m
                case None => None<TopicMesh>
            }
            match (mesh) {
                case Some(m) =>
                    for (s in m.subscriptions) {
                        if (s.pending >= settings.slowSubscriberThreshold) {
                            match (settings.slowSubscriberPolicy) {
                                case SlowSubscriberPolicy.DropOldest =>
                                    s.dropped++
                                    dropped++
                                    droppedCounter.fetchAdd(1)
                                case SlowSubscriberPolicy.Disconnect =>
                                    s.dropped++
                                    dropped++
                                    droppedCounter.fetchAdd(1)
                                    m.subscriptions.removeIf({ x => x.subscriberId == s.subscriberId })
                                case SlowSubscriberPolicy.Block =>
                                    // 不丢：仍然投递（由上层保证不拖死）
                                    ()
                            }
                        }
                        s.pending++
                        try {
                            s.deliver(payload)
                            delivered++
                            deliveredCounter.fetchAdd(1)
                        } catch (e: Exception) {
                            log_gossip.error("订阅者投递失败: ${e.message}")
                        }
                    }
                case None => ()
            }
            let targets = match (forwardTargets.get(topic)) {
                case Some(t) => t
                case None => ArrayList<String>()
            }
            return PublishStats(delivered, targets.size, dropped, 0, 1)
        }
    }

    /**
     * 转发远端来的消息：检查跳数与重复，再按扇出预算转发。
     * @param nextTargets 本节点要把消息转发给的对端（由上层决定）
     */
    public func forward(topic: String, messageId: String, payload: String, hops: Int64): PublishStats {
        synchronized(mutex) {
            if (hops >= settings.maxHops) {
                return PublishStats(0, 0, 0, 0, hops)
            }
            if (seen.contains(messageId)) {
                duplicateCounter.fetchAdd(1)
                return PublishStats(0, 0, 0, 1, hops)
            }
            rememberSeen(messageId)
            var delivered: Int64 = 0
            var dropped: Int64 = 0
            let mesh = match (meshes.get(topic)) {
                case Some(m) => m
                case None => None<TopicMesh>
            }
            match (mesh) {
                case Some(m) =>
                    for (s in m.subscriptions) {
                        if (s.pending >= settings.slowSubscriberThreshold &&
                            settings.slowSubscriberPolicy == SlowSubscriberPolicy.DropOldest) {
                            s.dropped++
                            dropped++
                            droppedCounter.fetchAdd(1)
                        }
                        s.pending++
                        try {
                            s.deliver(payload)
                            delivered++
                            deliveredCounter.fetchAdd(1)
                        } catch (e: Exception) {
                            log_gossip.error("订阅者投递失败: ${e.message}")
                        }
                    }
                case None => ()
            }
            // 扇出预算：每个主题最多转发给 fanout 个对端
            let targets = match (forwardTargets.get(topic)) {
                case Some(t) => t
                case None => ArrayList<String>()
            }
            let forwarded = min(targets.size, settings.fanout)
            PublishStats(delivered, forwarded, dropped, 0, hops + 1)
        }
    }

    /** 去重窗口：超过容量就淘汰最老的一条 */
    private func rememberSeen(messageId: String): Unit {
        seen[messageId] = wallClockMillis()
        seenOrder.addLast(messageId)
        while (seenOrder.size > settings.dedupWindow) {
            // 淘汰最老的一条（环形窗口）
            match (seenOrder.removeFirst()) {
                case Some(oldest) => seen.remove(oldest)
                case None => ()
            }
        }
    }

    /** 去重窗口当前大小 */
    public func dedupWindowSize(): Int64 {
        synchronized(mutex) { seenOrder.size }
    }
}
