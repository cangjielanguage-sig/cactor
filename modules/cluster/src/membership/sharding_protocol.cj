/*
 * CActor Cluster - 集群分片（P2-20 拆分文件）
 *
 * 原 sharding.cj（2827 行）按分区注释拆为同包多个文件，公开 API 不变：
 * - sharding.cj            ClusterSharding 入口与 Region 的创建/停止
 * - sharding_hash.cj       实体 ID → 分片的稳定哈希
 * - sharding_codec.cj      ShardingEnvelope 及其编解码器
 * - sharding_settings.cj   ShardingSettings / ShardLeases / 分配策略 / 健康结构
 * - sharding_protocol.cj   移交协议消息（E13′）
 * - sharding_region.cj     ShardRegionActor（分片区域）
 */
package cactor_cluster.membership
import std.sync.*
import std.time.*
import std.collection.*
import std.convert.*
import std.sort.*
import cactor.api.{CActorSystem}
import cactor_core.actor.{Actor, ActorContext, ActorRef, Terminated, PoisonPill}
import cactor_core.message.{Message, MessageResult, MessageSerializer, MessageCodec, MessageCodecRegistry}
import cactor_foundation.network.{NetworkAddress}
import cactor_foundation.logging.{Logging}
import cactor_remote.{SimpleRemoteManager}
import cactor_persistence.{DurableStateStore}
import cactor_cluster.ddata.{Replicator, FieldWriter, FieldReader}
import cactor_foundation.detector.{monotonicMillis}
import cactor_core.typed.{TypedPromise}
import cactor_foundation.coordination.{Lease}

// ======================= 移交协议（E13′） =======================

/**
 * 分片区域之间的移交控制消息：
 * - BEGIN：发送方（按它的视图）是这些分片的拥有者，请接收方停止这些分片的实体；items 为 (分片, 轮次)；
 * - STOPPED：接收方这些分片的实体已全部终止，并且放弃了自己对它们的托管与获取（回应对应轮次）。
 * 带协议版本：版本不同的区域互不理睬（E42 已在加入时拒绝这种节点，这里是第二道防线）
 */
/** 手动/自动再平衡：把指定分片的拥有者改为 targetAddress（E13′ 之后的再平衡基础） */
public class ShardRebalance <: Message {
    public let shardId: Int64
    public let targetAddress: String
    public init(shardId: Int64, targetAddress: String) {
        this.shardId = shardId
        this.targetAddress = targetAddress
    }
    public func messageType(): String { "cactor.ShardRebalance" }
}

class ShardRebalanceCodec <: MessageCodec {
    public func encode(message: Message): Array<UInt8> {
        let c = (message as ShardRebalance).getOrThrow()
        FieldWriter().put(c.shardId).put(c.targetAddress).done().toArray()
    }
    public func decode(payload: Array<UInt8>): Message {
        let r = FieldReader(String.fromUtf8(payload))
        let sh = Int64.parse(r.next())
        let addr = r.next()
        ShardRebalance(sh, addr)
    }
}

public class ShardControl <: Message {
    public let kind: String
    public let from: String
    public let protocolVersion: Int64
    public let items: Array<(Int64, Int64)>

    public init(kind: String, from: String, protocolVersion: Int64, items: Array<(Int64, Int64)>) {
        this.kind = kind
        this.from = from
        this.protocolVersion = protocolVersion
        this.items = items
    }

    public func messageType(): String {
        "cactor.ShardControl"
    }
}

class ShardControlCodec <: MessageCodec {
    public func encode(message: Message): Array<UInt8> {
        let c = (message as ShardControl).getOrThrow()
        let w = FieldWriter().put(c.kind).put(c.from).put(c.protocolVersion).put(c.items.size)
        for ((sh, round) in c.items) {
            w.put(sh).put(round)
        }
        w.done().toArray()
    }

    public func decode(payload: Array<UInt8>): Message {
        let r = FieldReader(String.fromUtf8(payload))
        let kind = r.next()
        let from = r.next()
        let version = Int64.parse(r.next())
        let n = Int64.parse(r.next())
        if (n < 0 || n > 1_000_000) {
            throw IllegalArgumentException("分片控制消息损坏：条目数 ${n}")
        }
        let items = ArrayList<(Int64, Int64)>(n)
        for (_ in 0..n) {
            let sh = Int64.parse(r.next())
            items.add((sh, Int64.parse(r.next())))
        }
        ShardControl(kind, from, version, items.toArray())
    }
}


/** 负载报告：某节点各分片的实体数，供领导者做再平衡决策 */
public class ShardLoadReport <: Message {
    public let nodeAddress: String
    public let loads: Array<(Int64, Int64)>

    public init(nodeAddress: String, loads: Array<(Int64, Int64)>) {
        this.nodeAddress = nodeAddress
        this.loads = loads
    }
    public func messageType(): String { "cactor.ShardLoadReport" }
}

class ShardLoadReportCodec <: MessageCodec {
    public func encode(message: Message): Array<UInt8> {
        let c = (message as ShardLoadReport).getOrThrow()
        let w = FieldWriter().put(c.nodeAddress).put(c.loads.size)
        for ((sh, cnt) in c.loads) {
            w.put(sh).put(cnt)
        }
        w.done().toArray()
    }
    public func decode(payload: Array<UInt8>): Message {
        let r = FieldReader(String.fromUtf8(payload))
        let addr = r.next()
        let n = Int64.parse(r.next())
        if (n < 0 || n > 1_000_000) {
            throw IllegalArgumentException("负载报告损坏：条目数 ${n}")
        }
        let loads = ArrayList<(Int64, Int64)>(n)
        for (_ in 0..n) {
            let sh = Int64.parse(r.next())
            let cnt = Int64.parse(r.next())
            loads.add((sh, cnt))
        }
        ShardLoadReport(addr, loads.toArray())
    }
}

