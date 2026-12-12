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

// ======================= 信封 =======================

/** 发给分片实体的消息（远程传输时使用） */
public class ShardingEnvelope <: Message {
    public let entityId: String
    public let payload: Message
    /** 已经被转发过的次数：只转发一次，避免成员视图短暂不一致时来回转发 */
    let hops: Int64
    /**
     * 原始发送方（E12′，N16）：随信封缓冲与转发，投递时作为实体收到消息的 sender，实体 context.reply 即可回复。
     * 不进编码：跨节点时由远程层的发送方字段携带（远程发送方原样转交，回复直接回到发起方）
     */
    let sender: Option<ActorRef>

    public init(entityId: String, payload: Message) {
        this(entityId, payload, 0, None<ActorRef>)
    }

    init(entityId: String, payload: Message, hops: Int64) {
        this(entityId, payload, hops, None<ActorRef>)
    }

    init(entityId: String, payload: Message, hops: Int64, sender: Option<ActorRef>) {
        this.entityId = entityId
        this.payload = payload
        this.hops = hops
        this.sender = sender
    }

    func withHops(n: Int64): ShardingEnvelope {
        ShardingEnvelope(entityId, payload, n, sender)
    }

    public func messageType(): String {
        "cactor.ShardingEnvelope"
    }
}

class ShardingEnvelopeCodec <: MessageCodec {
    private let inner = MessageSerializer()

    public func encode(message: Message): Array<UInt8> {
        let e = (message as ShardingEnvelope).getOrThrow()
        let header = "${e.hops}:${e.entityId.size}:${e.entityId}".toArray()
        let body = inner.serialize(e.payload)
        let out = Array<UInt8>(header.size + body.size, repeat: 0)
        header.copyTo(out, 0, 0, header.size)
        body.copyTo(out, 0, header.size, body.size)
        out
    }

    public func decode(payload: Array<UInt8>): Message {
        var pos: Int64 = 0
        let hops = readNumber(payload, pos)
        pos = hops[1]
        let len = readNumber(payload, pos)
        pos = len[1]
        if (len[0] < 0 || pos + len[0] > payload.size) {
            throw IllegalArgumentException("分片信封损坏")
        }
        let id = String.fromUtf8(payload[pos..(pos + len[0])])
        pos += len[0]
        ShardingEnvelope(id, inner.deserialize(payload[pos..]), hops[0])
    }

    /** 读取 "<数字>:"，返回 (数字, 冒号之后的位置) */
    private static func readNumber(data: Array<UInt8>, start: Int64): Array<Int64> {
        var n: Int64 = 0
        var i = start
        while (i < data.size && data[i] != UInt8(UInt32(r':'))) {
            let d = data[i]
            if (d < UInt8(UInt32(r'0')) || d > UInt8(UInt32(r'9'))) {
                throw IllegalArgumentException("分片信封损坏")
            }
            n = n * 10 + Int64(d - UInt8(UInt32(r'0')))
            i++
        }
        if (i >= data.size) {
            throw IllegalArgumentException("分片信封损坏")
        }
        [n, i + 1]
    }
}

