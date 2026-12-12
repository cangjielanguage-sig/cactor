/*
 * CActor Cluster.StreamRef - 流引用 sink（P2-20 拆分文件）
 *
 * 原 stream_ref_sink.cj（1006 行）按分区注释拆为同包多个文件，公开 API 不变：
 * - stream_ref_sink.cj         SinkRef
 * - stream_ref_sink_consumer.cj 本地消费句柄（StreamConsumer）
 * - stream_ref_sink_stage.cj   sink 阶段（TypedBehavior）
 * - stream_ref_sink_producer.cj 生产方（远端把元素推进来）
 */
package cactor_cluster.streamref
import std.collection.*
import std.sync.*
import cactor_core.actor.{ActorRef}
import cactor_core.message.{SerializationException, DeserializationException}
import cactor_core.typed.*
import cactor_foundation.reactive.{Subscriber, Subscription}
import cactor_remote.{RemoteActorRef}

private let SINK_REF_PREFIX: String = "sinkref:v1|"

// ================= SinkRef =================

/**
 * 指向 sink 阶段 Actor 的引用，可以放进请求消息交给远端生产方（对标 Akka SinkRef<T>）。
 *
 * - location：远端位置 "remote://host:port/name"；本节点没有远程层时为空（只能在本进程使用）。
 * - localRef：同进程时直接持有阶段引用；toWireString/fromWireString 之后为 None。
 * T 是幻象类型：线上只有位置与流标识，元素在生产端编码、在 sink 侧以 `as T` 还原，
 * 两端对 T 的理解不一致按协议违例失败，而不是悄悄丢弃。
 */
public class SinkRef<T> {
    public let streamId: String
    public let location: String
    public let localRef: Option<TypedActorRef<StreamRefMsg>>

    /** 一般由 StreamRefs.sinkRef 创建；直接构造用于自定义生产端（例如测试中的手写协议端点） */
    public init(streamId: String, location: String, localRef: Option<TypedActorRef<StreamRefMsg>>) {
        if (streamId.isEmpty() || streamId.contains("|")) {
            throw IllegalArgumentException("流标识不能为空且不能包含 '|'")
        }
        if (location.isEmpty() && localRef.isNone()) {
            throw IllegalArgumentException("SinkRef 至少需要远程位置或本地引用之一")
        }
        this.streamId = streamId
        this.location = location
        this.localRef = localRef
    }

    /** 能否跨进程传递（sink 所在节点有远程层） */
    public func isSerializable(): Bool {
        !location.isEmpty()
    }

    /** 过线文本，放进请求消息（StringMessage 或自定义编解码）即可；本地专用引用抛 SerializationException */
    public func toWireString(): String {
        if (location.isEmpty()) {
            throw SerializationException("SinkRef ${streamId} 只在本进程有效（sink 拥有方的 StreamRefs 没有远程层），不能跨节点传递")
        }
        "${SINK_REF_PREFIX}${streamId}|${location}"
    }

    /** 由 toWireString 的文本还原（不带本地引用） */
    public static func fromWireString(text: String): SinkRef<T> {
        if (!text.startsWith(SINK_REF_PREFIX)) {
            throw DeserializationException("不是 SinkRef 文本：${text}")
        }
        let rest = text[SINK_REF_PREFIX.size..]
        match (rest.indexOf("|")) {
            case Some(i) where i > 0 && i + 1 < rest.size =>
                SinkRef<T>(rest[0..i], rest[(i + 1)..], None<TypedActorRef<StreamRefMsg>>)
            case _ => throw DeserializationException("SinkRef 文本不完整：${text}")
        }
    }

    public func toString(): String {
        "SinkRef(${streamId}@${if (location.isEmpty()) { "local" } else { location }})"
    }
}

