/*
 * CActor Cluster.DData - Replicator（P2-20 拆分文件）
 *
 * 原 replicator.cj（2381 行）按分区注释拆分，公开 API 不变：
 * - replicator.cj           Replicator Actor、一致性级别（WriteMajority 等）与对外接口
 * - replicator_encoding.cj  状态的文本编码（带长度前缀）
 * - replicator_values.cj    可复制的值（GCounter / LWWMap 等）与 pruning 标记
 */
package cactor_cluster.ddata
import std.sync.*
import std.time.*
import std.collection.*
import std.convert.*
import std.sort.*
import std.random.*
import cactor.api.{CActorSystem}
import cactor_core.actor.{Actor, ActorContext, ActorRef}
import cactor_core.message.{Message, MessageResult, StringMessage}
import cactor_foundation.network.{NetworkAddress}
import cactor_foundation.logging.{Logger, Logging}
import cactor_foundation.coordination.{HybridLogicalClock}
import cactor_remote.{SimpleRemoteManager}
import cactor_core.typed.{TypedPromise}

// ======================= 文本编码 =======================

/** 带长度前缀的字段编码："<字节数>:<内容>"，内容可以包含任意字符（ddata 与集群成员协议共用） */
public class FieldWriter {
    let sb = StringBuilder()

    public init() {}

    public func put(s: String): FieldWriter {
        sb.append(s.size)
        sb.append(":")
        sb.append(s)
        this
    }

    public func put(n: Int64): FieldWriter {
        put(n.toString())
    }

    public func done(): String {
        sb.toString()
    }
}

/** FieldWriter 的读取端；格式错误时抛出 IllegalArgumentException */
public class FieldReader {
    let s: String
    var pos: Int64 = 0

    public init(s: String) {
        this.s = s
    }

    public func hasMore(): Bool {
        pos < s.size
    }

    public func next(): String {
        var i = pos
        while (i < s.size && s[i] != UInt8(UInt32(r':'))) {
            i++
        }
        if (i >= s.size) {
            throw IllegalArgumentException("编码损坏：缺少长度分隔符")
        }
        let len = Int64.tryParse(s[pos..i]) ?? -1
        let start = i + 1
        if (len < 0 || start + len > s.size) {
            throw IllegalArgumentException("编码损坏：长度越界")
        }
        pos = start + len
        s[start..pos]
    }

    public func nextInt(): Int64 {
        match (Int64.tryParse(next())) {
            case Some(n) => n
            case None => throw IllegalArgumentException("编码损坏：不是整数")
        }
    }
}

