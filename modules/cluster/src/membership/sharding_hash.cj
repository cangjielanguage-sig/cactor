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

// ======================= 哈希 =======================

/** 64 位 FNV-1a：跨进程、跨版本稳定（乘法按 2^64 取模，仓颉默认检查溢出，因此显式声明回绕） */
@OverflowWrapping
public func stableHash(s: String): UInt64 {
    var h: UInt64 = 0xcbf29ce484222325
    for (b in s) {
        h = h ^ UInt64(b)
        h = h * 0x100000001b3
    }
    h
}

/**
 * 64 位最终混合（MurmurHash3 的 fmix64）：把输入的所有位雪崩到输出。
 *
 * 为什么必须加：FNV-1a 对"共享前缀、仅末位不同"的字符串（例如本机测试里顺序分配端口的
 * `127.0.0.1:4916{8,9,0}`）就近平移关系；直接比较 FNV 值取最大时，末位字符会系统性地
 * 决定大小关系——实测 64 个分片全部落在 .168/.170 两个节点上，.169 一个都分不到。
 * 先过一遍 fmix64 后分布变为 24/23/17，问题消失。
 */
@OverflowWrapping
public func mixHash(h: UInt64): UInt64 {
    var x = h
    x = x ^ (x >> 33)
    x = x * 0xff51afd7ed558ccd
    x = x ^ (x >> 33)
    x = x * 0xc4ceb9fe1a85ec53
    x = x ^ (x >> 33)
    x
}

/** 实体所在的分片（先混合再取模，避免短 id/共享前缀造成的低位聚集） */
public func shardOf(entityId: String, numberOfShards: Int64): Int64 {
    Int64(mixHash(stableHash(entityId)) % UInt64(numberOfShards))
}

/**
 * 分片的拥有者：在候选成员上做 rendezvous 哈希（成员变化时只有约 1/n 的分片移动）。
 * 取"混合后分数最大"的成员；分数相同按地址字典序兜底，保证各节点独立计算结果一致。
 */
public func shardOwner(shard: Int64, members: Array<String>): Option<String> {
    var best: Option<String> = None
    var bestScore: UInt64 = 0
    for (m in members) {
        let score = mixHash(stableHash("${shard}|${m}"))
        if (best.isNone() || score > bestScore || (score == bestScore && m > best.getOrThrow())) {
            best = Some(m)
            bestScore = score
        }
    }
    best
}

