/*
 * CActor Cluster.Federation - 联邦路由的实体键与域标识（W12，计划 §6.1）
 *
 * 计划原文："`EntityKey = (realm, tenant, kind, id)` 用带长度前缀的规范编码；
 * 稳定虚拟分区号由固定版本哈希产生，不随集群大小改变。"
 *
 * 本实现：
 *   - `EntityKey` 用**带长度前缀的规范编码**（先长度再字节），避免分隔符歧义，
 *     不同字段里出现分隔符也不会产生两种编码；
 *   - 虚拟分区号由**固定版本的哈希**产生：分区总数固定时，同一个实体永远落进同一个分区，
 *     **与集群有多少节点无关**（扩容不搬数据）；
 *   - `RealmId` / `RegionId` / `DomainId` 是分层标识（realm → region → domain → partition → entity）。
 *
 * 诚实说明：哈希沿用 cluster 分片已用的 FNV-1a + fmix64（跨进程、跨版本一致），
 * 但分区总数一旦确定就固定；改分区数等价于换一套分区，需要迁移流程。
 */
package cactor_cluster.federation

import std.collection.*
import std.convert.*
import cactor_cluster.membership.{stableHash, mixHash}
import cactor_foundation.hashing.{toHex}

/** realm：安全域，跨 realm 不互相路由 */
public struct RealmId <: ToString & Equatable<RealmId> {
    public let value: String

    public init(value: String) {
        if (value.isEmpty()) {
            throw IllegalArgumentException("realm 不能为空")
        }
        this.value = value
    }

    public func toString(): String {
        value
    }

    public operator func ==(other: RealmId): Bool {
        value == other.value
    }

    public operator func !=(other: RealmId): Bool {
        !(this == other)
    }
}

/** region：区域，目录只发布区域前缀、信任根和边界网关 */
public struct RegionId <: ToString & Equatable<RegionId> {
    public let value: String

    public init(value: String) {
        if (value.isEmpty()) {
            throw IllegalArgumentException("region 不能为空")
        }
        this.value = value
    }

    public func toString(): String {
        value
    }

    public operator func ==(other: RegionId): Bool {
        value == other.value
    }

    public operator func !=(other: RegionId): Bool {
        !(this == other)
    }
}

/** domain：成员域，有容量上限；与进程内 Actor Cell 区分 */
public struct DomainId <: ToString & Equatable<DomainId> {
    public let value: String

    public init(value: String) {
        if (value.isEmpty()) {
            throw IllegalArgumentException("domain 不能为空")
        }
        this.value = value
    }

    public func toString(): String {
        value
    }

    public operator func ==(other: DomainId): Bool {
        value == other.value
    }

    public operator func !=(other: DomainId): Bool {
        !(this == other)
    }
}

/**
 * 实体键：`(realm, tenant, kind, id)`。
 *
 * 规范编码是**带长度前缀**的：每段先写 4 字节大端长度再写内容。
 * 这样字段内容里出现任何分隔符都不会引起歧义，两种不同的键永远有不同的编码。
 */
public struct EntityKey <: ToString & Equatable<EntityKey> {
    public let realm: RealmId
    public let tenant: String
    public let kind: String
    public let id: String

    public init(realm: RealmId, tenant: String, kind: String, id: String) {
        if (tenant.isEmpty()) {
            throw IllegalArgumentException("tenant 不能为空")
        }
        if (kind.isEmpty()) {
            throw IllegalArgumentException("kind 不能为空")
        }
        if (id.isEmpty()) {
            throw IllegalArgumentException("id 不能为空")
        }
        this.realm = realm
        this.tenant = tenant
        this.kind = kind
        this.id = id
    }

    /** 规范编码（带长度前缀） */
    public func encode(): Array<UInt8> {
        let out = ArrayList<UInt8>()
        appendField(out, realm.value.toArray())
        appendField(out, tenant.toArray())
        appendField(out, kind.toArray())
        appendField(out, id.toArray())
        out.toArray()
    }

    /** 规范编码的十六进制文本（便于放进日志与测试断言） */
    public func encodeHex(): String {
        toHex(encode())
    }

    public func toString(): String {
        "${realm.value}/${tenant}/${kind}/${id}"
    }

    public operator func ==(other: EntityKey): Bool {
        realm == other.realm && tenant == other.tenant && kind == other.kind && id == other.id
    }

    public operator func !=(other: EntityKey): Bool {
        !(this == other)
    }

    /** 解码规范编码；格式非法返回 None（不抛异常，便于处理对端发来的坏数据） */
    public static func decode(bytes: Array<UInt8>): Option<EntityKey> {
        var offset = 0
        var fields = ArrayList<String>()
        for (_ in 0..4) {
            if (offset + 4 > bytes.size) {
                return None<EntityKey>
            }
            let len = (Int64(bytes[offset]) << 24) | (Int64(bytes[offset + 1]) << 16) |
                (Int64(bytes[offset + 2]) << 8) | Int64(bytes[offset + 3])
            offset += 4
            if (len < 0 || offset + len > bytes.size) {
                return None<EntityKey>
            }
            // 非 UTF-8 或长度不符：不是合法键
            let text = try {
                String.fromUtf8(bytes[offset..(offset + len)])
            } catch (_: Exception) {
                return None<EntityKey>
            }
            fields.add(text)
            offset += len
        }
        if (offset != bytes.size) {
            // 尾部有多余字节：不是规范编码
            return None<EntityKey>
        }
        try {
            Some(EntityKey(RealmId(fields[0]), fields[1], fields[2], fields[3]))
        } catch (_: Exception) {
            None<EntityKey>
        }
    }
}

/** 追加一个带长度前缀的字段 */
private func appendField(out: ArrayList<UInt8>, bytes: Array<UInt8>): Unit {
    let n = bytes.size
    out.add(UInt8((n >> 24) & 0xFF))
    out.add(UInt8((n >> 16) & 0xFF))
    out.add(UInt8((n >> 8) & 0xFF))
    out.add(UInt8(n & 0xFF))
    for (b in bytes) {
        out.add(b)
    }
}

/**
 * 虚拟分区号：由**固定版本哈希**产生。
 *
 * 关键性质：分区总数固定时，同一个实体永远落进同一个分区，
 * **不随集群大小改变**（扩容只改宿主，不改分区归属）。
 */
public func partitionOf(key: EntityKey, numberOfPartitions: Int64): Int64 {
    if (numberOfPartitions <= 0) {
        throw IllegalArgumentException("分区数必须为正: ${numberOfPartitions}")
    }
    Int64(mixHash(stableHash(key.encodeHex())) % UInt64(numberOfPartitions))
}

/**
 * 分区范围：一段连续的分区号 `[low, high]`。
 * 域持有分区范围；迁移以分区范围为单位。
 */
public class PartitionRange <: ToString & Equatable<PartitionRange> {
    public let low: Int64
    public let high: Int64

    public init(low: Int64, high: Int64) {
        if (low < 0 || high < low) {
            throw IllegalArgumentException("非法分区范围: [${low}, ${high}]")
        }
        this.low = low
        this.high = high
    }

    /** 范围是否覆盖某个分区 */
    public func contains(partition: Int64): Bool {
        partition >= low && partition <= high
    }

    /** 两个范围是否有交集 */
    public func overlaps(other: PartitionRange): Bool {
        low <= other.high && other.low <= high
    }

    /** 范围内分区数 */
    public func size(): Int64 {
        high - low + 1
    }

    public func toString(): String {
        "[${low},${high}]"
    }

    public operator func ==(other: PartitionRange): Bool {
        low == other.low && high == other.high
    }

    public operator func !=(other: PartitionRange): Bool {
        !(this == other)
    }
}

/** 把 `[0, total)` 均分成 n 段 */
public func splitPartitions(total: Int64, segments: Int64): Array<PartitionRange> {
    if (total <= 0 || segments <= 0 || segments > total) {
        throw IllegalArgumentException("非法切分参数: total=${total} segments=${segments}")
    }
    let out = ArrayList<PartitionRange>()
    let base = total / segments
    let extra = total % segments
    var low: Int64 = 0
    for (i in 0..segments) {
        // 前 extra 段多一个分区
        let size = base + (if (i < extra) { 1 } else { 0 })
        out.add(PartitionRange(low, low + size - 1))
        low += size
    }
    out.toArray()
}
