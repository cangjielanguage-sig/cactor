/*
 * CActor Cluster - 成员管理（P2-20 拆分文件）
 *
 * 原 membership.cj（2236 行）按分区注释拆为同包多个文件，公开 API 不变：
 * - membership.cj            ClusterMembership 守护 Actor 与对外接口
 * - membership_member.cj     成员（Member）与成员状态
 * - membership_gossip.cj     成员视图的 gossip 传播
 * - membership_events.cj     集群事件与设置
 * - membership_compat.cj     加入时的哈希/协议版本兼容检查（E42）
 */
package cactor_cluster.membership
import std.sync.*
import std.time.*
import std.random.*
import std.collection.*
import std.sort.*
import std.convert.*
import cactor.api.{CActorSystem}
import cactor_runtime.lifecycle.CoordinatedShutdown
import cactor_core.actor.{Actor, ActorContext, ActorRef}
import cactor_core.message.{Message, MessageResult, StringMessage}
import cactor_foundation.network.{NetworkAddress}
import cactor_foundation.detector.{PhiAccrualFailureDetector, monotonicMillis}
import cactor_foundation.config.{LayeredConfig, ConfigException}
import cactor_foundation.logging.{Logging}
import cactor_remote.{SimpleRemoteManager}
import cactor_cluster.ddata.{FieldWriter, FieldReader, REPLICATOR_PROTOCOL_VERSION}

// ======================= 成员 =======================

public enum MemberStatus <: ToString & Equatable<MemberStatus> {
    | Joining
    | Up
    | Leaving
    | Exiting
    | Down
    | Removed

    /** 状态的先后：合并时取较大者 */
    public func rank(): Int64 {
        match (this) {
            case Joining => 0
            case Up => 1
            case Leaving => 2
            case Exiting => 3
            case Down => 4
            case Removed => 5
        }
    }

    public func toString(): String {
        match (this) {
            case Joining => "Joining"
            case Up => "Up"
            case Leaving => "Leaving"
            case Exiting => "Exiting"
            case Down => "Down"
            case Removed => "Removed"
        }
    }

    public operator func ==(other: MemberStatus): Bool {
        rank() == other.rank()
    }

    public operator func !=(other: MemberStatus): Bool {
        rank() != other.rank()
    }

    public static func parse(s: String): MemberStatus {
        match (s) {
            case "Joining" => Joining
            case "Up" => Up
            case "Leaving" => Leaving
            case "Exiting" => Exiting
            case "Down" => Down
            case "Removed" => Removed
            case _ => throw IllegalArgumentException("未知的成员状态: ${s}")
        }
    }
}

/** "地址#uid"：唯一确定一个节点实例（对标 Akka UniqueAddress） */
public func uniqueAddressOf(address: String, uid: UInt64): String {
    "${address}#${uid}"
}

/** 未显式配置数据中心时的默认值（与旧节点的语义一致） */
public let DEFAULT_DATA_CENTER: String = "default"

/** 集群成员（不可变） */
public class Member <: ToString {
    /** 远程地址 "host:port" */
    public let address: String
    public let status: MemberStatus
    /** 成为 Up 的顺序号，越小越老；尚未 Up 时为 0 */
    public let upNumber: Int64
    /** 该地址上进程的启动标识（SimpleRemoteManager.selfUid）；同一地址重启后不同 */
    public let uid: UInt64
    /**
     * 节点角色（对标 Akka Member.roles）：用于集群感知路由/分片把请求限定到某一类节点。
     * 角色随 gossip 传播；旧版本节点读不到该扩展段时会忽略，因此不需要升线协议版本。
     * 始终排序去重，便于比较与展示。
     */
    public let roles: Array<String>
    /**
     * 数据中心标识（对标 Akka Multi-DC 的 dataCenter）：用于"就近路由"。
     * 本实现只传播该属性并按它过滤路由候选，**尚未**把跨 DC 成员从 gossip 中隔离（C2a 的完整语义）。
     * 旧节点读不到该扩展段时按 "default" 处理。
     */
    public let dataCenter: String

    public init(address: String, status: MemberStatus, upNumber: Int64) {
        this(address, status, upNumber, 0, [], DEFAULT_DATA_CENTER)
    }

    public init(address: String, status: MemberStatus, upNumber: Int64, uid: UInt64) {
        this(address, status, upNumber, uid, [], DEFAULT_DATA_CENTER)
    }

    public init(address: String, status: MemberStatus, upNumber: Int64, uid: UInt64, roles: Array<String>) {
        this(address, status, upNumber, uid, roles, DEFAULT_DATA_CENTER)
    }

    public init(address: String, status: MemberStatus, upNumber: Int64, uid: UInt64, roles: Array<String>,
        dataCenter: String) {
        this.address = address
        this.status = status
        this.upNumber = upNumber
        this.uid = uid
        this.roles = normalizeRoles(roles)
        this.dataCenter = if (dataCenter.isEmpty()) { DEFAULT_DATA_CENTER } else { dataCenter }
    }

    public func withStatus(s: MemberStatus): Member {
        Member(address, s, upNumber, uid, roles, dataCenter)
    }

    /** 替换角色（排序去重） */
    public func withRoles(r: Array<String>): Member {
        Member(address, status, upNumber, uid, r, dataCenter)
    }

    /** 替换数据中心 */
    public func withDataCenter(dc: String): Member {
        Member(address, status, upNumber, uid, roles, dc)
    }

    /** 是否具备某个角色 */
    public func hasRole(role: String): Bool {
        roles.contains(role)
    }

    /** "地址#uid" */
    public func uniqueAddress(): String {
        uniqueAddressOf(address, uid)
    }

    /** 比 other 更老（upNumber 更小；相同时按地址），用于选择 Singleton 所在节点 */
    public func isOlderThan(other: Member): Bool {
        if (upNumber != other.upNumber) {
            if (upNumber == 0) {
                return false
            }
            if (other.upNumber == 0) {
                return true
            }
            return upNumber < other.upNumber
        }
        address < other.address
    }

    /** 同一实例、同一状态、角色与数据中心（用于 gossip 合并与诊断） */
    public func sameAs(other: Member): Bool {
        address == other.address && uid == other.uid && status == other.status && upNumber == other.upNumber &&
            dataCenter == other.dataCenter && sameRoles(roles, other.roles)
    }

    public func toString(): String {
        let r = if (roles.isEmpty()) { "" } else { ", roles=${roles}" }
        "Member(${address}#${uid}, ${status}, up#${upNumber}, dc=${dataCenter}${r})"
    }
}

func sameRoles(a: Array<String>, b: Array<String>): Bool {
    if (a.size != b.size) {
        return false
    }
    for (i in 0..a.size) {
        if (a[i] != b[i]) {
            return false
        }
    }
    true
}

/** 角色排序去重（插入排序：角色数量很小，避免引入排序依赖） */
func normalizeRoles(roles: Array<String>): Array<String> {
    if (roles.isEmpty()) {
        return Array<String>()
    }
    let uniq = ArrayList<String>()
    for (r in roles) {
        if (!r.isEmpty() && !uniq.contains(r)) {
            uniq.add(r)
        }
    }
    let out = uniq.toArray()
    for (i in 1..out.size) {
        let v = out[i]
        var j = i - 1
        while (j >= 0 && out[j] > v) {
            out[j + 1] = out[j]
            j--
        }
        out[j + 1] = v
    }
    out
}

