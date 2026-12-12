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

// ======================= 事件与设置 =======================

/** 集群事件 */
public enum ClusterEvent <: ToString {
    | MemberJoined(Member)
    | MemberUp(Member)
    | MemberLeft(Member)
    | MemberExited(Member)
    | MemberDowned(Member)
    | MemberRemoved(Member)
    | UnreachableMember(Member)
    | ReachableMember(Member)
    | LeaderChanged(Option<String>)

    public func toString(): String {
        match (this) {
            case MemberJoined(m) => "MemberJoined(${m.address})"
            case MemberUp(m) => "MemberUp(${m.address})"
            case MemberLeft(m) => "MemberLeft(${m.address})"
            case MemberExited(m) => "MemberExited(${m.address})"
            case MemberDowned(m) => "MemberDowned(${m.address})"
            case MemberRemoved(m) => "MemberRemoved(${m.address})"
            case UnreachableMember(m) => "UnreachableMember(${m.address})"
            case ReachableMember(m) => "ReachableMember(${m.address})"
            case LeaderChanged(l) => "LeaderChanged(${l ?? "none"})"
        }
    }
}

/** 集群客户端查询前缀（C2c）：外部进程不加入集群也能拿到 Up 成员列表 */
public let CLUSTER_CLIENT_QUERY: String = "$cc-members|"

let DEFAULT_SEED_NODE_TIMEOUT = Duration.second * 5
let DEFAULT_PRUNE_TOMBSTONES_AFTER = Duration.hour * 24
/** SBR 默认稳定窗口：可达性视图稳定 7 s 后再判定（对标 Akka split-brain-resolver stable-after = 7 s） */
let DEFAULT_SBR_STABLE_AFTER = Duration.second * 7

// ======================= 加入时的兼容检查（E42） =======================

/** 分片两级哈希的算法版本：实体 → 分片为 FNV-1a 64 + fmix64 取模，分片 → 节点为 rendezvous（4bfecc0 起） */
public let SHARDING_HASH_VERSION: String = "2"

/** 分片移交协议版本：2 = 许可式两阶段移交（E13′） */
public let SHARDING_PROTOCOL_VERSION: Int64 = 2

/**
 * gossip 编码版本（E12′）：2 = 墓碑带移除时间、成员表不含 Removed 记录。
 * 作为内置兼容键 cactor.cluster.gossip 参与加入检查（E42），编码不同的节点不能混部
 */
public let CLUSTER_GOSSIP_VERSION: String = "2"

/** 墙钟毫秒：墓碑的移除时间随 gossip 传播，各节点按同一个时间清除（不能用各自的单调时钟） */
func wallClockMillis(): Int64 {
    DateTime.now().toUnixTimeStamp().toMilliseconds()
}

/** 本节点加入时比对的全部兼容键：框架内置 + 用户添加，按键排序 */
func compatibilityOf(settings: ClusterSettings): Array<(String, String)> {
    let byKey = HashMap<String, String>()
    byKey["cactor.sharding.hash"] = SHARDING_HASH_VERSION
    byKey["cactor.sharding.protocol"] = SHARDING_PROTOCOL_VERSION.toString()
    byKey["cactor.cluster.gossip"] = CLUSTER_GOSSIP_VERSION
    byKey["cactor.ddata.protocol"] = REPLICATOR_PROTOCOL_VERSION
    for ((k, v) in settings.joinCompatibility) {
        byKey[k] = v
    }
    let keys = byKey.keys().toArray()
    sort(keys)
    Array<(String, String)>(keys.size, { i => (keys[i], byKey[keys[i]]) })
}

func encodeCompatibility(entries: Array<(String, String)>): String {
    let w = FieldWriter().put(entries.size)
    for ((k, v) in entries) {
        w.put(k).put(v)
    }
    w.done()
}

func decodeCompatibility(text: String): HashMap<String, String> {
    let r = FieldReader(text)
    let n = Int64.parse(r.next())
    let m = HashMap<String, String>()
    for (_ in 0..n) {
        let k = r.next()
        m[k] = r.next()
    }
    m
}

/**
 * 加入请求与本节点的兼容键比对：键集合与取值必须完全一致。返回不兼容的原因，None 表示兼容。
 * 对方没有提供兼容信息（E42 之前的版本）同样不兼容：它的分片哈希 / 移交协议无从确认，混部可能双活
 */
public func joinIncompatibility(mine: Array<(String, String)>, theirs: Option<HashMap<String, String>>): Option<String> {
    let t = match (theirs) {
        case Some(m) => m
        case None => return Some("对方没有提供兼容信息（E42 之前的版本？）")
    }
    let problems = ArrayList<String>()
    let seen = HashSet<String>()
    for ((k, v) in mine) {
        seen.add(k)
        match (t.get(k)) {
            case Some(tv) where tv == v => ()
            case Some(tv) => problems.add("${k}：本节点 ${v}，对方 ${tv}")
            case None => problems.add("${k}：本节点 ${v}，对方没有")
        }
    }
    for ((k, tv) in t) {
        if (!seen.contains(k)) {
            problems.add("${k}：本节点没有，对方 ${tv}")
        }
    }
    if (problems.isEmpty()) {
        None
    } else {
        sort(problems)
        Some(String.join(problems.toArray(), delimiter: "；"))
    }
}

public struct ClusterSettings {
    public let gossipInterval: Duration
    public let heartbeatInterval: Duration
    public let phiThreshold: Float64
    public let acceptableHeartbeatPause: Duration
    /** 不可达成员的处理方式（脑裂处理），见 sbr.cj */
    public let downing: DowningStrategy
    /**
     * 首个种子等待其他种子回应的时限（同 Akka seed-node-timeout，默认 5 s）：
     * 时限内其他种子全部回 NACK 就立即组成集群；没有任何集群回应才在时限到后自己组成集群
     */
    public let seedNodeTimeout: Duration
    /**
     * 加入时比对的兼容键（对标 Akka configuration-compatibility-check / JoinConfigCompatChecker）：
     * 用户通过 withJoinCompatibility 添加；内置键（cactor. 开头，分片哈希与移交协议版本）总是参与比对
     */
    public let joinCompatibility: Array<(String, String)>
    /**
     * 墓碑保留时长（同 Akka prune-gossip-tombstones-after，默认 24 h）：被移除成员的墓碑超过这个时长后清除。
     * 期间迟到的旧 gossip 不能把被移除的实例复活；清除后只剩被隔离、已停止的旧进程，不再有影响
     */
    public let pruneTombstonesAfter: Duration

    /** 兼容旧接口：Some(d) 等价于 DowningStrategy.AutoDownAfter(d)，None 等价于 NoDowning */
    public init(gossipInterval: Duration, heartbeatInterval: Duration, phiThreshold: Float64,
        acceptableHeartbeatPause: Duration, autoDownUnreachableAfter: Option<Duration>) {
        this(gossipInterval, heartbeatInterval, phiThreshold, acceptableHeartbeatPause,
            match (autoDownUnreachableAfter) {
                case Some(d) => DowningStrategy.AutoDownAfter(d)
                case None => DowningStrategy.NoDowning
            })
    }

    public init(gossipInterval: Duration, heartbeatInterval: Duration, phiThreshold: Float64,
        acceptableHeartbeatPause: Duration, downing: DowningStrategy) {
        this(gossipInterval, heartbeatInterval, phiThreshold, acceptableHeartbeatPause, downing, DEFAULT_SEED_NODE_TIMEOUT)
    }

    public init(gossipInterval: Duration, heartbeatInterval: Duration, phiThreshold: Float64,
        acceptableHeartbeatPause: Duration, downing: DowningStrategy, seedNodeTimeout: Duration) {
        this(gossipInterval, heartbeatInterval, phiThreshold, acceptableHeartbeatPause, downing, seedNodeTimeout, [],
            DEFAULT_PRUNE_TOMBSTONES_AFTER)
    }

    init(gossipInterval: Duration, heartbeatInterval: Duration, phiThreshold: Float64,
        acceptableHeartbeatPause: Duration, downing: DowningStrategy, seedNodeTimeout: Duration,
        joinCompatibility: Array<(String, String)>, pruneTombstonesAfter: Duration) {
        this.gossipInterval = gossipInterval
        this.heartbeatInterval = heartbeatInterval
        this.phiThreshold = phiThreshold
        this.acceptableHeartbeatPause = acceptableHeartbeatPause
        this.downing = downing
        this.seedNodeTimeout = seedNodeTimeout
        this.joinCompatibility = joinCompatibility
        this.pruneTombstonesAfter = pruneTombstonesAfter
    }

    public func withSeedNodeTimeout(d: Duration): ClusterSettings {
        ClusterSettings(gossipInterval, heartbeatInterval, phiThreshold, acceptableHeartbeatPause, downing, d,
            joinCompatibility, pruneTombstonesAfter)
    }

    /**
     * 使用自定义脑裂决策（对标 Akka `DowningProvider`）。provider 的 `decide` 必须是纯函数：
     * 两侧各自在本地视图上计算，纯函数才能保证最多一侧存活。
     */
    public func withDowningProvider(provider: DowningProvider): ClusterSettings {
        ClusterSettings(gossipInterval, heartbeatInterval, phiThreshold, acceptableHeartbeatPause,
            DowningStrategy.Custom(provider), seedNodeTimeout, joinCompatibility, pruneTombstonesAfter)
    }

    /** 墓碑保留时长（见 pruneTombstonesAfter），其余不变 */
    public func withPruneTombstonesAfter(d: Duration): ClusterSettings {
        if (d <= Duration.Zero) {
            throw IllegalArgumentException("墓碑保留时长必须为正: ${d}")
        }
        ClusterSettings(gossipInterval, heartbeatInterval, phiThreshold, acceptableHeartbeatPause, downing,
            seedNodeTimeout, joinCompatibility, d)
    }

    /**
     * 增加一个加入时必须一致的兼容键（例如消息 schema 版本 "app.protocol" = "3"）：
     * 键不一致或对方没有该键的节点加入时被拒绝（REJECT），不会成为成员。cactor. 开头的键保留给框架
     */
    public func withJoinCompatibility(key: String, value: String): ClusterSettings {
        if (key.isEmpty() || key.startsWith("cactor.")) {
            throw IllegalArgumentException("兼容键不能为空，cactor. 开头的键保留给框架：${key}")
        }
        let next = ArrayList<(String, String)>()
        for ((k, v) in joinCompatibility) {
            if (k != key) {
                next.add((k, v))
            }
        }
        next.add((key, value))
        ClusterSettings(gossipInterval, heartbeatInterval, phiThreshold, acceptableHeartbeatPause, downing,
            seedNodeTimeout, next.toArray(), pruneTombstonesAfter)
    }

    /**
     * gossip 1s、心跳 1s、phi 8、可接受停顿 3s、默认脑裂处理 KeepMajority，稳定窗口 7s（对标 Akka SBR 的默认
     * stable-after = 7 s）。默认值是生产可用的：网络分区稳定 7 s 后，少数派一侧的不可达成员被 down，集群收敛。
     *
     * 分片获取 / 移交与单例 HandOver 采用许可式两阶段确认（单活不依赖视图收敛，E13′），必须等每个可能托管者确认。
     * 在 KeepMajority 下，被判定为少数派并 down 掉的成员不再阻止移交；只有在被 down 之前（最多约 7 s + 故障检测）
     * 相关分片与单例可能暂时不可用（等待超过阈值会记 WARN，并经 acquisitionHealth / handOverHealth 暴露）。
     *
     * 显式配置 NoDowning（DowningStrategy.NoDowning）时行为回到旧语义：不可达成员一直是"不可达但 Up"，不会被自动
     * down，相关分片与单例在它恢复或被手动 down 之前一直不可用。此时以 NoDowning 启动会记一条 WARN（见 ClusterDaemon），
     * 生产请改用 KeepMajority / KeepOldest / StaticQuorum，或静态环境才考虑 AutoDownAfter。
     */
    public static func defaults(): ClusterSettings {
        ClusterSettings(Duration.second, Duration.second, 8.0, Duration.second * 3,
            DowningStrategy.KeepMajority(DEFAULT_SBR_STABLE_AFTER))
    }

    /**
     * 从分层配置读取（键均在 cluster. 下，缺少的项取默认值）：
     *   gossip-interval、heartbeat-interval、phi-threshold、acceptable-heartbeat-pause（时长，例如 1s）
     *   downing = none | auto-down | keep-majority | keep-oldest | static-quorum
     *   stable-after（时长，SBR 策略使用，默认 7s）、auto-down-after（时长）、quorum-size（整数）
     *   seed-node-timeout（时长，默认 5s）
     *   未配置 cluster.downing 时与 ClusterSettings.defaults() 一致，取 keep-majority（stable-after 默认 7s）。
     */
    public static func fromConfig(cfg: LayeredConfig): ClusterSettings {
        let d = defaults()
        let stable = cfg.getDuration("cluster.stable-after", DEFAULT_SBR_STABLE_AFTER)
        let downing = match (cfg.getString("cluster.downing", "keep-majority")) {
            case "none" => DowningStrategy.NoDowning
            case "auto-down" => DowningStrategy.AutoDownAfter(cfg.getDuration("cluster.auto-down-after", Duration.second * 10))
            case "keep-majority" => DowningStrategy.KeepMajority(stable)
            case "keep-oldest" => DowningStrategy.KeepOldest(stable)
            case "static-quorum" => DowningStrategy.StaticQuorum(cfg.getInt("cluster.quorum-size"), stable)
            case other => throw ConfigException(
                "配置 cluster.downing = \"${other}\"（来自 ${cfg.origin("cluster.downing") ?? "?"}）不是 none / auto-down / keep-majority / keep-oldest / static-quorum；" +
                "自定义决策请用 ClusterSettings.withDowningProvider 以代码注入")
        }
        ClusterSettings(cfg.getDuration("cluster.gossip-interval", d.gossipInterval),
            cfg.getDuration("cluster.heartbeat-interval", d.heartbeatInterval),
            cfg.getFloat("cluster.phi-threshold", d.phiThreshold),
            cfg.getDuration("cluster.acceptable-heartbeat-pause", d.acceptableHeartbeatPause), downing,
            cfg.getDuration("cluster.seed-node-timeout", d.seedNodeTimeout))
    }

    /** 默认值 + KeepMajority 脑裂处理（可达性视图稳定 stableAfter 后判定） */
    public static func withKeepMajority(stableAfter: Duration): ClusterSettings {
        ClusterSettings(Duration.second, Duration.second, 8.0, Duration.second * 3, DowningStrategy.KeepMajority(stableAfter))
    }
}

/** 集群状态快照 */
public class ClusterSnapshot {
    /** 未被移除的成员，按地址排序 */
    public let members: Array<Member>
    public let unreachable: Array<String>
    public let leader: Option<String>
    public let converged: Bool

    init(members: Array<Member>, unreachable: Array<String>, leader: Option<String>, converged: Bool) {
        this.members = members
        this.unreachable = unreachable
        this.leader = leader
        this.converged = converged
    }

    public func member(address: String): Option<Member> {
        for (m in members) {
            if (m.address == address) {
                return Some(m)
            }
        }
        None
    }

    public func statusOf(address: String): Option<MemberStatus> {
        match (member(address)) {
            case Some(m) => Some(m.status)
            case None => None<MemberStatus>
        }
    }

    /** 状态为 Up 的成员数 */
    public func upCount(): Int64 {
        var n: Int64 = 0
        for (m in members) {
            if (m.status == MemberStatus.Up) {
                n++
            }
        }
        n
    }

    /** 具备某角色的成员（按地址排序，与 members 一致；不区分状态，调用方可再按 status 过滤） */
    public func membersWithRole(role: String): Array<Member> {
        let out = ArrayList<Member>()
        for (m in members) {
            if (m.hasRole(role)) {
                out.add(m)
            }
        }
        out.toArray()
    }

    /** 某地址上的成员是否具备该角色（地址不存在时为 false） */
    public func hasRole(address: String, role: String): Bool {
        match (member(address)) {
            case Some(m) => m.hasRole(role)
            case None => false
        }
    }

    /** 属于某数据中心的成员（与 members 同序） */
    public func membersInDataCenter(dc: String): Array<Member> {
        let out = ArrayList<Member>()
        for (m in members) {
            if (m.dataCenter == dc) {
                out.add(m)
            }
        }
        out.toArray()
    }

    /** 当前出现过的数据中心（排序去重） */
    public func dataCenters(): Array<String> {
        let set = HashSet<String>()
        for (m in members) {
            set.add(m.dataCenter)
        }
        let out = set.toArray()
        sort(out)
        out
    }
}

