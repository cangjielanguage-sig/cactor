/*
 * CActor Cluster - 集群 / 远程侧 Prometheus 指标（差距 4.10 的指标部分）
 *
 * 此前 `/metrics` 只有运行时指标（Actor 数、死信、调度器），集群侧 0 指标：
 * 看不到成员数、不可达数、分片托管数、隔离表大小、可靠投递未确认量。
 *
 * 设计：
 * - 抓取时一次性从 Cluster / ClusterSharding / Replicator / SimpleRemoteManager 取快照，
 *   写入 foundation 的 `MetricRegistry`（唯一指标源），同时渲染 Prometheus 文本；
 * - 不在业务路径打点：这些都是"读现有原子计数"的 gauge，抓取频率由 Prometheus 决定；
 * - 可选组件（分片、Replicator）未挂接时不输出对应指标，避免出现恒为 0 的误导序列。
 */
package cactor_cluster.membership

import std.collection.*
import cactor_foundation.monitoring.{MetricRegistry}
import cactor_remote.SimpleRemoteManager
import cactor_cluster.ddata.{Replicator}

/** 集群指标采集与 Prometheus 渲染（每次 render 读取一次实时快照） */
public class ClusterMetrics {
    private let cluster: Cluster
    private let remote: SimpleRemoteManager
    private var sharding: Option<ClusterSharding> = None<ClusterSharding>
    private var replicator: Option<Replicator> = None<Replicator>
    private let registry = MetricRegistry()

    public init(cluster: Cluster, remote: SimpleRemoteManager) {
        this.cluster = cluster
        this.remote = remote
        // 固定指标集：值在每次 render 时刷新
        registry.gauge("cactor_cluster_members_up")
        registry.gauge("cactor_cluster_members_total")
        registry.gauge("cactor_cluster_unreachable")
        registry.gauge("cactor_cluster_converged")
        registry.gauge("cactor_cluster_gossip_total")
        registry.gauge("cactor_cluster_quarantined")
        registry.gauge("cactor_cluster_pending_asks")
        registry.gauge("cactor_remote_reliable_resent_total")
        registry.gauge("cactor_remote_reliable_duplicates_total")
        registry.gauge("cactor_remote_reliable_unacked")
        // P2-17：downing 策略与移交等待此前只在 JSON 端点里，Prometheus 侧不可见
        registry.gauge("cactor_cluster_downing_strategy")
        // P2-17 扩展：成员按状态分布
        registry.gauge("cactor_cluster_members_joining")
        registry.gauge("cactor_cluster_members_leaving")
        registry.gauge("cactor_cluster_members_exiting")
        registry.gauge("cactor_cluster_members_down")
    }

    /** 挂接分片：之后输出分片托管 / 获取中 / 实体数指标 */
    public func attachSharding(s: ClusterSharding): ClusterMetrics {
        sharding = Some(s)
        registry.gauge("cactor_cluster_shards_owned")
        registry.gauge("cactor_cluster_shards_acquiring")
        registry.gauge("cactor_cluster_entities_local")
        registry.gauge("cactor_cluster_entities_passivated_total")
        // P2-17：移交等待（NoDowning / 不可达成员阻塞）的可观测性
        registry.gauge("cactor_cluster_shards_pending_handover_members")
        registry.gauge("cactor_cluster_shards_unreachable_handover_members")
        registry.gauge("cactor_cluster_shards_handover_slow")
        registry.gauge("cactor_cluster_shards_handover_oldest_ms")
        registry.gauge("cactor_cluster_shards_awaiting_lease")
        this
    }

    /** 挂接 Replicator：输出键数量 */
    public func attachReplicator(r: Replicator): ClusterMetrics {
        replicator = Some(r)
        registry.gauge("cactor_cluster_ddata_keys")
        this
    }

    /** 程序化读取（唯一指标源，已由最近一次 render 刷新） */
    public func registryValue(): MetricRegistry {
        registry
    }

    /**
     * 读取实时值、同步进 MetricRegistry，并返回 Prometheus 文本（text/plain; version=0.0.4）。
     */
    public func renderPrometheus(): String {
        let snap = cluster.state()
        var up: Int64 = 0
        for (m in snap.members) {
            if (m.status == MemberStatus.Up) {
                up++
            }
        }
        let total = Int64(snap.members.size)
        let unreachable = Int64(snap.unreachable.size)
        let converged: Int64 = if (snap.converged) { 1 } else { 0 }
        let gossip = cluster.gossipCount()
        let quarantined = remote.quarantinedCount()
        let pendingAsks = remote.pendingAskCount()
        let (resent, duplicates, unacked) = remote.reliableStats()

        set("cactor_cluster_members_up", up)
        set("cactor_cluster_members_total", total)
        set("cactor_cluster_unreachable", unreachable)
        set("cactor_cluster_converged", converged)
        set("cactor_cluster_gossip_total", gossip)
        set("cactor_cluster_quarantined", quarantined)
        set("cactor_cluster_pending_asks", pendingAsks)
        set("cactor_remote_reliable_resent_total", resent)
        set("cactor_remote_reliable_duplicates_total", duplicates)
        set("cactor_remote_reliable_unacked", unacked)
        let downing = downingCode(cluster.downingStrategy())
        set("cactor_cluster_downing_strategy", downing)

        let sb = StringBuilder()
        writeGauge(sb, "cactor_cluster_members_up", "Cluster members in Up state", up)
        writeGauge(sb, "cactor_cluster_members_total", "Cluster members not yet removed", total)
        writeGauge(sb, "cactor_cluster_unreachable", "Members currently considered unreachable", unreachable)
        writeGauge(sb, "cactor_cluster_converged", "1 when the local gossip view is converged", converged)
        writeGauge(sb, "cactor_cluster_gossip_total", "Gossip messages sent by this node", gossip)
        writeGauge(sb, "cactor_cluster_quarantined", "Quarantined remote node instances", quarantined)
        writeGauge(sb, "cactor_cluster_pending_asks", "Remote asks awaiting a reply", pendingAsks)
        writeGauge(sb, "cactor_remote_reliable_resent_total", "Reliable messages resent", resent)
        writeGauge(sb, "cactor_remote_reliable_duplicates_total", "Reliable messages dropped as duplicates", duplicates)
        writeGauge(sb, "cactor_remote_reliable_unacked", "Reliable messages awaiting acknowledgement", unacked)
        writeGauge(sb, "cactor_cluster_downing_strategy", "Downing strategy code (0 NoDowning, 1 AutoDown, 2 KeepMajority, 3 KeepOldest, 4 StaticQuorum, 5 Custom)", downing)

        // P2-17 扩展：成员按状态分布（此前只有 Up/不可达两个聚合数，看不到 Joining/Leaving/Exiting/Down）
        let byState = memberCountsByState(snap.members)
        set("cactor_cluster_members_joining", byState[0])
        set("cactor_cluster_members_leaving", byState[2])
        set("cactor_cluster_members_exiting", byState[3])
        set("cactor_cluster_members_down", byState[4])
        sb.append("# HELP cactor_cluster_members_by_state Cluster members grouped by MemberStatus\n")
        sb.append("# TYPE cactor_cluster_members_by_state gauge\n")
        sb.append("cactor_cluster_members_by_state{state=\"joining\"} ${byState[0]}\n")
        sb.append("cactor_cluster_members_by_state{state=\"up\"} ${byState[1]}\n")
        sb.append("cactor_cluster_members_by_state{state=\"leaving\"} ${byState[2]}\n")
        sb.append("cactor_cluster_members_by_state{state=\"exiting\"} ${byState[3]}\n")
        sb.append("cactor_cluster_members_by_state{state=\"down\"} ${byState[4]}\n")
        sb.append("cactor_cluster_members_by_state{state=\"removed\"} ${byState[5]}\n")

        match (sharding) {
            case Some(s) =>
                let (hosted, acquiring, completed) = s.shardStats()
                let entities = s.localEntityCount()
                let passivated = s.passivatedCount()
                set("cactor_cluster_shards_owned", hosted)
                set("cactor_cluster_shards_acquiring", acquiring)
                set("cactor_cluster_entities_local", entities)
                set("cactor_cluster_entities_passivated_total", passivated)
                writeGauge(sb, "cactor_cluster_shards_owned", "Shards hosted on this node", hosted)
                writeGauge(sb, "cactor_cluster_shards_acquiring", "Shards this node is acquiring", acquiring)
                writeGauge(sb, "cactor_cluster_shards_acquisitions_total", "Completed shard acquisitions", completed)
                writeGauge(sb, "cactor_cluster_entities_local", "Entities running on this node", entities)
                writeGauge(sb, "cactor_cluster_entities_passivated_total", "Entities passivated by idle timeout", passivated)
                // P2-17：移交等待明细——NoDowning 或不可达成员会让获取长期停在 pending，这些指标让它可观测
                let health = s.acquisitionHealth()
                let pendingMembers = Int64(health.pendingMembers.size)
                let unreachablePending = Int64(health.unreachablePending.size)
                set("cactor_cluster_shards_pending_handover_members", pendingMembers)
                set("cactor_cluster_shards_unreachable_handover_members", unreachablePending)
                set("cactor_cluster_shards_handover_slow", health.slow)
                set("cactor_cluster_shards_handover_oldest_ms", health.oldestMs)
                set("cactor_cluster_shards_awaiting_lease", health.awaitingLease)
                writeGauge(sb, "cactor_cluster_shards_pending_handover_members", "Members still confirming shard hand-off", pendingMembers)
                writeGauge(sb, "cactor_cluster_shards_unreachable_handover_members", "Pending hand-off members currently unreachable", unreachablePending)
                writeGauge(sb, "cactor_cluster_shards_handover_slow", "Shards whose hand-off exceeds the slow threshold", health.slow)
                writeGauge(sb, "cactor_cluster_shards_handover_oldest_ms", "Age (ms) of the oldest pending shard acquisition", health.oldestMs)
                writeGauge(sb, "cactor_cluster_shards_awaiting_lease", "Shards confirmed but awaiting a lease", health.awaitingLease)
            case None => ()
        }
        match (replicator) {
            case Some(r) =>
                let keys = Int64(r.keys().size)
                set("cactor_cluster_ddata_keys", keys)
                writeGauge(sb, "cactor_cluster_ddata_keys", "Replicated data keys known to this node", keys)
            case None => ()
        }
        sb.toString()
    }

    private func set(name: String, value: Int64): Unit {
        registry.gauge(name).setValue(Float64(value))
    }

    private func writeGauge(sb: StringBuilder, name: String, help: String, value: Int64): Unit {
        sb.append("# HELP ${name} ${help}\n")
        sb.append("# TYPE ${name} gauge\n")
        sb.append("${name} ${value}\n")
    }
}

/**
 * 按 MemberStatus 计数，索引固定为 Joining=0 / Up=1 / Leaving=2 / Exiting=3 / Down=4 / Removed=5。
 * 与 MemberStatus 的声明顺序一致；新增状态时需同步扩展（编译期 match 穷尽会提醒）。
 */
func memberCountsByState(members: Array<Member>): Array<Int64> {
    let counts = Array<Int64>(6, repeat: 0)
    for (m in members) {
        match (m.status) {
            case Joining => counts[0]++
            case Up => counts[1]++
            case Leaving => counts[2]++
            case Exiting => counts[3]++
            case Down => counts[4]++
            case Removed => counts[5]++
        }
    }
    counts
}

/** 把 downing 策略映射为稳定的数值编号，供 Prometheus gauge 使用（避免高基数 label） */func downingCode(d: DowningStrategy): Int64 {
    match (d) {
        case DowningStrategy.NoDowning => 0
        case DowningStrategy.AutoDownAfter(_) => 1
        case DowningStrategy.KeepMajority(_) => 2
        case DowningStrategy.KeepOldest(_) => 3
        case DowningStrategy.StaticQuorum(_, _) => 4
        case DowningStrategy.Custom(_) => 5
    }
}
