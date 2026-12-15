/*
 * CActor Cluster.Partition - 联合迁移状态机（W11，计划 §6.3 多写 CRDT）
 *
 * 计划原文："迁移经历新副本追平、联合传播、确认切换、旧副本只读及回收。"
 *
 * 本实现把这套流程落成**显式状态机**，每个状态有明确的进入条件与允许的操作，
 * 不允许跳步（例如没追平就切换会让新副本丢数据）：
 *
 *   Stable(old)                       稳定态，读写走旧副本集
 *     → CatchingUp                    新副本从旧副本集拉取该桶的状态
 *     → JointPropagation              联合传播：写同时落到旧集与新集
 *     → ConfirmSwitch                 用摘要比对确认新副本已追平
 *     → Switched(new, epoch+1)        确认切换：读写改走新副本集（epoch 推进）
 *     → OldReadOnly(old)              旧副本只读：仍可服务读，拒绝写
 *     → Reclaimed(old)                回收：旧副本退出副本集
 *
 * 关键不变量：
 *   - **切换前必须确认追平**：摘要不一致时拒绝切换（`MigrationException`）；
 *   - **epoch 只在切换时 +1**：迁移过程中读写始终针对"该代固定的目标集"
 *     （联合传播阶段针对的是旧集 ∪ 新集，但 epoch 不动，避免读写打散）；
 *   - **旧副本只读期间拒绝写**：写请求返回明确错误，不静默丢弃。
 *
 * 诚实说明：这是**副本集切换的状态机**，不含共识算法；确认追平依赖上层提供的摘要，
 * 真正的数据复制由 ddata 的 Replicator 完成。
 */
package cactor_cluster.partition

import std.collection.*
import std.sync.*
import std.time.*

/** 迁移失败 */
public class MigrationException <: Exception {
    public init(message: String) {
        super(message)
    }
}

/** 迁移状态 */
public enum MigrationState <: ToString & Equatable<MigrationState> {
    /** 稳定态：没有迁移在进行 */
    | Stable
    /** 新副本正在追平 */
    | CatchingUp
    /** 联合传播：写同时落到旧集与新集 */
    | JointPropagation
    /** 等待切换确认 */
    | ConfirmSwitch
    /** 已切换到新副本集 */
    | Switched
    /** 旧副本只读 */
    | OldReadOnly
    /** 旧副本已回收 */
    | Reclaimed

    public func toString(): String {
        match (this) {
            case Stable => "stable"
            case CatchingUp => "catching-up"
            case JointPropagation => "joint-propagation"
            case ConfirmSwitch => "confirm-switch"
            case Switched => "switched"
            case OldReadOnly => "old-read-only"
            case Reclaimed => "reclaimed"
        }
    }

    public operator func ==(other: MigrationState): Bool {
        toString() == other.toString()
    }

    public operator func !=(other: MigrationState): Bool {
        !(this == other)
    }
}

/** 一次迁移的上下文 */
public class MigrationContext {
    public let bucket: BucketKey
    /** 旧副本集（迁移前） */
    public let oldSet: ReplicaSet
    /** 新副本集（迁移后） */
    public let newSet: ReplicaSet
    /** 迁移原因 */
    public let reason: String

    public init(bucket: BucketKey, oldSet: ReplicaSet, newSet: ReplicaSet, reason: String) {
        this.bucket = bucket
        this.oldSet = oldSet
        this.newSet = newSet
        this.reason = reason
    }
}

/** 写请求在联合传播阶段的落点 */
public class WriteTargets {
    /** 要写入的节点（旧集 ∪ 新集，去重） */
    public let nodes: Array<String>
    /** 是否处于联合传播（写要落两处） */
    public let joint: Bool

    public init(nodes: Array<String>, joint: Bool) {
        this.nodes = nodes
        this.joint = joint
    }

    public func toString(): String {
        "WriteTargets(joint=${joint} [${nodes.size}])"
    }
}

/**
 * 联合迁移协调器：一个桶一个实例。
 *
 * 典型用法：
 * ```
 * let mig = JointMigration(bucket, oldSet, newSet, "加节点")
 * mig.begin()
 * mig.reportCatchingUp()             // 新副本开始拉取
 * mig.enterJointPropagation()        // 写开始落两处
 * mig.confirmSwitch(localDigest, remoteDigest)   // 摘要一致才允许切换
 * mig.enterOldReadOnly()             // 旧副本转只读
 * mig.reclaim()                      // 回收旧副本
 * ```
 */
public class JointMigration {
    private let mutex = Mutex()
    private var stateValue: MigrationState = MigrationState.Stable
    private let context: MigrationContext
    private var switchConfirmed: Bool = false

    public init(context: MigrationContext) {
        this.context = context
    }

    public func contextValue(): MigrationContext {
        context
    }

    public func state(): MigrationState {
        synchronized(mutex) { stateValue }
    }

    public func bucket(): BucketKey {
        context.bucket
    }

    /** 当前生效的副本集（稳定态与联合传播都是旧集；切换后是新集） */
    public func activeSet(): ReplicaSet {
        synchronized(mutex) {
            match (stateValue) {
                case MigrationState.Switched => context.newSet
                case MigrationState.OldReadOnly => context.newSet
                case MigrationState.Reclaimed => context.newSet
                case _ => context.oldSet
            }
        }
    }

    /** 当前生效副本集的代数（只有切换会推进） */
    public func activeEpoch(): Int64 {
        activeSet().epoch
    }

    /** 写请求应该落到哪些节点 */
    public func writeTargets(): WriteTargets {
        synchronized(mutex) {
            match (stateValue) {
                case MigrationState.JointPropagation =>
                    // 联合传播：旧集 ∪ 新集
                    let nodes = ArrayList<String>()
                    for (t in context.oldSet.targets) {
                        if (!nodes.contains(t.node)) {
                            nodes.add(t.node)
                        }
                    }
                    for (t in context.newSet.targets) {
                        if (!nodes.contains(t.node)) {
                            nodes.add(t.node)
                        }
                    }
                    WriteTargets(nodes.toArray(), true)
                case MigrationState.Switched => WriteTargets(nodeList(context.newSet), false)
                case MigrationState.OldReadOnly => WriteTargets(nodeList(context.newSet), false)
                case MigrationState.Reclaimed => WriteTargets(nodeList(context.newSet), false)
                case _ => WriteTargets(nodeList(context.oldSet), false)
            }
        }
    }

    /** 读请求应该落到哪些节点（旧副本只读阶段仍可服务读） */
    public func readTargets(): Array<String> {
        synchronized(mutex) {
            match (stateValue) {
                case MigrationState.OldReadOnly =>
                    // 旧副本只读：读可以走旧集（减少对新副本的压力），也可以走新集
                    let nodes = ArrayList<String>()
                    for (t in context.newSet.targets) {
                        nodes.add(t.node)
                    }
                    for (t in context.oldSet.targets) {
                        if (!nodes.contains(t.node)) {
                            nodes.add(t.node)
                        }
                    }
                    nodes.toArray()
                case MigrationState.Switched => nodeList(context.newSet)
                case MigrationState.Reclaimed => nodeList(context.newSet)
                case _ => nodeList(context.oldSet)
            }
        }
    }

    /** 旧副本是否应当拒绝写 */
    public func oldReplicasReadOnly(): Bool {
        synchronized(mutex) { stateValue == MigrationState.OldReadOnly }
    }

    /** 是否处于联合传播 */
    public func isJoint(): Bool {
        synchronized(mutex) { stateValue == MigrationState.JointPropagation }
    }

    /** 开始迁移（Stable → CatchingUp） */
    public func begin(): Unit {
        synchronized(mutex) {
            if (stateValue != MigrationState.Stable) {
                throw MigrationException("桶 ${context.bucket.toString()} 已在迁移中（${stateValue.toString()}）")
            }
            if (context.newSet.epoch <= context.oldSet.epoch) {
                throw MigrationException("新副本集代数必须大于旧代：${context.newSet.epoch} <= ${context.oldSet.epoch}")
            }
            stateValue = MigrationState.CatchingUp
        }
    }

    /** 报告新副本已追平（进入联合传播） */
    public func reportCatchingUp(): Unit {
        synchronized(mutex) {
            if (stateValue != MigrationState.CatchingUp) {
                throw MigrationException("只有追平阶段可以进入联合传播，当前 ${stateValue.toString()}")
            }
            stateValue = MigrationState.JointPropagation
        }
    }

    /**
     * 确认切换：**摘要必须一致**才允许切换，否则拒绝（防止新副本丢数据）。
     * 摘要一致后进入 Switched，epoch 推进到新代。
     */
    public func confirmSwitch(localDigest: BucketDigest, remoteDigest: BucketDigest): Unit {
        synchronized(mutex) {
            if (stateValue != MigrationState.JointPropagation &&
                stateValue != MigrationState.ConfirmSwitch) {
                throw MigrationException("只有联合传播阶段可以确认切换，当前 ${stateValue.toString()}")
            }
            if (!localDigest.sameContent(remoteDigest)) {
                throw MigrationException(
                    "摘要不一致，拒绝切换：本地 ${localDigest.contentDigest} vs 对方 ${remoteDigest.contentDigest}")
            }
            stateValue = MigrationState.ConfirmSwitch
            switchConfirmed = true
            stateValue = MigrationState.Switched
        }
    }

    /** 旧副本转只读（Switched → OldReadOnly） */
    public func enterOldReadOnly(): Unit {
        synchronized(mutex) {
            if (stateValue != MigrationState.Switched) {
                throw MigrationException("只有切换完成后旧副本才能转只读，当前 ${stateValue.toString()}")
            }
            stateValue = MigrationState.OldReadOnly
        }
    }

    /** 回收旧副本（OldReadOnly → Reclaimed） */
    public func reclaim(): Unit {
        synchronized(mutex) {
            if (stateValue != MigrationState.OldReadOnly) {
                throw MigrationException("只有旧副本只读阶段才能回收，当前 ${stateValue.toString()}")
            }
            stateValue = MigrationState.Reclaimed
        }
    }

    /** 中止迁移：回到稳定态（旧集继续服务） */
    public func abort(): Unit {
        synchronized(mutex) {
            switchConfirmed = false
            stateValue = MigrationState.Stable
        }
    }

    /** 迁移是否已完成（含回收） */
    public func isComplete(): Bool {
        synchronized(mutex) { stateValue == MigrationState.Reclaimed }
    }

    /** 切换是否已确认 */
    public func isSwitchConfirmed(): Bool {
        synchronized(mutex) { switchConfirmed }
    }

    private func nodeList(set: ReplicaSet): Array<String> {
        let out = ArrayList<String>()
        for (t in set.targets) {
            out.add(t.node)
        }
        out.toArray()
    }
}
