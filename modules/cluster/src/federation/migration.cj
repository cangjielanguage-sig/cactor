/*
 * CActor Cluster.Federation - 按域迁移（W12，计划 §6.3 单写分片 / §12.3 数据迁移）
 *
 * 计划原文：
 *   - "跨域扩容仅迁移选中的分区。"
 *   - "冻结旧宿主的新请求，持久化交接点和待发送记录。授权服务以 CAS 推进代数；
 *     新宿主先在写入端安装更高 fencing token，再恢复快照及日志，确认完成后发布路由。
 *     旧授权过期或无法证明有效时立即停写。"
 *
 * 本实现把"按域迁移"落成显式状态机（对齐 §6.3 的 `Active → Draining → Checkpoint →
 * Granted → Restoring → Active`）：
 *
 *   Stable(old)          旧域正常服务
 *     → Freezing         冻结旧域的新请求（旧域对被冻结的分区返回 Moved）
 *     → Checkpointing   旧域持久化交接点
 *     → Granted(new)    授权推进代数：新域拿到更高 epoch
 *     → Restoring       新域恢复快照与日志
 *     → Switched        确认完成，发布路由（读写真走新域）
 *     → DrainingOld     排空旧域
 *     → Complete        旧域回收
 *
 * 关键不变量：
 *   - **代数只增不减**：新 epoch 必须 > 旧 epoch，否则拒绝；
 *   - **切换前必须确认新域已恢复**（`confirmRestored`），否则拒绝切换；
 *   - 冻结后旧域**不再服务**被迁移的分区（返回 Moved），但**旧域的其它分区不受影响**。
 *
 * 诚实说明：这是**迁移编排层**，真实的数据快照/恢复由持久化层负责；
 * 本层只推进代数、编排状态并保证不越权切换。
 */
package cactor_cluster.federation

import std.collection.*
import std.sync.*
import std.time.*
import cactor_foundation.network.{NetworkAddress}

/** 域迁移失败 */
public class FederationMigrationException <: Exception {
    public init(message: String) {
        super(message)
    }
}

/** 按域迁移的状态 */
public enum DomainMigrationState <: ToString & Equatable<DomainMigrationState> {
    /** 稳定态：旧域正常服务 */
    | Stable
    /** 冻结旧域的新请求 */
    | Freezing
    /** 旧域持久化交接点 */
    | Checkpointing
    /** 已授权新域（代数已推进） */
    | Granted
    /** 新域恢复快照与日志 */
    | Restoring
    /** 已切换（读写真走新域） */
    | Switched
    /** 排空旧域 */
    | DrainingOld
    /** 完成 */
    | Complete

    public func toString(): String {
        match (this) {
            case Stable => "stable"
            case Freezing => "freezing"
            case Checkpointing => "checkpointing"
            case Granted => "granted"
            case Restoring => "restoring"
            case Switched => "switched"
            case DrainingOld => "draining-old"
            case Complete => "complete"
        }
    }

    public operator func ==(other: DomainMigrationState): Bool {
        toString() == other.toString()
    }

    public operator func !=(other: DomainMigrationState): Bool {
        !(this == other)
    }
}

/** 迁移涉及的范围与两代 */
public class DomainMigrationContext {
    public let fromDomain: DomainId
    public let toDomain: DomainId
    /** 迁移的分区范围（只迁移选中的分区） */
    public let range: PartitionRange
    /** 旧代数 */
    public let oldEpoch: Int64
    /** 新代数（必须 > oldEpoch） */
    public let newEpoch: Int64
    public let reason: String

    public init(fromDomain: DomainId, toDomain: DomainId, range: PartitionRange, oldEpoch: Int64, newEpoch: Int64,
        reason: String) {
        if (newEpoch <= oldEpoch) {
            throw IllegalArgumentException("新代数必须大于旧代数：${newEpoch} <= ${oldEpoch}")
        }
        this.fromDomain = fromDomain
        this.toDomain = toDomain
        this.range = range
        this.oldEpoch = oldEpoch
        this.newEpoch = newEpoch
        this.reason = reason
    }

    public func toString(): String {
        "DomainMigration(${fromDomain.value}→${toDomain.value} ${range} e${oldEpoch}→e${newEpoch})"
    }
}

/**
 * 按域迁移协调器：一个分区范围一个实例。
 */
public class DomainMigration {
    private let mutex = Mutex()
    private var stateValue: DomainMigrationState = DomainMigrationState.Stable
    private let context: DomainMigrationContext
    private var restoredConfirmed: Bool = false
    private let checkpointCounter = AtomicInt64(0)

    public init(context: DomainMigrationContext) {
        this.context = context
    }

    public func contextValue(): DomainMigrationContext {
        context
    }

    public func state(): DomainMigrationState {
        synchronized(mutex) { stateValue }
    }

    public func checkpointCount(): Int64 {
        checkpointCounter.load()
    }

    /** 迁移是否完成 */
    public func isComplete(): Bool {
        synchronized(mutex) { stateValue == DomainMigrationState.Complete }
    }

    /** 新域是否已确认恢复 */
    public func isRestored(): Bool {
        synchronized(mutex) { restoredConfirmed }
    }

    /** 当前生效的域（切换前是旧域，切换后是新域） */
    public func activeDomain(): DomainId {
        synchronized(mutex) {
            match (stateValue) {
                case DomainMigrationState.Switched => context.toDomain
                case DomainMigrationState.DrainingOld => context.toDomain
                case DomainMigrationState.Complete => context.toDomain
                case _ => context.fromDomain
            }
        }
    }

    /** 当前生效的代数（切换后才是新代） */
    public func activeEpoch(): Int64 {
        synchronized(mutex) {
            match (stateValue) {
                case DomainMigrationState.Switched => context.newEpoch
                case DomainMigrationState.DrainingOld => context.newEpoch
                case DomainMigrationState.Complete => context.newEpoch
                case _ => context.oldEpoch
            }
        }
    }

    /**
     * 旧域是否应该对被冻结的分区返回 Moved。
     *
     * 冻结开始后旧域对该范围内的请求一律 Moved（指向新域与新代数）；
     * **旧域的其它分区不受影响**（仍正常服务）。
     */
    public func shouldRedirect(partition: Int64): Bool {
        synchronized(mutex) {
            match (stateValue) {
                case DomainMigrationState.Freezing => context.range.contains(partition)
                case DomainMigrationState.Checkpointing => context.range.contains(partition)
                case DomainMigrationState.Granted => context.range.contains(partition)
                case DomainMigrationState.Restoring => context.range.contains(partition)
                case DomainMigrationState.Switched => context.range.contains(partition)
                case DomainMigrationState.DrainingOld => context.range.contains(partition)
                case DomainMigrationState.Complete => context.range.contains(partition)
                case DomainMigrationState.Stable => false
            }
        }
    }

    /** 冻结旧域的新请求（Stable → Freezing） */
    public func freeze(): Unit {
        synchronized(mutex) {
            if (stateValue != DomainMigrationState.Stable) {
                throw FederationMigrationException("只有稳定态可以冻结，当前 ${stateValue.toString()}")
            }
            stateValue = DomainMigrationState.Freezing
        }
    }

    /** 旧域持久化交接点（Freezing → Checkpointing） */
    public func checkpoint(): Unit {
        synchronized(mutex) {
            if (stateValue != DomainMigrationState.Freezing) {
                throw FederationMigrationException("只有冻结态可以记录交接点，当前 ${stateValue.toString()}")
            }
            checkpointCounter.fetchAdd(1)
            stateValue = DomainMigrationState.Checkpointing
        }
    }

    /** 授权新域：代数推进（Checkpointing → Granted） */
    public func grant(): Unit {
        synchronized(mutex) {
            if (stateValue != DomainMigrationState.Checkpointing) {
                throw FederationMigrationException("只有交接点已记录才能授权，当前 ${stateValue.toString()}")
            }
            stateValue = DomainMigrationState.Granted
        }
    }

    /** 新域开始恢复（Granted → Restoring） */
    public func beginRestore(): Unit {
        synchronized(mutex) {
            if (stateValue != DomainMigrationState.Granted) {
                throw FederationMigrationException("只有已授权才能恢复，当前 ${stateValue.toString()}")
            }
            stateValue = DomainMigrationState.Restoring
        }
    }

    /** 新域确认恢复完成（Restoring → Switched） */
    public func confirmRestored(): Unit {
        synchronized(mutex) {
            if (stateValue != DomainMigrationState.Restoring) {
                throw FederationMigrationException("只有恢复中才能确认恢复，当前 ${stateValue.toString()}")
            }
            restoredConfirmed = true
            stateValue = DomainMigrationState.Switched
        }
    }

    /** 排空旧域（Switched → DrainingOld） */
    public func drainOld(): Unit {
        synchronized(mutex) {
            if (stateValue != DomainMigrationState.Switched) {
                throw FederationMigrationException("只有切换完成后才能排空旧域，当前 ${stateValue.toString()}")
            }
            stateValue = DomainMigrationState.DrainingOld
        }
    }

    /** 完成（回收旧域）（DrainingOld → Complete） */
    public func complete(): Unit {
        synchronized(mutex) {
            if (stateValue != DomainMigrationState.DrainingOld) {
                throw FederationMigrationException("只有排空后才能完成，当前 ${stateValue.toString()}")
            }
            stateValue = DomainMigrationState.Complete
        }
    }

    /** 中止迁移：回到稳定态（旧域继续服务） */
    public func abort(): Unit {
        synchronized(mutex) {
            restoredConfirmed = false
            stateValue = DomainMigrationState.Stable
        }
    }
}

/**
 * 迁移协调器：把状态机与**区域目录**接起来。
 *
 * 状态机本身只推进状态；真正让"路由改到新域"的是在 `Switched` 之后调用
 * `directory.applyMigration(...)`——目录据此重写分区归属并把旧域标记为 Moved。
 * 若目录拒绝（managed 失去多数派、代数没推进、旧域未登记），**中止**并回到稳定态，
 * 绝不出现"状态机说已切换、目录还指向旧域"的撕裂。
 */
public class DomainMigrationCoordinator {
    private let directory: FederationDirectory
    private let migration: DomainMigration
    private let gateway: NetworkAddress
    private let validUntil: Int64

    public init(directory: FederationDirectory, context: DomainMigrationContext, gateway: NetworkAddress,
        validUntil: Int64) {
        this.directory = directory
        this.migration = DomainMigration(context)
        this.gateway = gateway
        this.validUntil = validUntil
    }

    /** 底层状态机（用于观测阶段与计数） */
    public func stateMachine(): DomainMigration {
        migration
    }

    /**
     * 走完全部迁移阶段并在切换时更新目录。
     *
     * @return true 表示迁移完成且目录已改指新域；false 表示目录拒绝，已中止回稳定态
     */
    public func migrate(): Bool {
        migration.freeze()
        migration.checkpoint()
        migration.grant()
        migration.beginRestore()
        migration.confirmRestored()
        let ctx = migration.contextValue()
        let applied = directory.applyMigration(ctx.fromDomain, ctx.toDomain, ctx.range, ctx.newEpoch,
            validUntil, gateway: Some(gateway))
        if (!applied) {
            // 目录没有接受切换：状态机退回稳定态，旧域继续服务
            migration.abort()
            return false
        }
        migration.drainOld()
        migration.complete()
        true
    }
}
