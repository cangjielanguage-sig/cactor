/*
 * CActor Cluster.Ownership - 所有权目录（计划 §4.2 Ownership 契约 / §6.3 单写协议）
 *
 * 目录回答一个问题：某资源当前这一"代"（epoch）的写权在谁手里。
 *   - 授权（acquire）：签发 epoch（严格递增）+ holder + TTL；
 *   - 校验（validate）：授权是否仍是最新一代（旧持有者在接管后必须立刻失效）。
 *
 * 与写端的关系（诚实说明）：目录只保证"不会有两个活着的持有者"；提交安全还必须由写端的
 * fencing 完成——cactor_persistence.CommitStore 装入 (epoch, holder) 后，旧 epoch 的写入在
 * 写端被无条件拒绝。计划 §6.3 明确"跨系统先读租约再写数据存在竞态，禁止据此宣称单写"，
 * 所以目录与写端缺一不可。
 *
 * 本包提供三种实现：
 *   - DirectoryService：真实 TCP 目录服务（独立进程监听），可多副本；
 *   - TcpOwnershipDirectory：客户端，按多数派协议与多个副本交互（计划 §5 managed 行：
 *     "目录失去多数时禁止新授权"）；
 *   - LocalOwnershipDirectory：单副本（本地或共享目录部署），不要求多数派。
 */
package cactor_cluster.ownership

import std.sync.*
import std.time.*
import std.collection.*
import cactor_persistence.{OwnershipGrant}

/** 目录失去多数或不可达：拒绝新授权（不是被他人持有，是目录本身不能提供服务） */
public class DirectoryUnavailableException <: Exception {
    public init(message: String) {
        super(message)
    }
}

/** 所有权目录。同一个实现不应并发 acquire/release（见 Lease 契约），调用方保证串行 */
public interface OwnershipDirectory {
    /** 被他人持有时返回 None；目录失去多数/不可达时抛 DirectoryUnavailableException */
    func acquire(resource: String, holder: String, ttl: Duration): Option<OwnershipGrant>

    /** 授权是否仍有效（持有者仍持有且 epoch 仍是最新一代）；提交前的最后关口 */
    func validate(grant: OwnershipGrant): Bool

    /** 主动释放；未持有时无副作用 */
    func release(grant: OwnershipGrant): Unit
}

/** 目录副本的可达性判定：true = 该副本可用 */
public type DirectoryProbe = (Int64) -> Bool

/** 多数派目录：把可用性判定交给调用方注入的探针（测试注入故障，生产接健康探测） */
public class QuorumOwnershipDirectory <: OwnershipDirectory {
    private let primary: OwnershipDirectory
    private let witnesses: Array<OwnershipDirectory>
    private let probe: DirectoryProbe

    /** 副本索引约定：0 = 主副本，1..n = 证人副本 */
    public init(primary: OwnershipDirectory, witnesses: Array<OwnershipDirectory>) {
        this(primary, witnesses, probe: { _ => true })
    }

    public init(primary: OwnershipDirectory, witnesses: Array<OwnershipDirectory>, probe!: DirectoryProbe) {
        if (witnesses.isEmpty()) {
            throw IllegalArgumentException("多数派目录至少需要一个证人副本")
        }
        this.primary = primary
        this.witnesses = witnesses
        this.probe = probe
    }

    /** 副本总数（主 + 证人） */
    public func replicaCount(): Int64 {
        witnesses.size + 1
    }

    /** 可达副本数（含主） */
    public func reachableCount(): Int64 {
        var n: Int64 = 0
        if (probe(0)) { n++ }
        for (i in 0..witnesses.size) {
            if (probe(i + 1)) { n++ }
        }
        n
    }

    /** 需要的多数（副本总数的一半 + 1） */
    public func majorityNeeded(): Int64 {
        replicaCount() / 2 + 1
    }

    public func acquire(resource: String, holder: String, ttl: Duration): Option<OwnershipGrant> {
        // 失去多数时禁止新授权：宁可不可用，也不在可能已经选出新主的目录上再发一代
        let reachable = reachableCount()
        if (reachable < majorityNeeded()) {
            throw DirectoryUnavailableException(
                "目录失去多数（可达 ${reachable} < ${majorityNeeded()}），禁止新授权：${resource}")
        }
        primary.acquire(resource, holder, ttl)
    }

    public func validate(grant: OwnershipGrant): Bool {
        primary.validate(grant)
    }

    public func release(grant: OwnershipGrant): Unit {
        primary.release(grant)
    }
}

/**
 * 真实副本多数派目录：对每个证人副本做一次 PING 探测（PING 不改变授权状态），
 * 可达副本数不足多数时禁止新授权。计划 §5 managed 行："目录失去多数时禁止新授权；
 * 有效授权且写端能验证时才允许原持有者写。"
 */
public class ReplicaOwnershipDirectory <: OwnershipDirectory {
    private let primary: OwnershipDirectory
    private let witnesses: Array<TcpOwnershipDirectory>
    private let primaryProbe: () -> Bool

    public init(primary: TcpOwnershipDirectory, witnesses: Array<TcpOwnershipDirectory>) {
        this(primary, witnesses, primaryProbe: { => true })
    }

    /** primaryProbe 允许注入"主副本是否可用"的判定（测试用它模拟主副本故障） */
    public init(primary: TcpOwnershipDirectory, witnesses: Array<TcpOwnershipDirectory>,
        primaryProbe!: () -> Bool) {
        if (witnesses.isEmpty()) {
            throw IllegalArgumentException("多数派目录至少需要一个证人副本")
        }
        this.primary = primary
        this.witnesses = witnesses
        this.primaryProbe = primaryProbe
    }

    public func replicaCount(): Int64 {
        witnesses.size + 1
    }

    public func reachableCount(): Int64 {
        var n: Int64 = 0
        if (primaryProbe()) { n++ }
        for (w in witnesses) {
            if (w.ping().reachable) { n++ }
        }
        n
    }

    public func majorityNeeded(): Int64 {
        replicaCount() / 2 + 1
    }

    public func acquire(resource: String, holder: String, ttl: Duration): Option<OwnershipGrant> {
        let reachable = reachableCount()
        if (reachable < majorityNeeded()) {
            throw DirectoryUnavailableException(
                "目录失去多数（可达 ${reachable} < ${majorityNeeded()}），禁止新授权：${resource}")
        }
        primary.acquire(resource, holder, ttl)
    }

    public func validate(grant: OwnershipGrant): Bool {
        primary.validate(grant)
    }

    public func release(grant: OwnershipGrant): Unit {
        primary.release(grant)
    }
}
