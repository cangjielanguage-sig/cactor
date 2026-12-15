/*
 * CActor Cluster.Ownership - 进程内 / 本地文件所有权目录（W06）
 *
 * 这两个实现补齐 OwnershipDirectory 的"非 TCP"档位：
 *   - MemoryOwnershipDirectory：进程内权威 epoch 表（测试与单进程组合）。epoch 严格递增、不回退；
 *     同一持有者重复 acquire 只续约不换代；他人持有且未过期时返回 None；过期后下一位拿到更大的一代。
 *     服务端撤销 revoke(resource) 让租约立即过期但保留 epoch，用于模拟"持有者停顿后被接管"。
 *   - FileOwnershipDirectory：把同一张表落到本地目录，跨实例（模拟进程重启）重开时 epoch 不回退。
 *
 * 为什么 Memory 不直接复用 foundation 的 InMemoryLeaseStore：后者的 tryAcquire 是 foundation 包内私有的，
 * cluster 层调不到；而目录需要的是"签发 epoch"而不是"租约心跳"，语义不同（同 holder 续约、撤销保留 epoch）。
 *
 * FileOwnershipDirectory 的保证边界（诚实说明）：
 *   - 进程内用 Mutex 串行，"读记录 → 比较 → 原子替换"不会在本进程内交错；
 *   - 它**不做跨进程互斥**：两个进程直接共享同一目录时，检查与写入之间存在竞态。跨进程协调请使用
 *     真实外部目录 DirectoryService（TCP，见 directory_service.cj / tcp_ownership_directory.cj）。
 *   - 文件布局：<dir>/<hex(resource)>/lease，内容 "<epoch> <hex(holder)> <expiresAt>"。
 */
package cactor_cluster.ownership

import std.sync.*
import std.time.*
import std.fs.*
import std.collection.*
import cactor_foundation.hashing.{toHex}
import cactor_persistence.{OwnershipGrant, wallClockMillis}

/** 一条授权记录：epoch（单调代）、持有者、到期墙钟毫秒 */
struct LeaseEntry {
    let epoch: Int64
    let holder: String
    let expiresAt: Int64

    init(epoch: Int64, holder: String, expiresAt: Int64) {
        this.epoch = epoch
        this.holder = holder
        this.expiresAt = expiresAt
    }
}

/**
 * 进程内权威 epoch 表。acquire / validate / release 都在同一把锁内完成，不会签发两个并存的活代。
 */
public class MemoryOwnershipDirectory <: OwnershipDirectory {
    private let mutex = Mutex()
    private let leases = HashMap<String, LeaseEntry>()

    public init() {}

    public func acquire(resource: String, holder: String, ttl: Duration): Option<OwnershipGrant> {
        synchronized(mutex) {
            let now = wallClockMillis()
            let ttlMs = ttl.toMilliseconds()
            match (leases.get(resource)) {
                case Some(l) where l.holder == holder =>
                    // 同一持有者续约：epoch 不变，只延长到期
                    leases[resource] = LeaseEntry(l.epoch, holder, now + ttlMs)
                    return Some(OwnershipGrant(resource, l.epoch, holder, ttlMs))
                case Some(l) where now < l.expiresAt =>
                    // 仍被他人有效持有：不签发新代
                    return None<OwnershipGrant>
                case _ => ()
            }
            // 新一代：epoch = 旧代 + 1（无旧记录从 1 开始），只增不回退
            let next = match (leases.get(resource)) {
                case Some(l) => l.epoch + 1
                case None => 1
            }
            leases[resource] = LeaseEntry(next, holder, now + ttlMs)
            Some(OwnershipGrant(resource, next, holder, ttlMs))
        }
    }

    public func validate(grant: OwnershipGrant): Bool {
        synchronized(mutex) {
            match (leases.get(grant.resource)) {
                case Some(l) where l.epoch == grant.epoch && l.holder == grant.holder && wallClockMillis() < l.expiresAt =>
                    true
                case _ => false
            }
        }
    }

    public func release(grant: OwnershipGrant): Unit {
        synchronized(mutex) {
            match (leases.get(grant.resource)) {
                case Some(l) where l.epoch == grant.epoch && l.holder == grant.holder =>
                    // 释放只让租约过期，保留 epoch：下一位持有者拿到更大的一代
                    leases[grant.resource] = LeaseEntry(l.epoch, l.holder, 0)
                case _ => ()
            }
        }
    }

    /** 服务端撤销：当前记录立即过期但保留 epoch（测试用它模拟停顿后被接管） */
    public func revoke(resource: String): Unit {
        synchronized(mutex) {
            match (leases.get(resource)) {
                case Some(l) => leases[resource] = LeaseEntry(l.epoch, l.holder, 0)
                case None => ()
            }
        }
    }
}

/**
 * 本地文件所有权目录：每资源一个 <dir>/<hex(resource)>/lease 文件，语义与 MemoryOwnershipDirectory 相同。
 * 跨实例重开时从文件读回 epoch，不回退。
 */
public class FileOwnershipDirectory <: OwnershipDirectory {
    private let dir: String
    private let mutex = Mutex()

    public init(dirPath: String) {
        this.dir = dirPath
        ensureDirectoryExists(dirPath)
    }

    private func leasePath(resource: String): String {
        "${dir}/${toHex(resource.toArray())}/lease"
    }

    private func readLease(resource: String): Option<DirectoryLease> {
        let path = leasePath(resource)
        if (!exists(path)) {
            return None<DirectoryLease>
        }
        DirectoryLease.decode(String.fromUtf8(File.readFrom(path)))
    }

    private func persistLease(resource: String, lease: DirectoryLease): Unit {
        let resourceDir = "${dir}/${toHex(resource.toArray())}"
        ensureDirectoryExists(resourceDir)
        writeFileAtomic("${resourceDir}/lease", lease.encode().toArray())
    }

    public func acquire(resource: String, holder: String, ttl: Duration): Option<OwnershipGrant> {
        synchronized(mutex) {
            let now = wallClockMillis()
            let ttlMs = ttl.toMilliseconds()
            let holderHex = toHex(holder.toArray())
            let existing = readLease(resource)
            match (existing) {
                case Some(l) where l.holder == holderHex =>
                    // 同一持有者续约：epoch 不变，只延长到期
                    persistLease(resource, DirectoryLease(l.epoch, holderHex, now + ttlMs))
                    return Some(OwnershipGrant(resource, l.epoch, holder, ttlMs))
                case Some(l) where now < l.expiresAt =>
                    return None<OwnershipGrant>
                case _ => ()
            }
            let next = match (existing) {
                case Some(l) => l.epoch + 1
                case None => 1
            }
            persistLease(resource, DirectoryLease(next, holderHex, now + ttlMs))
            Some(OwnershipGrant(resource, next, holder, ttlMs))
        }
    }

    public func validate(grant: OwnershipGrant): Bool {
        synchronized(mutex) {
            let holderHex = toHex(grant.holder.toArray())
            match (readLease(grant.resource)) {
                case Some(l) where l.epoch == grant.epoch && l.holder == holderHex && wallClockMillis() < l.expiresAt =>
                    true
                case _ => false
            }
        }
    }

    public func release(grant: OwnershipGrant): Unit {
        synchronized(mutex) {
            let holderHex = toHex(grant.holder.toArray())
            match (readLease(grant.resource)) {
                case Some(l) where l.epoch == grant.epoch && l.holder == holderHex =>
                    // 释放只让租约过期，保留 epoch
                    persistLease(grant.resource, DirectoryLease(l.epoch, l.holder, 0))
                case _ => ()
            }
        }
    }

    /** 服务端撤销：当前记录立即过期但保留 epoch（与内存实现同语义） */
    public func revoke(resource: String): Unit {
        synchronized(mutex) {
            match (readLease(resource)) {
                case Some(l) => persistLease(resource, DirectoryLease(l.epoch, l.holder, 0))
                case None => ()
            }
        }
    }
}
