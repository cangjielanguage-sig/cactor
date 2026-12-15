/*
 * CActor Persistence - 事务提交端（W06，计划 §4.2 CommitStore 契约 / §6.3 单写协议）
 *
 * 角色划分（为什么写端要自己记一份写权，而不是每次问目录）：
 *   - 目录（cactor_cluster.ownership 的 OwnershipDirectory）回答"谁应该现在拥有这个资源"：
 *     多数派仲裁、签发严格递增的 epoch、防止两个活着的持有者并存。
 *   - 写端（本文件的 CommitStore）回答"现在这一代的写入是否被允许"：写端自己保存
 *     (epoch, holder, 到期时刻) 的权威租约表，并在**同一临界区内**完成
 *     "校验 epoch/持有者/到期 → 校验修订号 → 追加效果 + 去重键 + 发件箱"。
 *     计划 §6.3 明确：跨系统"先读租约再写数据"存在竞态，禁止据此宣称单写；
 *     允许的替代是"写端自身的权威租约表"。本文件就是这张表。
 *   - 两者缺一不可：目录保证不会有两个活着的持有者；写端保证旧代（epoch 更小或已过期）
 *     的写入即使绕过目录也进不来（fencing）。
 *
 * 协议的次序（计划 §6.3"新宿主先在写入端安装更高 fencing token"）：
 *   1. 目录签发 grant（epoch 严格递增、holder、TTL）；
 *   2. 持有者把 grant 安装到写端：installOwnership(grant)。
 *      写端记录 (epoch, holder, expiresAt)；安装更大的 epoch 覆盖旧的，
 *      安装更小的 epoch 直接拒绝（旧持有者不能靠重装复活）。
 *   3. 持有者提交：commit(grant, request)。写端在写临界区内检查
 *      "grant.epoch == 已安装 epoch 且 holder 相同 且 未过期"，
 *      再检查 expectedRevision，最后追加效果。旧持有者的迟到写入在这里被拒，
 *      效果不落盘、修订号不推进——即计划要求的"旧代提交为零"。
 *
 * 事务边界（诚实说明）：文件后端没有跨文件 ACID；租约表与提交日志在同一把跨进程文件锁内
 * 更新，"租约 + 修订号 + 效果 + 去重键 + 发件箱"因此是一个临界区；
 * 单记录布局（journal 一条记录 = 一次提交）保证"追加成功即提交"。
 */
package cactor_persistence

import std.fs.*
import std.sync.*
import std.collection.*
import std.time.*
import cactor_foundation.hashing.{toHex, sha256}

/**
 * 一次写权授权：目录签发，持有者带到写端安装并随提交携带。
 * epoch 是目录签发的单调代数，同时也是写端使用的 fencing token。
 */
public class OwnershipGrant {
    public let resource: String
    /** 目录签发的代数；跨持有者严格递增，写端据此拒绝旧代写入 */
    public let epoch: Int64
    public let holder: String
    public let ttlMillis: Int64

    public init(resource: String, epoch: Int64, holder: String, ttlMillis: Int64) {
        this.resource = resource
        this.epoch = epoch
        this.holder = holder
        this.ttlMillis = ttlMillis
    }

    public func toString(): String {
        "Grant(${resource} epoch=${epoch} holder=${holder})"
    }
}

/** 提交回执：同一 operationId 的重复提交返回相同回执 */
public class CommitReceipt {
    public let operationId: String
    public let epoch: Int64
    /** 提交后的修订号（事件条数后的最高序号，或状态 revision） */
    public let revision: Int64

    public init(operationId: String, epoch: Int64, revision: Int64) {
        super()
        this.operationId = operationId
        this.epoch = epoch
        this.revision = revision
    }

    public func toString(): String {
        "Receipt(${operationId} epoch=${epoch} rev=${revision})"
    }
}

/**
 * 一条已提交记录（只读视图，按修订号顺序重放用）。
 * 与内部 CommitRecord 不同：这是不可变快照，不含内部摘要，可安全暴露给上层。
 */
public class CommittedEntry {
    public let resource: String
    public let operationId: String
    public let epoch: Int64
    public let revision: Int64
    public let effects: Array<CommitEffect>
    public let inboxKey: Option<String>
    public let outbox: Array<CommitEffect>

    public init(resource: String, operationId: String, epoch: Int64, revision: Int64,
        effects: Array<CommitEffect>, inboxKey: Option<String>, outbox: Array<CommitEffect>) {
        this.resource = resource
        this.operationId = operationId
        this.epoch = epoch
        this.revision = revision
        this.effects = effects
        this.inboxKey = inboxKey
        this.outbox = outbox
    }

    public func toString(): String {
        "CommittedEntry(${operationId} e=${epoch} rev=${revision} effects=${effects.size})"
    }
}

/** 修订号冲突（expectedRevision 不符） */
public class CommitConflictException <: PersistenceException {
    public init(message: String) {
        super(message)
    }
}

/** 同一 operationId 已提交但内容不同：不是重复投递，是新的写请求 */
public class CommitDuplicateException <: PersistenceException {
    public init(operationId: String) {
        super("操作 ${operationId} 已用不同内容提交过：重复键冲突，须换 operationId 或对账")
    }
}

/** 一条待提交的业务效果；文本载荷，编码由调用方决定 */
public struct CommitEffect {
    public let key: String
    public let payload: String

    public init(key: String, payload: String) {
        this.key = key
        this.payload = payload
    }
}

/** 提交请求（计划 §4.2 契约的参数形状） */
public class CommitRequest {
    public let operationId: String
    public let expectedRevision: Int64
    public let effects: Array<CommitEffect>
    /** 收件箱去重键：处理器效果的去重键（committed 级，W05 幂等收件箱的持久化兜底） */
    public let inboxKey: Option<String>
    /** 发件箱条目：提交成功后待投递的外部效果 */
    public let outbox: Array<CommitEffect>

    public init(operationId: String, expectedRevision: Int64, effects: Array<CommitEffect>,
        inboxKey!: Option<String> = None<String>, outbox!: Array<CommitEffect> = Array<CommitEffect>()) {
        super()
        this.operationId = operationId
        this.expectedRevision = expectedRevision
        this.effects = effects
        this.inboxKey = inboxKey
        this.outbox = outbox
    }
}

/**
 * 事务提交端：写权的安装与提交都在同一临界区完成，commit 是唯一写入口。
 */
public interface CommitStore {
    /**
     * 安装写权：把 grant 记录为该资源当前唯一有效的写权（epoch 更大才覆盖）。
     * 安装更小的 epoch 视为旧持有者复活，抛 StaleFencingTokenException。
     */
    func installOwnership(grant: OwnershipGrant): Unit

    /** 提交：写权校验 + 修订号校验 + 效果/去重键/发件箱落地，全部在同一临界区 */
    func commit(grant: OwnershipGrant, request: CommitRequest): CommitReceipt

    /** 该资源当前已安装的写权（诊断用） */
    func currentOwnership(resource: String): Option<OwnershipGrant>

    /** 发件箱中尚未确认投递的条目（按 operationId）；确认后不再出现 */
    func pendingOutbox(): Array<(String, CommitEffect)>

    /**
     * 确认发件箱条目已投递（投递本身由上层负责；这里只做进程内记账）。
     * 诚实说明：确认状态**不持久化**——重启后 journal 里的发件箱条目会重新出现。这是有意的
     * 至少一次（at-least-once）投递语义：投递方对重复负责（按 operationId 幂等），提交端不冒充
     * "确认即持久"。需要恰好一次的外部效果应走 committed 级幂等键或外部对账。
     */
    func acknowledgeOutbox(operationId: String): Unit

    /** 查询某操作是否已提交（UnknownOutcome 的查询口） */
    func receiptOf(operationId: String): Option<CommitReceipt>

    /**
     * 某资源已提交记录的有序视图（按修订号升序，同修订号内按提交顺序）。
     * 供上层从提交日志重建领域状态（事件重放 / 恢复）：只返回已落盘/已提交的记录，
     * 不含台账元数据；对同一资源重放结果与提交顺序一致。
     */
    func committedHistory(resource: String): Array<CommittedEntry>
}

// ---- 提交记录编码：resource、operationId、epoch、revision、effects、inboxKey、outbox、内容摘要 ----

struct CommitRecord {
    let resource: String
    let operationId: String
    let epoch: Int64
    let revision: Int64
    let effects: Array<CommitEffect>
    let inboxKey: Option<String>
    let outbox: Array<CommitEffect>
    let digest: String

    init(resource: String, operationId: String, epoch: Int64, revision: Int64, effects: Array<CommitEffect>,
        inboxKey: Option<String>, outbox: Array<CommitEffect>, digest: String) {
        this.resource = resource
        this.operationId = operationId
        this.epoch = epoch
        this.revision = revision
        this.effects = effects
        this.inboxKey = inboxKey
        this.outbox = outbox
        this.digest = digest
    }

    func encode(): Array<UInt8> {
        let w = RecordWriter()
        w.putString(resource).putString(operationId).putInt64(epoch).putInt64(revision)
        w.putInt64(effects.size)
        for (e in effects) {
            w.putString(e.key).putString(e.payload)
        }
        match (inboxKey) {
            case Some(k) => w.putString(k)
            case None => w.putString("")
        }
        w.putInt64(outbox.size)
        for (e in outbox) {
            w.putString(e.key).putString(e.payload)
        }
        w.putString(digest)
        w.toRecord()
    }

    static func decode(payload: Array<UInt8>): CommitRecord {
        let r = RecordReader(payload)
        let resource = r.getString()
        let op = r.getString()
        let epoch = r.getInt64()
        let rev = r.getInt64()
        let n = r.getInt64()
        let effects = ArrayList<CommitEffect>()
        for (_ in 0..n) {
            effects.add(CommitEffect(r.getString(), r.getString()))
        }
        let inbox = r.getString()
        let m = r.getInt64()
        let outbox = ArrayList<CommitEffect>()
        for (_ in 0..m) {
            outbox.add(CommitEffect(r.getString(), r.getString()))
        }
        let digest = r.getString()
        CommitRecord(resource, op, epoch, rev, effects.toArray(),
            if (inbox.isEmpty()) { None<String> } else { Some(inbox) },
            outbox.toArray(), digest)
    }
}

/** 请求内容的摘要（重复键比较用；不含 operationId 自身） */
func commitDigest(request: CommitRequest): String {
    let w = RecordWriter()
    w.putInt64(request.expectedRevision)
    w.putInt64(request.effects.size)
    for (e in request.effects) {
        w.putString(e.key).putString(e.payload)
    }
    match (request.inboxKey) {
        case Some(k) => w.putString(k)
        case None => w.putString("")
    }
    w.putInt64(request.outbox.size)
    for (e in request.outbox) {
        w.putString(e.key).putString(e.payload)
    }
    toHex(sha256(w.payload()))
}

/** 写端权威租约表的一条记录：fencing epoch、持有者、到期墙钟毫秒 */
struct InstalledOwnership {
    let epoch: Int64
    let holder: String
    let expiresAt: Int64

    init(epoch: Int64, holder: String, expiresAt: Int64) {
        this.epoch = epoch
        this.holder = holder
        this.expiresAt = expiresAt
    }

    func encode(): Array<UInt8> {
        RecordWriter().putInt64(epoch).putString(holder).putInt64(expiresAt).toRecord()
    }

    static func decode(payload: Array<UInt8>): InstalledOwnership {
        let r = RecordReader(payload)
        InstalledOwnership(r.getInt64(), r.getString(), r.getInt64())
    }
}

/**
 * 文件事务提交端。布局（单资源目录）：
 *   <base>/<hex(resource)>/ownership     写端权威租约表条目（epoch、holder、到期）
 *   <base>/<hex(resource)>/commits.journal  追加日志：一条记录 = 一次提交（追加成功即提交）
 *
 * 临界区：跨进程文件锁（同 FileDurableStateStore 手法）内完成
 * "安装/校验写权 → 校验 revision → 查重复键 → 追加 journal"。
 * 安装与提交互斥到同一把锁，因此不会有两位持有者装上同一代，也不会有旧代写入插在新代之后。
 *
 * revision 语义：effects 追加在 journal 上，revision = 已有最高 revision + 本批条数；
 * expectedRevision 必须等于当前最高 revision（0 = 空资源）。修订号持久在 journal 记录里，
 * 重启后从日志恢复。
 */
public class FileCommitStore <: CommitStore {
    private let base: String
    private let mutex = Mutex()
    // operationId -> (回执, 摘要)：重复提交比较内容
    private let receipts = HashMap<String, (CommitReceipt, String)>()
    // 收件箱键 -> operationId：committed 级幂等的持久去重
    private let inboxKeys = HashMap<String, String>()
    // 发件箱待确认：operationId -> 条目列表
    private let outboxPending = HashMap<String, Array<CommitEffect>>()
    // 资源 -> 当前修订号
    private let revisions = HashMap<String, Int64>()
    // 已加载的资源（journal 读一次即可，重启后恢复）
    private let loaded = HashSet<String>()

    public init(basePath: String) {
        this.base = basePath
        ensureDirectory(basePath)
    }

    private func resourceDir(resource: String): String {
        "${base}/${safeFileName(resource)}"
    }

    private func journalPath(resource: String): String {
        "${resourceDir(resource)}/commits.journal"
    }

    private func ownershipPath(resource: String): String {
        "${resourceDir(resource)}/ownership"
    }

    private func lockPath(resource: String): String {
        "${resourceDir(resource)}/store.lock"
    }

    /** 读全部提交记录（journal 是追加的，记录不会被改写） */
    private func readJournal(resource: String): Array<CommitRecord> {
        let path = journalPath(resource)
        if (!exists(path)) {
            return Array<CommitRecord>()
        }
        let (records, _) = splitRecords(File.readFrom(path))
        let out = ArrayList<CommitRecord>()
        for (rec in records) {
            out.add(CommitRecord.decode(rec))
        }
        out.toArray()
    }

    /** 按目录读取 journal（目录名可能是哈希名，资源名从记录里取） */
    private func readJournalByDir(dir: String): Array<CommitRecord> {
        let path = "${dir}/commits.journal"
        if (!exists(path)) {
            return Array<CommitRecord>()
        }
        let (records, _) = splitRecords(File.readFrom(path))
        let out = ArrayList<CommitRecord>()
        for (rec in records) {
            out.add(CommitRecord.decode(rec))
        }
        out.toArray()
    }

    /** 把某个资源的 journal 载入内存索引（幂等） */
    private func ensureLoaded(resource: String): Unit {
        if (loaded.contains(resource)) {
            return
        }
        for (rec in readJournal(resource)) {
            let receipt = CommitReceipt(rec.operationId, rec.epoch, rec.revision)
            receipts[rec.operationId] = (receipt, rec.digest)
            if (let Some(k) <- rec.inboxKey) {
                inboxKeys[k] = rec.operationId
            }
            if (!rec.outbox.isEmpty()) {
                outboxPending[rec.operationId] = rec.outbox
            }
            let current = revisions.get(resource) ?? 0
            if (rec.revision > current) {
                revisions[resource] = rec.revision
            }
        }
        loaded.add(resource)
    }

    /** 载入 base 下所有资源目录（receiptOf / pendingOutbox 是跨资源查询） */
    private func ensureAllLoaded(): Unit {
        if (!exists(base)) {
            return
        }
        for (info in Directory.readFrom(base)) {
            let path = "${base}/${info.name}"
            if (!exists("${path}/commits.journal")) {
                continue
            }
            for (rec in readJournalByDir(path)) {
                ensureLoaded(rec.resource)
            }
        }
    }

    private func readOwnership(resource: String): Option<InstalledOwnership> {
        let path = ownershipPath(resource)
        if (!exists(path)) {
            return None<InstalledOwnership>
        }
        let (records, _) = splitRecords(File.readFrom(path))
        if (records.isEmpty()) {
            return None<InstalledOwnership>
        }
        Some(InstalledOwnership.decode(records[0]))
    }

    private func writeOwnership(resource: String, own: InstalledOwnership): Unit {
        writeFileAtomically(ownershipPath(resource), own.encode(), true)
    }

    public func installOwnership(grant: OwnershipGrant): Unit {
        synchronized(mutex) {
            ensureDirectory(resourceDir(grant.resource))
            let owner = acquireDurableLock(lockPath(grant.resource))
            try {
                let current = readOwnership(grant.resource)
                match (current) {
                    case Some(c) =>
                        // 旧持有者复活：更小的 epoch 一律拒绝（fencing）
                        if (grant.epoch < c.epoch) {
                            throw StaleFencingTokenException(grant.resource, grant.epoch, c.epoch)
                        }
                        // 同一代重复安装：只延长到期，不改持有者
                        if (grant.epoch == c.epoch) {
                            if (c.holder != grant.holder) {
                                throw StaleFencingTokenException(grant.resource, grant.epoch, c.epoch)
                            }
                            writeOwnership(grant.resource,
                                InstalledOwnership(c.epoch, c.holder, wallClockMillis() + grant.ttlMillis))
                            return
                        }
                    case None => ()
                }
                // 更大的 epoch：覆盖旧持有者，旧持有者的在途写入随后被 fencing 拒绝
                writeOwnership(grant.resource,
                    InstalledOwnership(grant.epoch, grant.holder, wallClockMillis() + grant.ttlMillis))
            } finally {
                releaseDurableLock(lockPath(grant.resource), owner)
            }
        }
    }

    public func currentOwnership(resource: String): Option<OwnershipGrant> {
        synchronized(mutex) {
            match (readOwnership(resource)) {
                case Some(o) => Some(OwnershipGrant(resource, o.epoch, o.holder, 0))
                case None => None<OwnershipGrant>
            }
        }
    }

    public func commit(grant: OwnershipGrant, request: CommitRequest): CommitReceipt {
        synchronized(mutex) {
            ensureDirectory(resourceDir(grant.resource))
            // 跨进程临界区：查重 + 写权校验 + revision 校验 + 追加 journal 整段持锁。
            // 关键修复（W06）：重复键与 revision 必须从**锁内重新读取的 journal**判断，
            // 不能在拿文件锁之前查内存 receipts——两个进程会同时通过检查、各追加一条记录。
            let owner = acquireDurableLock(lockPath(grant.resource))
            let box = ArrayList<CommitReceipt>()
            try {
                let records = readJournal(grant.resource)
                let requestDigest = commitDigest(request)
                // journal 是权威来源：最新 revision 与 operationId 去重都从这里取
                var current: Int64 = 0
                var previous: Option<(CommitReceipt, String)> = None
                for (rec in records) {
                    if (rec.revision > current) {
                        current = rec.revision
                    }
                    if (previous.isNone() && rec.operationId == request.operationId) {
                        previous = Some((CommitReceipt(rec.operationId, rec.epoch, rec.revision), rec.digest))
                    }
                }
                match (previous) {
                    case Some((receipt, digest)) =>
                        // 同一 operationId 的重试：内容相同返回原回执（效果已发生，不再追加）；
                        // 内容不同不是重复投递，是新的写请求——拒绝，要求换 operationId 或对账
                        if (digest != requestDigest) {
                            throw CommitDuplicateException(request.operationId)
                        }
                        box.add(receipt)
                    case None =>
                        if (let Some(k) <- request.inboxKey) {
                            // 收件箱键在锁内按 journal 去重：同一效果键已被别的操作提交时拒绝
                            for (rec in records) {
                                match (rec.inboxKey) {
                                    case Some(existing) where existing == k && rec.operationId != request.operationId =>
                                        throw CommitDuplicateException(request.operationId)
                                    case _ => ()
                                }
                            }
                        }
                        let now = wallClockMillis()
                        match (readOwnership(grant.resource)) {
                            case Some(o) where o.epoch > grant.epoch =>
                                // 已被更新一代接管：旧代提交在写端被拒（计划 §6.3 旧代成功写为零）
                                throw StaleFencingTokenException(grant.resource, grant.epoch, o.epoch)
                            case Some(o) where o.epoch < grant.epoch =>
                                // 该代从未安装：不接受
                                throw LeaseNotHeldException(grant.resource)
                            case Some(o) where o.holder != grant.holder =>
                                throw LeaseNotHeldException(grant.resource)
                            case Some(o) where now >= o.expiresAt =>
                                // 租约已过期（持有者停顿跨过有效期）：写入被拒
                                throw LeaseNotHeldException(grant.resource)
                            case Some(_) =>
                                // epoch、持有者都匹配且未过期：写权有效，继续校验 revision
                                ()
                            case None =>
                                throw LeaseNotHeldException(grant.resource)
                        }
                        if (current != request.expectedRevision) {
                            throw CommitConflictException(
                                "${grant.resource} 的当前修订号是 ${current}，提交期望 ${request.expectedRevision}")
                        }
                        let revision = current + request.effects.size
                        let rec = CommitRecord(grant.resource, request.operationId, grant.epoch, revision,
                            request.effects, request.inboxKey, request.outbox, requestDigest)
                        // 追加到 journal：一条记录一次提交。整段复制后原子替换，保持旧记录不变
                        let existing = if (exists(journalPath(grant.resource))) {
                            File.readFrom(journalPath(grant.resource))
                        } else {
                            Array<UInt8>()
                        }
                        let content = ArrayList<UInt8>()
                        content.add(all: existing)
                        content.add(all: rec.encode())
                        writeFileAtomically(journalPath(grant.resource), content.toArray(), true)
                        let receipt = CommitReceipt(request.operationId, grant.epoch, revision)
                        receipts[request.operationId] = (receipt, rec.digest)
                        if (let Some(k) <- request.inboxKey) {
                            inboxKeys[k] = request.operationId
                        }
                        if (!request.outbox.isEmpty()) {
                            outboxPending[request.operationId] = request.outbox
                        }
                        revisions[grant.resource] = revision
                        box.add(receipt)
                }
            } finally {
                releaseDurableLock(lockPath(grant.resource), owner)
            }
            box[0]
        }
    }

    public func committedHistory(resource: String): Array<CommittedEntry> {
        synchronized(mutex) {
            let out = ArrayList<CommittedEntry>()
            for (rec in readJournal(resource)) {
                out.add(CommittedEntry(rec.resource, rec.operationId, rec.epoch, rec.revision, rec.effects,
                    rec.inboxKey, rec.outbox))
            }
            // 按修订号升序（稳定：相同修订号保持 journal 顺序）
            let arr = out.toArray()
            for (i in 1..arr.size) {
                let cur = arr[i]
                var j = i - 1
                while (j >= 0 && arr[j].revision > cur.revision) {
                    arr[j + 1] = arr[j]
                    j--
                }
                arr[j + 1] = cur
            }
            arr
        }
    }

    public func pendingOutbox(): Array<(String, CommitEffect)> {
        synchronized(mutex) {
            ensureAllLoaded()
            let out = ArrayList<(String, CommitEffect)>()
            for ((op, items) in outboxPending) {
                for (e in items) {
                    out.add((op, e))
                }
            }
            out.toArray()
        }
    }

    public func acknowledgeOutbox(operationId: String): Unit {
        synchronized(mutex) {
            // 仅移除进程内待投递列表；不写 journal。重启后该条目从 journal 重新载入 =
            // 至少一次投递（重复由 operationId 幂等的投递方处理），不声称确认已持久化。
            outboxPending.remove(operationId)
        }
    }

    public func receiptOf(operationId: String): Option<CommitReceipt> {
        synchronized(mutex) {
            ensureAllLoaded()
            match (receipts.get(operationId)) {
                case Some((r, _)) => Some(r)
                case None => None<CommitReceipt>
            }
        }
    }
}

/**
 * 内存提交端（测试 / 单进程组合）：语义与 FileCommitStore 相同，
 * 租约表在进程内维护（跨进程语义另由 FileCommitStore 提供）。
 */
public class MemoryCommitStore <: CommitStore {
    private let mutex = Mutex()
    private let receipts = HashMap<String, (CommitReceipt, String)>()
    private let inboxKeys = HashMap<String, String>()
    private let revisions = HashMap<String, Int64>()
    private let ownership = HashMap<String, InstalledOwnership>()
    private let outboxPending = HashMap<String, Array<CommitEffect>>()
    private let history = HashMap<String, ArrayList<CommittedEntry>>()

    public init() {}

    public func installOwnership(grant: OwnershipGrant): Unit {
        synchronized(mutex) {
            match (ownership.get(grant.resource)) {
                case Some(c) =>
                    if (grant.epoch < c.epoch) {
                        throw StaleFencingTokenException(grant.resource, grant.epoch, c.epoch)
                    }
                    if (grant.epoch == c.epoch) {
                        if (c.holder != grant.holder) {
                            throw StaleFencingTokenException(grant.resource, grant.epoch, c.epoch)
                        }
                        ownership[grant.resource] = InstalledOwnership(c.epoch, c.holder, wallClockMillis() + grant.ttlMillis)
                        return
                    }
                case None => ()
            }
            ownership[grant.resource] = InstalledOwnership(grant.epoch, grant.holder, wallClockMillis() + grant.ttlMillis)
        }
    }

    public func currentOwnership(resource: String): Option<OwnershipGrant> {
        synchronized(mutex) {
            match (ownership.get(resource)) {
                case Some(o) => Some(OwnershipGrant(resource, o.epoch, o.holder, 0))
                case None => None<OwnershipGrant>
            }
        }
    }

    public func commit(grant: OwnershipGrant, request: CommitRequest): CommitReceipt {
        synchronized(mutex) {
            if (let Some((prev, digest)) <- receipts.get(request.operationId)) {
                if (digest != commitDigest(request)) {
                    throw CommitDuplicateException(request.operationId)
                }
                return prev
            }
            if (let Some(k) <- request.inboxKey) {
                // 收件箱键去重：与 FileCommitStore 同语义：同一效果键已被别的操作提交过就拒绝
                if (inboxKeys.contains(k)) {
                    throw CommitDuplicateException(request.operationId)
                }
            }
            let now = wallClockMillis()
            match (ownership.get(grant.resource)) {
                case Some(o) where o.epoch > grant.epoch =>
                    throw StaleFencingTokenException(grant.resource, grant.epoch, o.epoch)
                case Some(o) where o.epoch < grant.epoch =>
                    throw LeaseNotHeldException(grant.resource)
                case Some(o) where o.holder != grant.holder =>
                    throw LeaseNotHeldException(grant.resource)
                case Some(o) where now >= o.expiresAt =>
                    throw LeaseNotHeldException(grant.resource)
                case Some(_) =>
                    // epoch、持有者匹配且未过期：写权有效，继续校验 revision
                    ()
                case None =>
                    throw LeaseNotHeldException(grant.resource)
            }
            let current = revisions.get(grant.resource) ?? 0
            if (current != request.expectedRevision) {
                throw CommitConflictException(
                    "${grant.resource} 的当前修订号是 ${current}，提交期望 ${request.expectedRevision}")
            }
            let revision = current + request.effects.size
            revisions[grant.resource] = revision
            let receipt = CommitReceipt(request.operationId, grant.epoch, revision)
            receipts[request.operationId] = (receipt, commitDigest(request))
            if (let Some(k) <- request.inboxKey) {
                inboxKeys[k] = request.operationId
            }
            if (!request.outbox.isEmpty()) {
                outboxPending[request.operationId] = request.outbox
            }
            let entry = CommittedEntry(grant.resource, request.operationId, grant.epoch, revision,
                request.effects, request.inboxKey, request.outbox)
            match (history.get(grant.resource)) {
                case Some(list) => list.add(entry)
                case None =>
                    let list = ArrayList<CommittedEntry>()
                    list.add(entry)
                    history[grant.resource] = list
            }
            receipt
        }
    }

    public func pendingOutbox(): Array<(String, CommitEffect)> {
        synchronized(mutex) {
            let out = ArrayList<(String, CommitEffect)>()
            for ((op, items) in outboxPending) {
                for (e in items) {
                    out.add((op, e))
                }
            }
            out.toArray()
        }
    }

    public func acknowledgeOutbox(operationId: String): Unit {
        synchronized(mutex) {
            // 内存实现天然不持久；与文件实现一致：只做进程内记账，至少一次投递语义
            outboxPending.remove(operationId)
        }
    }

    public func receiptOf(operationId: String): Option<CommitReceipt> {
        synchronized(mutex) {
            match (receipts.get(operationId)) {
                case Some((r, _)) => Some(r)
                case None => None<CommitReceipt>
            }
        }
    }

    public func committedHistory(resource: String): Array<CommittedEntry> {
        synchronized(mutex) {
            match (history.get(resource)) {
                case Some(list) => list.toArray()
                case None => Array<CommittedEntry>()
            }
        }
    }
}
