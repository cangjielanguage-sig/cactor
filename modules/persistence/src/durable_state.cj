/*
 * Copyright (c) 2024. All rights reserved.
 * CActor Persistence - 持久化状态（对标 Akka Persistence 的 Durable State）
 *
 * 与事件溯源不同，只保存最新状态：适合状态小、不需要历史的实体（配置、会话、Agent 的长期记忆摘要）。
 * - 乐观并发：每次写入携带期望的新修订号（当前修订号 + 1），不相符时抛 DurableStateConflictException，
 *   因此同一实体被两个写入方（例如分片移交时短暂并存的新旧实例）同时修改时，后写的一方会失败而不是静默覆盖。
 * - FileDurableStateStore：每个实体一个文件，写临时文件后 rename 覆盖，任何时刻文件要么是旧版本要么是新版本。
 * - DurableStateActor<S>：启动和重启时读取最新状态；persistState 写入成功后才更新内存状态。
 */
package cactor_persistence

import std.fs.*
import std.sync.*
import std.collection.*
import cactor_core.actor.{Actor}
import cactor_core.message.{Message, MessageResult}
import cactor_core.context.{ActorContext}

/** 修订号不符（并发写入）时抛出 */
public class DurableStateConflictException <: Exception {
    public init(message: String) {
        super(message)
    }
}

/** 一个实体的最新状态：修订号从 1 开始，每次写入加一 */
public class DurableStateRecord {
    public let persistenceId: String
    public let revision: Int64
    public let state: String

    public init(persistenceId: String, revision: Int64, state: String) {
        this.persistenceId = persistenceId
        this.revision = revision
        this.state = state
    }
}

public interface DurableStateStore {
    /** 当前状态；从未写过或已删除时为 None（已删除的修订号见 revisionOf） */
    func get(persistenceId: String): Option<DurableStateRecord>

    /** 写入修订号为 revision 的状态；当前修订号（revisionOf）必须是 revision - 1 */
    func upsert(persistenceId: String, revision: Int64, state: String): Unit

    /**
     * 删除；当前修订号必须是 revision。删除本身也是一次写入：留下修订号为 revision + 1 的墓碑，
     * 之后的写入从 revision + 2 继续（对标 Akka DurableStateStore 删除后修订号不回退，P14）
     */
    func delete(persistenceId: String, revision: Int64): Unit

    /** 未被删除的标识 */
    func persistenceIds(): Array<String>

    /**
     * 当前修订号：有状态时是状态的修订号，已删除时是墓碑的修订号，从未写过为 0。
     * 写入方应据此决定下一次 upsert 的修订号——用 get 判断会在删除后把修订号算回 0（被拒绝）。
     * 默认实现基于 get（不认识墓碑的自定义存储）
     */
    func revisionOf(persistenceId: String): Int64 {
        match (get(persistenceId)) {
            case Some(r) => r.revision
            case None => 0
        }
    }
}

func checkRevision(persistenceId: String, current: Int64, expectedCurrent: Int64): Unit {
    if (current != expectedCurrent) {
        throw DurableStateConflictException(
            "${persistenceId} 的当前修订号是 ${current}，写入方期望 ${expectedCurrent}（存在并发写入）")
    }
}

public class MemoryDurableStateStore <: DurableStateStore {
    private let lock = Mutex()
    private let records = HashMap<String, DurableStateRecord>()
    // 已删除标识的墓碑修订号
    private let tombstones = HashMap<String, Int64>()

    public init() {}

    public func get(persistenceId: String): Option<DurableStateRecord> {
        synchronized(lock) {
            records.get(persistenceId)
        }
    }

    public func revisionOf(persistenceId: String): Int64 {
        synchronized(lock) {
            currentRevision(persistenceId)
        }
    }

    private func currentRevision(persistenceId: String): Int64 {
        match (records.get(persistenceId)) {
            case Some(r) => r.revision
            case None => tombstones.get(persistenceId) ?? 0
        }
    }

    public func upsert(persistenceId: String, revision: Int64, state: String): Unit {
        synchronized(lock) {
            checkRevision(persistenceId, currentRevision(persistenceId), revision - 1)
            records[persistenceId] = DurableStateRecord(persistenceId, revision, state)
            tombstones.remove(persistenceId)
        }
    }

    public func delete(persistenceId: String, revision: Int64): Unit {
        synchronized(lock) {
            checkRevision(persistenceId, currentRevision(persistenceId), revision)
            records.remove(persistenceId)
            tombstones[persistenceId] = revision + 1
        }
    }

    public func persistenceIds(): Array<String> {
        synchronized(lock) {
            let ids = ArrayList<String>()
            for ((id, _) in records) {
                ids.add(id)
            }
            ids.toArray()
        }
    }
}

// ---- 跨进程写锁（共享目录上一个实体的 upsert/delete 临界区）----
//
// 为什么要文件锁：进程内 Mutex 只挡住本进程；两个进程（或不同宿主的容器）共享同一目录时，
// "读修订号 → 比较 → rename 写入"不是原子操作，两个写者都能通过检查。这里用共享目录本身做协调点：
// 竞争者把完整内容写进自己独有的临时文件，再 link(2) 成锁文件；link 的目标已存在时失败，
// 同一个锁文件只可能有一个赢家（与 FileLease 相同的原子创建手法，避免看见写了一半的锁）。
// 持有者崩溃不释放时，锁记录带到期时间：过期后竞争者用 rename(2) 原子"认领"旧锁再重试，
// 只有一个认领者成功，避免两个接管者同时进入临界区（防永久锁死）。
//
// 保证边界（诚实说明）：临界区只有一次小文件读写，远短于 ttl（5 s）；进程若在临界区内停顿超过 ttl，
// 接管者会进入，这时仍需要 fencing token（FencedDurableStateStore + 租约）才能拦住迟到的写入。
let DURABLE_LOCK_TTL_MS: Int64 = 5000
let DURABLE_LOCK_TIMEOUT_MS: Int64 = 15000
let durableLockSeq = AtomicInt64(0)

func readDurableLock(path: String): Option<(String, Int64)> {
    if (!exists(path)) {
        return None
    }
    try {
        let (records, _) = splitRecords(File.readFrom(path))
        if (records.isEmpty()) {
            return None
        }
        let r = RecordReader(records[0])
        let owner = r.getString()
        let expiresAt = r.getInt64()
        Some((owner, expiresAt))
    } catch (_: Exception) {
        // 内容不可读：按已过期处理。宁可让一个活着的持有者被误判（它有 fencing 兜底），也不要崩溃后永久锁死
        None
    }
}

/** 获取实体写锁，返回本持有者标识；超时抛 PersistenceException */
func acquireDurableLock(lockPath: String): String {
    let deadline = wallClockMillis() + DURABLE_LOCK_TIMEOUT_MS
    while (true) {
        let owner = "${tempWriteNonce}-${durableLockSeq.fetchAdd(1)}"
        let now = wallClockMillis()
        let tmp = tempPathFor(lockPath)
        let f = File(tmp, OpenMode.Write)
        try {
            f.write(RecordWriter().putString(owner).putInt64(now + DURABLE_LOCK_TTL_MS).toRecord())
            f.flush()
        } finally {
            f.close()
        }
        let created = linkFile(tmp, lockPath)
        unlinkFile(tmp)
        if (created) {
            return owner
        }
        match (readDurableLock(lockPath)) {
            case Some((observedOwner, expiresAt)) =>
                if (now >= expiresAt) {
                    // 认领前再读一次：确认移走的仍是刚才那个过期记录，而不是别人刚接手的新锁（缩小 ABA 窗口）
                    match (readDurableLock(lockPath)) {
                        case Some((owner2, expires2)) where owner2 == observedOwner && expires2 == expiresAt => {
                            // 原子认领旧锁：rename 只有一个赢家；赢家删掉认领文件后重试创建
                            let claim = "${lockPath}.stale.${tempWriteNonce}.${durableLockSeq.fetchAdd(1)}"
                            try {
                                atomicReplace(lockPath, claim)
                            } catch (_: Exception) {
                                // 其他竞争者已经认领并删除了锁文件
                            }
                            try {
                                remove(claim)
                            } catch (_: Exception) {}
                        }
                        case _ => ()
                    }
                }
            case None => ()
        }
        if (wallClockMillis() >= deadline) {
            throw PersistenceException("获取持久状态写锁超时：${lockPath}")
        }
        sleep(Duration.millisecond * 2)
    }
    ""
}

func releaseDurableLock(lockPath: String, owner: String): Unit {
    match (readDurableLock(lockPath)) {
        case Some((o, _)) =>
            if (o == owner) {
                try {
                    remove(lockPath)
                } catch (_: Exception) {}
            }
        case None => ()
    }
}

/**
 * 文件持久化状态：<basePath>/<hex(标识)>.state，内容为一条带长度前缀的记录（标识、修订号、状态）。
 * "读修订号 → 比较 → 原子替换"在同一把进程内互斥锁 + 跨进程文件锁内完成（crossProcessLock 默认开启），
 * 因此共享同一目录的多个进程里的写者也不会同时通过修订号检查。关闭后只剩进程内互斥（旧行为）。
 */
public class FileDurableStateStore <: DurableStateStore {
    private let basePath: String
    private let lock = Mutex()
    private let crossProcessLock: Bool
    // 标识索引：persistenceIds() 第一次调用扫一次目录，之后由 upsert/delete 维护
    private let idsLock = Mutex()
    private let knownIds = HashMap<String, Bool>()
    private var idsLoaded = false

    public init(basePath: String, crossProcessLock!: Bool = true) {
        this.basePath = basePath
        this.crossProcessLock = crossProcessLock
        ensureDirectory(basePath)
    }

    private func lockPathOf(persistenceId: String): String {
        "${pathOf(persistenceId)}.lock"
    }

    private func pathOf(persistenceId: String): String {
        "${basePath}/${safeFileName(persistenceId)}.state"
    }

    /** (记录, 是否墓碑)；文件格式：标识、修订号、状态[、墓碑标记 1]——旧文件没有第四个字段 */
    private func readFile(path: String): Option<(DurableStateRecord, Bool)> {
        if (!exists(path)) {
            return None
        }
        let (records, _) = splitRecords(File.readFrom(path))
        if (records.isEmpty()) {
            // 不可能出现（rename 保证原子性），按不存在处理
            return None
        }
        let r = RecordReader(records[0])
        let id = r.getString()
        let revision = r.getInt64()
        let state = r.getString()
        let deleted = r.hasMore() && r.getInt64() == 1
        Some((DurableStateRecord(id, revision, state), deleted))
    }

    private func currentRevision(persistenceId: String): Int64 {
        match (readFile(pathOf(persistenceId))) {
            case Some((r, _)) => r.revision
            case None => 0
        }
    }

    public func get(persistenceId: String): Option<DurableStateRecord> {
        synchronized(lock) {
            match (readFile(pathOf(persistenceId))) {
                case Some((r, false)) => Some(r)
                case _ => None<DurableStateRecord>
            }
        }
    }

    public func revisionOf(persistenceId: String): Int64 {
        synchronized(lock) {
            currentRevision(persistenceId)
        }
    }

    public func upsert(persistenceId: String, revision: Int64, state: String): Unit {
        synchronized(lock) {
            guardedWrite(persistenceId, { =>
                checkRevision(persistenceId, currentRevision(persistenceId), revision - 1)
                // 原子替换且返回时已落盘（B7）
                writeFileAtomically(pathOf(persistenceId),
                    RecordWriter().putString(persistenceId).putInt64(revision).putString(state).toRecord(), true)
            })
            rememberId(persistenceId)
        }
    }

    public func delete(persistenceId: String, revision: Int64): Unit {
        synchronized(lock) {
            guardedWrite(persistenceId, { =>
                checkRevision(persistenceId, currentRevision(persistenceId), revision)
                // 墓碑而不是删文件：修订号不回退，过期的写者（还拿着删除前的修订号）会被拒绝（P14）
                writeFileAtomically(pathOf(persistenceId),
                    RecordWriter().putString(persistenceId).putInt64(revision + 1).putString("").putInt64(1).toRecord(), true)
            })
            synchronized(idsLock) {
                knownIds.remove(persistenceId)
            }
        }
    }

    /** 在跨进程写锁内执行"读修订号 → 比较 → 写"；关闭时退化为只靠进程内互斥 */
    private func guardedWrite(persistenceId: String, write: () -> Unit): Unit {
        if (!crossProcessLock) {
            write()
            return
        }
        let lockPath = lockPathOf(persistenceId)
        let owner = acquireDurableLock(lockPath)
        try {
            write()
        } finally {
            releaseDurableLock(lockPath, owner)
        }
    }

    private func rememberId(id: String): Unit {
        synchronized(idsLock) {
            knownIds[id] = true
        }
    }

    /** 未删除的标识；第一次调用扫目录建立索引，之后随写入/删除维护，不再每次全目录扫描 */
    public func persistenceIds(): Array<String> {
        synchronized(idsLock) {
            if (!idsLoaded) {
                for (info in Directory.readFrom(basePath)) {
                    let name = info.name
                    if (name.endsWith(".state")) {
                        // 原标识是记录的第一个字段（哈希文件名时只能从记录里取）；墓碑不算
                        if (let Some((r, false)) <- readFile("${basePath}/${name}")) {
                            knownIds[r.persistenceId] = true
                        }
                    }
                }
                idsLoaded = true
            }
            let ids = ArrayList<String>()
            for ((id, _) in knownIds) {
                ids.add(id)
            }
            ids.toArray()
        }
    }
}

/**
 * 持久化状态 Actor：子类提供标识、空状态、状态与字符串的转换和命令处理；
 * 在 handleCommand 中调用 persistState(新状态) 保存，成功后 state 才更新。
 *
 * ```
 * class Counter <: DurableStateActor<Int64> {
 *     public func persistenceId(): String { "counter-1" }
 *     public func emptyState(): Int64 { 0 }
 *     public func encodeState(s: Int64): String { "${s}" }
 *     public func decodeState(s: String): Int64 { Int64.parse(s) }
 *     public func handleCommand(m: Message, ctx: ActorContext): MessageResult {
 *         persistState(state + 1); MessageResult.Handled
 *     }
 * }
 * ```
 */
public abstract class DurableStateActor<S> <: Actor {
    private let store: DurableStateStore
    private var currentState: Option<S> = None
    private var currentRevision: Int64 = 0
    private var loaded = false

    public init(store: DurableStateStore) {
        this.store = store
    }

    public func persistenceId(): String

    public func emptyState(): S

    public func encodeState(state: S): String

    public func decodeState(data: String): S

    public func handleCommand(message: Message, context: ActorContext): MessageResult

    /** 当前状态（已持久化的最新值） */
    public prop state: S {
        get() {
            ensureLoaded()
            currentState.getOrThrow()
        }
    }

    /** 当前修订号（0 表示还没有保存过） */
    public func revision(): Int64 {
        ensureLoaded()
        currentRevision
    }

    /** 保存新状态：写入成功后才更新内存中的状态；并发冲突时抛 DurableStateConflictException（交给监督，重启后重新读取） */
    protected func persistState(newState: S): Unit {
        ensureLoaded()
        store.upsert(persistenceId(), currentRevision + 1, encodeState(newState))
        currentRevision++
        currentState = Some(newState)
    }

    /** 删除已保存的状态，内存状态回到 emptyState()；修订号不回退（删除留下 revision + 1 的墓碑） */
    protected func deleteState(): Unit {
        ensureLoaded()
        if (currentRevision > 0) {
            store.delete(persistenceId(), currentRevision)
            currentRevision++
        }
        currentState = Some(emptyState())
    }

    public func receive(message: Message, context: ActorContext): MessageResult {
        ensureLoaded()
        handleCommand(message, context)
    }

    public open func preStart(): Unit {
        reload()
    }

    public open func postRestart(reason: Exception): Unit {
        reload()
    }

    private func ensureLoaded(): Unit {
        if (!loaded) {
            reload()
        }
    }

    private func reload(): Unit {
        match (store.get(persistenceId())) {
            case Some(r) =>
                currentRevision = r.revision
                currentState = Some(decodeState(r.state))
            case None =>
                // 已删除时修订号取墓碑的（不能回到 0，否则下一次写入被拒绝）
                currentRevision = store.revisionOf(persistenceId())
                currentState = Some(emptyState())
        }
        loaded = true
    }
}
