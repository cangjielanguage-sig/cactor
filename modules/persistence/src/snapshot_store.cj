package cactor_persistence

import std.collection.*
import std.time.*
import std.sync.*
import std.fs.*
import cactor_foundation.hashing.{crc32}
import cactor_foundation.logging.{Logger, Logging}

let log_snapshot_store: Logger = Logging.logger("cactor_persistence.snapshot_store")

// 快照文件格式 v2（P2-6）：8 字节魔数 + 若干 [4 字节长度][4 字节 CRC32(负载)][负载] 记录。
// 旧文件（无魔数）按 v1 格式 [4 字节长度][负载] 读取，向后兼容；首次保存时迁移为 v2。
let SNAPSHOT_MAGIC: Array<UInt8> = "CASNAP02".toArray()

// 快照接口
public interface Snapshot {
    func getActorId(): String
    func getTimestamp(): Int64
    func getSequenceNumber(): Int64
    func getStateData(): String
    func toString(): String
}

// 基础快照实现
public class BasicSnapshot <: Snapshot {
    private let actorId: String
    private let timestamp: Int64
    private let sequenceNumber: Int64
    private let stateData: String
    
    public init(actorId: String, sequenceNumber: Int64, stateData: String) {
        this(actorId, sequenceNumber, stateData, DateTime.now().toUnixTimeStamp().toMilliseconds())
    }

    /** 从存储恢复时使用：保留原始时间戳 */
    public init(actorId: String, sequenceNumber: Int64, stateData: String, timestamp: Int64) {
        this.actorId = actorId
        this.timestamp = timestamp
        this.sequenceNumber = sequenceNumber
        this.stateData = stateData
    }
    
    public func getActorId(): String { actorId }
    public func getTimestamp(): Int64 { timestamp }
    public func getSequenceNumber(): Int64 { sequenceNumber }
    public func getStateData(): String { stateData }
    
    public func toString(): String {
        "Snapshot(${actorId}, seq=${sequenceNumber}, ts=${timestamp})"
    }
}

// 快照存储接口
public interface SnapshotStore {
    func saveSnapshot(snapshot: Snapshot): Unit
    func getLatestSnapshot(actorId: String): Option<Snapshot>
    func getSnapshot(actorId: String, sequenceNumber: Int64): Option<Snapshot>
    func deleteSnapshots(actorId: String): Unit
    func close(): Unit

    /**
     * 删除序号 ≤ maxSequenceNr 的快照（类型化持久化的 RetentionCriteria 用它只保留最近 N 份）。
     * 只实现了上面五个方法的自定义存储不受影响：调用时抛 UnsupportedException
     */
    func deleteSnapshotsTo(actorId: String, maxSequenceNr: Int64): Unit {
        throw UnsupportedException("该快照存储不支持 deleteSnapshotsTo（${actorId} ≤ ${maxSequenceNr}）")
    }
}

/**
 * 按序号升序插入；同一序号的快照被替换（重复保存是幂等的）。
 * 为什么不直接追加：快照是异步保存的，Actor 重启前提交的旧快照可能比新实例的快照晚落盘；
 * 按位置取"最新"会把它当成最新，而它之后的事件可能已被保留策略删除，恢复出错误状态
 */
func insertSnapshotBySeq(list: ArrayList<Snapshot>, snapshot: Snapshot): Unit {
    let seq = snapshot.getSequenceNumber()
    var i = list.size
    while (i > 0 && list[i - 1].getSequenceNumber() > seq) {
        i--
    }
    if (i > 0 && list[i - 1].getSequenceNumber() == seq) {
        list[i - 1] = snapshot
    } else {
        list.add(snapshot, at: i)
    }
}

// 内存快照存储
public class MemorySnapshotStore <: SnapshotStore {
    private let snapshots: HashMap<String, ArrayList<Snapshot>>
    private let mutex: Mutex
    
    public init() {
        this.snapshots = HashMap<String, ArrayList<Snapshot>>()
        this.mutex = Mutex()
    }
    
    public func saveSnapshot(snapshot: Snapshot): Unit {
        synchronized(mutex) {
            let actorId = snapshot.getActorId()
            let list = match (snapshots.get(actorId)) {
                case Some(l) => l
                case None =>
                    let l = ArrayList<Snapshot>()
                    snapshots.add(actorId, l)
                    l
            }
            insertSnapshotBySeq(list, snapshot)
            // 只保留序号最大的 5 个
            if (list.size > 5) {
                let threshold = list[list.size - 5].getSequenceNumber()
                list.removeIf({ sn => sn.getSequenceNumber() < threshold })
            }
        }
    }

    public func getLatestSnapshot(actorId: String): Option<Snapshot> {
        synchronized(mutex) {
            match (snapshots.get(actorId)) {
                case Some(l) where l.size > 0 => Some(l[l.size - 1])
                case _ => None<Snapshot>
            }
        }
    }

    public func getSnapshot(actorId: String, sequenceNumber: Int64): Option<Snapshot> {
        mutex.lock()
        try {
            match (snapshots.get(actorId)) {
                case Some(snapshotList) => 
                    for (snapshot in snapshotList) {
                        if (snapshot.getSequenceNumber() == sequenceNumber) {
                            return Some(snapshot)
                        }
                    }
                    None<Snapshot>
                case None => 
                    None<Snapshot>
            }
        } finally {
            mutex.unlock()
        }
    }
    
    public func deleteSnapshots(actorId: String): Unit {
        mutex.lock()
        try {
            snapshots.remove(actorId)
        } finally {
            mutex.unlock()
        }
    }

    public func deleteSnapshotsTo(actorId: String, maxSequenceNr: Int64): Unit {
        synchronized(mutex) {
            if (let Some(l) <- snapshots.get(actorId)) {
                l.removeIf({ sn => sn.getSequenceNumber() <= maxSequenceNr })
            }
        }
    }
    
    public func close(): Unit {
        // 内存存储无需关闭操作
    }
}

/**
 * 文件快照存储
 *
 * - 每个 Actor 一个快照文件：<basePath>/<hex(actorId)>.snapshots，保留最新 keep 个
 * - 写入采用“写临时文件 + fsync + rename 覆盖 + 目录 fsync”，任何时刻文件要么是旧版本要么是新版本，返回时已落盘
 * - 记录级 CRC（P2-6 v2 格式）：读到 CRC 不符/长度越界的记录即视为残缺并停止；
 *   尾部残缺记 WARN，中间损坏（残缺之后仍有完整记录）抛 `PersistenceCorruptionException`，不静默丢已确认快照
 * - 跨进程读改写：saveSnapshot / deleteSnapshotsTo 在同一目录的文件锁内完成（复用 `acquireDurableLock`），
 *   两个进程共享目录时不会互相覆盖对方的快照
 */
public class FileSnapshotStore <: SnapshotStore {
    private let basePath: String
    private let mutex: Mutex
    private let keep: Int64
    private let crossProcessLock: Bool

    public init(basePath: String) {
        this(basePath, 5)
    }

    public init(basePath: String, keep: Int64) {
        this(basePath, keep, crossProcessLock: true)
    }

    /**
     * @param crossProcessLock 读改写是否持同目录文件锁（默认开启）。共享目录多进程写必须开启；
     *   单进程独占目录可关闭以减少一次文件锁开销。
     */
    public init(basePath: String, keep: Int64, crossProcessLock!: Bool) {
        this.basePath = basePath
        this.mutex = Mutex()
        this.keep = if (keep < 1) { 1 } else { keep }
        this.crossProcessLock = crossProcessLock
        ensureDirectory(basePath)
    }

    private func snapshotPath(actorId: String): String {
        "${basePath}/${safeFileName(actorId)}.snapshots"
    }

    /** 跨进程读改写锁路径（同目录，扩展名不以 .snapshots 结尾） */
    private func lockPathOf(actorId: String): String {
        "${basePath}/${safeFileName(actorId)}.snaplock"
    }

    private func withFileLock<T>(actorId: String, body: () -> T): T {
        if (!crossProcessLock) {
            return body()
        }
        let p = lockPathOf(actorId)
        let owner = acquireDurableLock(p)
        try {
            body()
        } finally {
            releaseDurableLock(p, owner)
        }
    }

    public func saveSnapshot(snapshot: Snapshot): Unit {
        synchronized(mutex) {
            withFileLock(snapshot.getActorId(), { =>
                let all = ArrayList<Snapshot>(readAll(snapshot.getActorId()))
                insertSnapshotBySeq(all, snapshot)
                let start = if (all.size > keep) { all.size - keep } else { 0 }
                writeAll(snapshot.getActorId(), all.toArray()[start..])
            })
        }
    }

    public func deleteSnapshotsTo(actorId: String, maxSequenceNr: Int64): Unit {
        synchronized(mutex) {
            withFileLock(actorId, { =>
                let all = readAll(actorId)
                let rest = ArrayList<Snapshot>()
                for (sn in all) {
                    if (sn.getSequenceNumber() > maxSequenceNr) {
                        rest.add(sn)
                    }
                }
                if (rest.size == all.size) {
                    return
                }
                if (rest.isEmpty()) {
                    let path = snapshotPath(actorId)
                    if (exists(path)) {
                        remove(path)
                    }
                } else {
                    writeAll(actorId, rest.toArray())
                }
            })
        }
    }

    private func writeAll(actorId: String, snapshots: Array<Snapshot>): Unit {
        let out = ArrayList<UInt8>(SNAPSHOT_MAGIC)
        for (sn in snapshots) {
            let payload = RecordWriter()
                .putString(sn.getActorId())
                .putString(sn.getStateData())
                .putInt64(sn.getSequenceNumber())
                .putInt64(sn.getTimestamp())
                .payload()
            // [4 字节长度][4 字节 CRC32][负载]：读到 CRC 不符即判定残缺/损坏
            out.add(UInt8((payload.size >> 24) & 0xFF))
            out.add(UInt8((payload.size >> 16) & 0xFF))
            out.add(UInt8((payload.size >> 8) & 0xFF))
            out.add(UInt8(payload.size & 0xFF))
            let crc = Int64(crc32(payload))
            out.add(UInt8((crc >> 24) & 0xFF))
            out.add(UInt8((crc >> 16) & 0xFF))
            out.add(UInt8((crc >> 8) & 0xFF))
            out.add(UInt8(crc & 0xFF))
            out.add(all: payload)
        }
        // 临时文件 fsync → rename → 目录 fsync（B7：此前不 fsync，断电后可能丢掉新快照甚至留下空文件）
        writeFileAtomically(snapshotPath(actorId), out.toArray(), true)
    }

    public func getLatestSnapshot(actorId: String): Option<Snapshot> {
        let all = synchronized(mutex) { readAll(actorId) }
        if (all.size == 0) { None<Snapshot> } else { Some(all[all.size - 1]) }
    }

    public func getSnapshot(actorId: String, sequenceNumber: Int64): Option<Snapshot> {
        let all = synchronized(mutex) { readAll(actorId) }
        for (sn in all) {
            if (sn.getSequenceNumber() == sequenceNumber) {
                return Some(sn)
            }
        }
        None<Snapshot>
    }

    public func deleteSnapshots(actorId: String): Unit {
        synchronized(mutex) {
            let path = snapshotPath(actorId)
            if (exists(path)) {
                remove(path)
            }
        }
    }

    public func close(): Unit {}

    private func readAll(actorId: String): Array<Snapshot> {
        let path = snapshotPath(actorId)
        if (!exists(path)) {
            return Array<Snapshot>()
        }
        let content = File.readFrom(path)
        let result = ArrayList<Snapshot>()
        if (hasSnapshotMagic(content)) {
            readV2(path, content, result)
        } else {
            readV1(path, content, result)
        }
        result.toArray()
    }

    private func hasSnapshotMagic(content: Array<UInt8>): Bool {
        if (content.size < SNAPSHOT_MAGIC.size) {
            return false
        }
        for (i in 0..SNAPSHOT_MAGIC.size) {
            if (content[i] != SNAPSHOT_MAGIC[i]) {
                return false
            }
        }
        true
    }

    /**
     * v2：8 字节魔数后是 [长度][CRC][负载]；CRC 不符或长度越界即停止。
     * 若失败记录之后还能找到完整记录，说明是中间损坏（不是尾部残缺）——拒绝静默截断，抛异常。
     */
    private func readV2(path: String, content: Array<UInt8>, result: ArrayList<Snapshot>): Unit {
        var pos = SNAPSHOT_MAGIC.size
        let end = content.size
        while (pos + 8 <= end) {
            let len = bigEndianU32(content, pos)
            let expectedCrc = bigEndianU32(content, pos + 4)
            let start = pos + 8
            if (len < 0 || start + len > end) {
                if (hasCompleteRecordAfter(content, start)) {
                    throw PersistenceCorruptionException(
                        "快照文件 ${path} 在偏移 ${pos} 处记录长度越界，其后仍有完整记录：拒绝截断，请人工处理")
                }
                reportTornTail(path, content.size - pos)
                return
            }
            if (Int64(crc32(content, start, start + len)) != expectedCrc) {
                if (hasCompleteRecordAfter(content, start + len)) {
                    throw PersistenceCorruptionException(
                        "快照文件 ${path} 在偏移 ${pos} 处 CRC 校验失败，其后仍有完整记录：拒绝截断，请人工处理")
                }
                reportTornTail(path, content.size - pos)
                return
            }
            appendSnapshot(content[start..start + len], result)
            pos = start + len
        }
        if (pos < end) {
            reportTornTail(path, content.size - pos)
        }
    }

    /** v1（无魔数）：[4 字节长度][负载]，无 CRC；保留向后兼容 */
    private func readV1(path: String, content: Array<UInt8>, result: ArrayList<Snapshot>): Unit {
        let (records, consumed) = splitRecords(content)
        if (consumed < Int64(content.size)) {
            reportTornTail(path, content.size - consumed)
        }
        for (payload in records) {
            appendSnapshot(payload, result)
        }
    }

    /** 从 from 起能否再解析出一条完整记录（用于区分"尾部残缺"与"中间损坏"） */
    private func hasCompleteRecordAfter(content: Array<UInt8>, from: Int64): Bool {
        var q = from
        while (q + 8 <= content.size) {
            let len = bigEndianU32(content, q)
            let start = q + 8
            if (len <= 0 || start + len > content.size) {
                q++
                continue
            }
            if (Int64(crc32(content, start, start + len)) == bigEndianU32(content, q + 4)) {
                return true
            }
            q++
        }
        false
    }

    private func bigEndianU32(data: Array<UInt8>, pos: Int64): Int64 {
        (Int64(data[pos]) << 24) | (Int64(data[pos + 1]) << 16) | (Int64(data[pos + 2]) << 8) | Int64(data[pos + 3])
    }

    private func reportTornTail(path: String, bytes: Int64): Unit {
        log_snapshot_store.warn("快照文件 ${path} 尾部残缺 ${bytes} 字节，已忽略残缺尾部（可能丢失最新快照）")
    }

    private func appendSnapshot(payload: Array<UInt8>, result: ArrayList<Snapshot>): Unit {
        let r = RecordReader(payload)
        let owner = r.getString()
        let state = r.getString()
        let seq = r.getInt64()
        let ts = r.getInt64()
        insertSnapshotBySeq(result, BasicSnapshot(owner, seq, state, ts))
    }
}

// 快照存储工厂
public class SnapshotStoreFactory {
    public static func createMemoryStore(): SnapshotStore {
        MemorySnapshotStore()
    }
    
    public static func createFileStore(basePath: String): SnapshotStore {
        FileSnapshotStore(basePath)
    }
}
