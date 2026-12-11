/*
 * CActor Persistence - 文件日志 v2（E8′，对标 Akka Persistence journal 的语义）
 *
 * 文件格式（每个持久化标识一个文件 <hex(标识)>.journal；标识过长时文件名为 h-<sha256>.journal，见 safeFileName）：
 *   文件头：魔数 "CAJRNL02" + deletedTo（8 字节大端，deleteTo 之后保留的最高已删除序号）+ 标识（4 字节长度 + UTF-8）。
 *   标识写进文件头：文件名是哈希时 persistenceIds() 据此取回原标识（P10：此前标识过长时文件名超过系统上限、写入失败）
 *   记录：[4 字节负载长度][4 字节 CRC32(负载)][负载]
 *   负载：seqNr、eventId、persistenceId、manifest（事件类型）、eventData、timestamp、tags（个数 + 各 tag）
 *
 * 为什么这样设计：
 * - 序号写进记录：deleteTo 之后位置不再等于序号；恢复与查询都按序号，不按时间戳（P5：同一毫秒的事件曾被重复或遗漏）。
 * - CRC + 长度 + 序号连续性：恢复时区分"写到一半的尾部"（含断电后的零填充，P6）与中间损坏。
 *   尾部残缺自动截断——它所在的那批写入从未被确认（确认发生在 fsync 之后）；
 *   中间损坏而其后仍有完整记录时拒绝启动，抛 PersistenceCorruptionException，不静默丢掉已确认的事件。
 * - append(expectedSeq)：期望序号与当前最高序号不符即拒绝（P10），同一标识出现两个写者时后写者失败，交给监督处理。
 * - 常驻追加句柄（数量超过上限时按最近最少使用关闭），追加不再整读文件（此前每次追加都读一遍全文件，O(n²)）。
 * - 组提交：写入在 lock 内完成，fsync 在 lock 外、syncLock 内执行；fsync 进行期间到达的写入会被下一次 fsync 一并覆盖，
 *   并发写者只付一次 fsync。persistAll 一批事件一次写入、一次 fsync。
 * - v1 日志（无文件头）首次打开时原子迁移为 v2，序号按位置从 1 编号。
 *
 * 锁顺序：syncLock → lock；存储级的 mutex 从不与日志的锁嵌套持有（LRU 关闭句柄在存储锁之外进行）。
 */
package cactor_persistence

import std.collection.*
import std.fs.*
import std.io.{SeekPosition}
import std.sync.*
import cactor_foundation.hashing.{crc32}
import cactor_foundation.logging.{Logger, Logging}

let log_journal: Logger = Logging.logger("cactor_persistence.journal")

let JOURNAL_MAGIC: Array<UInt8> = "CAJRNL02".toArray()
// 文件头的定长部分：魔数 8 + deletedTo 8 + 标识长度 4
let JOURNAL_HEADER_FIXED: Int64 = 20
let RECORD_HEADER_SIZE: Int64 = 8
// 负载至少包含 8 字节序号
let MIN_PAYLOAD_SIZE: Int64 = 8
// deleteTo 的删除水位记在独立的 .del 文件里（原子替换），不再每次重写整个日志：
// 旧文件没有这个文件，读到的是日志头里的 deletedTo；旧版本不认识它，但扩展名不以 .journal 结尾，
// persistenceIds 扫描和记录解析都不会把它误当成数据
let DELETE_MARKER_SUFFIX: String = ".del"
let DELETE_MARKER_MAGIC: String = "CADEL02"
// 已删记录占比过半且文件超过该大小时，才做一次惰性压缩重写回收空间
let COMPACT_THRESHOLD_BYTES: Int64 = 256 * 1024
// P2-5：replay 读放大的修复。每次 replay 都 File.readFrom 整个日志（大日志 + 频繁读恢复 = O(文件大小)）。
// 每 SCAN_INDEX_STRIDE 条记录记一个 (序号, 偏移) 锚点；replay 时 seek 到 fromSeq 之前的最近锚点，只读一段。
// 记录是变长的，不能按序号直接算偏移，所以需要稀疏索引；stride 越小越省读、内存越多（每 1024 条一个锚点）。
// 小于此字节数的日志直接整读（seek 打开文件的开销不划算，也保持小日志的简单路径）。
let SCAN_INDEX_STRIDE: Int64 = 1024
let SCAN_INDEX_MIN_BYTES: Int64 = 1024 * 1024
// 累计"replay 实际读取的字节数"（回归测试据此证明不再整文件读入）
let journalReplayBytes = AtomicInt64(0)

/**
 * 进程内日志版本号：同一路径的任一 JournalFile（可能属于不同 FileEventStore 实例）写入后递增，
 * 其他实例据此发现"文件被本进程里的别人改过"，从而不必每次 append 都 stat 一次文件。
 * 局限（有意为之）：其他进程的写入只在打开/恢复（或本进程第一次访问该日志）时可见；
 * 跨进程同一标识的双写本来就不受支持（期望序号校验不是跨进程原子的），由 fencing / 租约保护。
 */
let journalVersionLock = Mutex()
let journalVersions = HashMap<String, Int64>()
// 进程内累计 stat 次数：回归测试据此证明 append 不再触发 stat
let journalStatCounter = AtomicInt64(0)

func journalVersionOf(path: String): Int64 {
    synchronized(journalVersionLock) {
        journalVersions.get(path) ?? 0
    }
}

func bumpJournalVersion(path: String): Int64 {
    synchronized(journalVersionLock) {
        let v = (journalVersions.get(path) ?? 0) + 1
        journalVersions[path] = v
        v
    }
}

/**
 * 追加时期望序号与日志当前最高序号不符（P10）：同一持久化标识有两个写者，或写者的状态已过期。
 * 事件没有写入；写者应停止或重启后从日志恢复
 */
public class JournalConflictException <: PersistenceException {
    public let persistenceId: String
    public let expectedSequenceNr: Int64
    public let actualSequenceNr: Int64

    public init(persistenceId: String, expectedSequenceNr: Int64, actualSequenceNr: Int64) {
        super("日志 ${persistenceId} 序号冲突：写者以为当前最高序号是 ${expectedSequenceNr}，实际是 ${actualSequenceNr}（同一标识有两个写者？）")
        this.persistenceId = persistenceId
        this.expectedSequenceNr = expectedSequenceNr
        this.actualSequenceNr = actualSequenceNr
    }
}

// ---------------- 编码 ----------------

func putU32(out: Array<UInt8>, pos: Int64, v: Int64): Unit {
    out[pos] = UInt8((v >> 24) & 0xFF)
    out[pos + 1] = UInt8((v >> 16) & 0xFF)
    out[pos + 2] = UInt8((v >> 8) & 0xFF)
    out[pos + 3] = UInt8(v & 0xFF)
}

func getU32(data: Array<UInt8>, pos: Int64): Int64 {
    (Int64(data[pos]) << 24) | (Int64(data[pos + 1]) << 16) | (Int64(data[pos + 2]) << 8) | Int64(data[pos + 3])
}

func getI64(data: Array<UInt8>, pos: Int64): Int64 {
    var v: Int64 = 0
    for (i in 0..8) {
        v = (v << 8) | Int64(data[pos + i])
    }
    v
}

func journalHeader(deletedTo: Int64, persistenceId: String): Array<UInt8> {
    let id = persistenceId.toArray()
    let out = Array<UInt8>(JOURNAL_HEADER_FIXED + id.size, repeat: 0)
    JOURNAL_MAGIC.copyTo(out, 0, 0, JOURNAL_MAGIC.size)
    for (i in 0..8) {
        out[8 + i] = UInt8((deletedTo >> (56 - 8 * i)) & 0xFF)
    }
    putU32(out, 16, id.size)
    id.copyTo(out, 0, JOURNAL_HEADER_FIXED, id.size)
    out
}

/** 文件头的结束位置；文件头不完整时为 None（调用方已确认魔数） */
func journalHeaderEnd(content: Array<UInt8>): Option<Int64> {
    if (content.size < JOURNAL_HEADER_FIXED) {
        return None
    }
    let end = JOURNAL_HEADER_FIXED + getU32(content, 16)
    if (end > content.size) { None } else { Some(end) }
}

/** 文件头里的持久化标识（文件名是哈希时用它取回原标识） */
func journalIdOf(path: String): Option<String> {
    try {
        let content = File.readFrom(path)
        if (!hasJournalMagic(content)) {
            return None
        }
        match (journalHeaderEnd(content)) {
            case Some(end) => Some(String.fromUtf8(content[JOURNAL_HEADER_FIXED..end]))
            case None => None
        }
    } catch (_: Exception) {
        None
    }
}

func hasJournalMagic(content: Array<UInt8>): Bool {
    if (content.size < JOURNAL_MAGIC.size) {
        return false
    }
    for (i in 0..JOURNAL_MAGIC.size) {
        if (content[i] != JOURNAL_MAGIC[i]) {
            return false
        }
    }
    true
}

/** 文件头没写完（创建文件的那次写入被中断）：内容是魔数的前缀，或魔数完整但文件头不完整 */
func isTornHeader(content: Array<UInt8>): Bool {
    if (hasJournalMagic(content)) {
        return journalHeaderEnd(content).isNone()
    }
    if (content.size >= JOURNAL_MAGIC.size) {
        return false
    }
    let n = content.size
    for (i in 0..n) {
        if (content[i] != JOURNAL_MAGIC[i]) {
            return false
        }
    }
    true
}

func encodeJournalRecord(seq: Int64, e: Event): Array<UInt8> {
    let w = RecordWriter()
        .putInt64(seq)
        .putString(e.getEventId())
        .putString(e.getActorId())
        .putString(e.getEventType())
        .putString(e.getEventData())
        .putInt64(e.getTimestamp())
    let tags = e.getTags()
    w.putInt64(tags.size)
    for (t in tags) {
        w.putString(t)
    }
    let payload = w.payload()
    let out = Array<UInt8>(RECORD_HEADER_SIZE + payload.size, repeat: 0)
    putU32(out, 0, payload.size)
    putU32(out, 4, Int64(crc32(payload)))
    payload.copyTo(out, 0, RECORD_HEADER_SIZE, payload.size)
    out
}

func decodeJournalPayload(payload: Array<UInt8>): EventEnvelope {
    let r = RecordReader(payload)
    let seq = r.getInt64()
    let eventId = r.getString()
    let owner = r.getString()
    let eventType = r.getString()
    let eventData = r.getString()
    let ts = r.getInt64()
    let n = r.getInt64()
    if (n < 0 || n > payload.size) {
        throw PersistenceCorruptionException("tags 个数非法：${n}")
    }
    let tags = Array<String>(n, { _ => r.getString() })
    EventEnvelope(owner, seq, BasicEvent(eventId, owner, eventType, eventData, ts, tags))
}

/** pos 处是否是一条完整且 CRC 正确的记录：Some((序号, 下一条的位置)) */
func recordAt(content: Array<UInt8>, pos: Int64, end: Int64): Option<(Int64, Int64)> {
    if (pos + RECORD_HEADER_SIZE > end) {
        return None
    }
    let len = getU32(content, pos)
    let start = pos + RECORD_HEADER_SIZE
    if (len < MIN_PAYLOAD_SIZE || start + len > end) {
        return None
    }
    if (Int64(crc32(content, start, start + len)) != getU32(content, pos + 4)) {
        return None
    }
    Some((getI64(content, start), start + len))
}

/** 扫描结果：deletedTo、最高序号、文件头结束位置、有效长度、是否有残缺尾部、稀疏锚点 */
struct JournalScan {
    let deletedTo: Int64
    let highestSeq: Int64
    let headerEnd: Int64
    let validLength: Int64
    let tornTail: Bool
    // 每 SCAN_INDEX_STRIDE 条一个 (序号, 记录起始偏移)；用于 replay 时 seek 到附近而不是整读
    let anchors: Array<(Int64, Int64)>
    // P2-5：标签 -> 拥有该标签的最高序号（供跨标识标签查询剪枝）
    let tagHighest: HashMap<String, Int64>

    init(deletedTo: Int64, highestSeq: Int64, headerEnd: Int64, validLength: Int64, tornTail: Bool,
        anchors: Array<(Int64, Int64)>, tagHighest: HashMap<String, Int64>) {
        this.deletedTo = deletedTo
        this.highestSeq = highestSeq
        this.headerEnd = headerEnd
        this.validLength = validLength
        this.tornTail = tornTail
        this.anchors = anchors
        this.tagHighest = tagHighest
    }
}

/**
 * 校验整个 v2 日志。第一条无效记录之后若还能找到完整记录，说明是中间损坏而不是尾部残缺：抛异常，不截断。
 *
 * deletedTo 可能大于文件里首条记录的序号：deleteTo 不再重写文件，已删除的记录仍物理存在（从 1 开始连续）；
 * 旧格式（重写过的）则从 deletedTo + 1 开始。两种都接受，但之后的记录必须连续。
 */
func scanJournal(content: Array<UInt8>, path: String, deletedTo: Int64): JournalScan {
    let headerEnd = journalHeaderEnd(content).getOrThrow()
    var highest = deletedTo
    var pos = headerEnd
    var lastSeq: Int64 = 0
    let end = content.size
    let anchors = ArrayList<(Int64, Int64)>()
    var sinceAnchor: Int64 = 0
    // P2-5：标签索引（与扫描同一次遍历顺带建立，无额外 IO）
    let tagHighest = HashMap<String, Int64>()
    while (pos < end) {
        match (recordAt(content, pos, end)) {
            case Some((seq, next)) =>
                if (lastSeq == 0) {
                    if (seq < 1 || seq > deletedTo + 1) {
                        throw PersistenceCorruptionException(
                            "日志 ${path} 在偏移 ${pos} 处序号不连续：首条记录 ${seq}，删除水位 ${deletedTo}")
                    }
                } else if (seq != lastSeq + 1) {
                    throw PersistenceCorruptionException(
                        "日志 ${path} 在偏移 ${pos} 处序号不连续：期望 ${lastSeq + 1}，实际 ${seq}")
                }
                // 稀疏索引：每条记录起点都可能成为锚点，但只每隔 stride 条记一个
                if (sinceAnchor == 0) {
                    anchors.add((seq, pos))
                }
                sinceAnchor++
                if (sinceAnchor >= SCAN_INDEX_STRIDE) {
                    sinceAnchor = 0
                }
                // P2-5：解码负载里的标签（scanJournal 只在加载时跑一次，解码开销可接受）
                let payload = content[pos + RECORD_HEADER_SIZE..pos + RECORD_HEADER_SIZE + recordPayloadLen(content, pos)]
                let env = decodeJournalPayload(payload)
                for (t in env.event.getTags()) {
                    let cur = tagHighest.get(t) ?? 0
                    if (seq > cur) {
                        tagHighest[t] = seq
                    }
                }
                lastSeq = seq
                if (seq > highest) {
                    highest = seq
                }
                pos = next
            case None =>
                var q = pos + 1
                while (q + RECORD_HEADER_SIZE <= end) {
                    if (recordAt(content, q, end).isSome()) {
                        throw PersistenceCorruptionException(
                            "日志 ${path} 在偏移 ${pos} 处损坏，偏移 ${q} 处仍有完整记录：拒绝截断，请人工处理（已确认的事件不能静默丢弃）")
                    }
                    q++
                }
                return JournalScan(deletedTo, highest, headerEnd, pos, true, anchors.toArray(), tagHighest)
        }
    }
    // 有物理记录却都早于删除水位：删除水位声称删掉的事件从未存在，按损坏处理（否则后续 append 会制造空洞）
    if (lastSeq > 0 && lastSeq < deletedTo) {
        throw PersistenceCorruptionException(
            "日志 ${path} 的删除水位 ${deletedTo} 超过最后一条记录 ${lastSeq}，拒绝继续")
    }
    JournalScan(deletedTo, highest, headerEnd, pos, false, anchors.toArray(), tagHighest)
}

/** 记录的负载长度（recordAt 已验证 CRC，这里只重读长度字段） */
func recordPayloadLen(content: Array<UInt8>, pos: Int64): Int64 {
    getU32(content, pos)
}

/** v1 日志（无文件头，[长度][eventId, actorId, eventType, eventData, ts]）转为 v2 内容，序号按位置从 1 编号 */
func migrateLegacyContent(content: Array<UInt8>, persistenceId: String): (Array<UInt8>, Int64) {
    let (records, _) = splitRecords(content)
    let out = ArrayList<UInt8>(journalHeader(0, persistenceId))
    var seq: Int64 = 0
    for (payload in records) {
        let r = RecordReader(payload)
        let eventId = r.getString()
        let owner = r.getString()
        let eventType = r.getString()
        let eventData = r.getString()
        let ts = r.getInt64()
        seq++
        out.add(all: encodeJournalRecord(seq, BasicEvent(eventId, owner, eventType, eventData, ts)))
    }
    (out.toArray(), seq)
}

/** 解码 [start, end) 中序号在 [fromSeq, toSeq] 的记录（重放时仍校验 CRC，发现磁盘静默损坏） */
func decodeRange(content: Array<UInt8>, start: Int64, end: Int64, fromSeq: Int64, toSeq: Int64, path: String): Array<EventEnvelope> {
    let out = ArrayList<EventEnvelope>()
    var pos = start
    while (pos < end) {
        match (recordAt(content, pos, end)) {
            case Some((seq, next)) =>
                if (seq > toSeq) {
                    break
                }
                if (seq >= fromSeq) {
                    out.add(decodeJournalPayload(content[pos + RECORD_HEADER_SIZE..next]))
                }
                pos = next
            case None => throw PersistenceCorruptionException("日志 ${path} 在偏移 ${pos} 处损坏（重放时 CRC 校验失败）")
        }
    }
    out.toArray()
}

// ---------------- 单个日志文件 ----------------

let journalUseTick = AtomicInt64(0)

class JournalFile {
    let persistenceId: String
    let path: String
    private let dir: String
    private let sync: Bool
    // 跨进程写安全（P1-20/P1-21）：开启后每次读写临界区先取同一目录上的文件锁，
    // 并在锁内按磁盘大小/删除水位重载，保证"读最高序号 → 校验 → 写"跨进程串行、
    // 以及压缩替换 inode 后其他进程的追加句柄能重新指向新文件。默认关闭以保持 1.x 热路径。
    private let crossProcessLock: Bool
    private let openHandles: AtomicInt64
    let lock = Mutex()
    private let syncLock = Mutex()
    private var handle: Option<File> = None
    // fsync 进行中被关闭的句柄：等 fsync 结束再真正关闭（fsync 用的 fd 不能被提前关掉或复用）
    private let retired = ArrayList<File>()
    private var syncing = false
    private var loaded = false
    private var highestSeq: Int64 = 0
    private var deletedTo: Int64 = 0
    private var headerEnd: Int64 = 0
    // 文件有效长度（含文件头）；0 表示文件不存在
    private var length: Int64 = 0
    // 上次加载/写入时的进程内版本号：只比较版本号即可发现本进程内其他实例的写入，无需每次 stat
    private var seenVersion: Int64 = 0
    // 组提交：写入代数与已落盘代数
    private var writeGen: Int64 = 0
    private var syncedGen: Int64 = 0
    // P2-5：稀疏锚点（每 SCAN_INDEX_STRIDE 条一个 (序号, 偏移)），replay 时据此 seek 到 fromSeq 附近
    private var anchors: Array<(Int64, Int64)> = Array<(Int64, Int64)>()
    // P2-5：标签 -> 拥有该标签的最高序号（首次按需全量扫描本文件建立，之后随追加维护）。
    // 记"最高序号"而非布尔：deleteTo 后若最高带标签序号 ≤ 删除水位，可确定该标签已无事件，从索引剔除。
    private var tagHighest = HashMap<String, Int64>()
    var lastUse: Int64 = 0

    init(persistenceId: String, path: String, dir: String, sync: Bool, openHandles: AtomicInt64,
        crossProcessLock: Bool) {
        this.persistenceId = persistenceId
        this.path = path
        this.dir = dir
        this.sync = sync
        this.openHandles = openHandles
        this.crossProcessLock = crossProcessLock
    }

    func hasOpenHandle(): Bool {
        synchronized(lock) { handle.isSome() }
    }

    // ---- 以下 private 函数都在 lock 内调用 ----

    /** 跨进程写锁路径：与数据文件同目录，扩展名不以 .journal 结尾，不会被 persistenceIds 扫到 */
    private func crossLockPath(): String {
        "${path}.wlock"
    }

    /** 删除水位快照；标记损坏时返回 -1（触发重载，由 reload 抛出真正的损坏异常） */
    private func peekDeleteMarker(): Int64 {
        try {
            readDeleteMarker()
        } catch (_: Exception) {
            -1
        }
    }

    /**
     * 跨进程模式：在文件锁内按磁盘实际状态刷新缓存（P1-20/P1-21）。
     * 进程内版本号只覆盖本进程其他实例；别的进程追加或压缩（rename 替换 inode）后，
     * 本实例缓存的大小/最高序号/删除水位会陈旧。以"磁盘大小 + 删除水位"与缓存不一致为信号重扫描，
     * 使下一次 append 的期望序号校验基于最新内容，且压缩后追加句柄重新指向新文件。
     * 调用方必须已持有 lock 与跨进程写锁。
     */
    private func refreshIfChanged(): Unit {
        let disk = diskSize()
        let marker = peekDeleteMarker()
        if (loaded && disk == length && marker == deletedTo) {
            return
        }
        reload(disk)
        seenVersion = journalVersionOf(path)
    }

    private func diskSize(): Int64 {
        journalStatCounter.fetchAdd(1)
        if (exists(path)) { FileInfo(path).size } else { 0 }
    }

    /** 删除标记文件：deleteTo 只原子写这里，不改写日志本体 */
    private func deleteMarkerPath(): String {
        "${path}${DELETE_MARKER_SUFFIX}"
    }

    /** 删除水位（没有标记文件时为 0）；标记损坏时拒绝读取，宁可不可用也不让已删事件复活 */
    private func readDeleteMarker(): Int64 {
        let p = deleteMarkerPath()
        if (!exists(p)) {
            return 0
        }
        let (records, _) = splitRecords(File.readFrom(p))
        if (records.isEmpty()) {
            throw PersistenceCorruptionException("删除标记损坏：${p}")
        }
        let r = RecordReader(records[0])
        let magic = r.getString()
        let id = r.getString()
        let v = r.getInt64()
        if (magic != DELETE_MARKER_MAGIC || id != persistenceId || v < 0) {
            throw PersistenceCorruptionException("删除标记内容非法：${p}")
        }
        v
    }

    private func writeDeleteMarker(upTo: Int64): Unit {
        writeFileAtomically(deleteMarkerPath(),
            RecordWriter().putString(DELETE_MARKER_MAGIC).putString(persistenceId).putInt64(upTo).toRecord(), sync)
    }

    /**
     * 首次使用，或本进程内其他实例写过该日志时重新扫描。
     * 版本号比较在锁内、无系统调用；stat 只在打开/恢复时发生（N 个标识、每个若干事件的追加不再逐次 stat）。
     */
    private func ensureLoaded(): Unit {
        let v = journalVersionOf(path)
        if (loaded && v == seenVersion) {
            return
        }
        reload(diskSize())
        seenVersion = v
    }

    private func reload(disk: Int64): Unit {
        closeHandle()
        loaded = false
        highestSeq = 0
        deletedTo = 0
        headerEnd = 0
        length = 0
        anchors = Array<(Int64, Int64)>()
        tagHighest = HashMap<String, Int64>()
        syncedGen = writeGen
        if (disk == 0) {
            // 数据文件不存在 = 日志已被整体删除；遗留的删除标记一并清掉，下次创建从序号 1 开始
            if (exists(deleteMarkerPath())) {
                try {
                    remove(deleteMarkerPath())
                } catch (_: Exception) {
                    // 清理失败不影响正确性：下次创建时会再试
                }
            }
            loaded = true
            return
        }
        var content = File.readFrom(path)
        if (!hasJournalMagic(content)) {
            if (isTornHeader(content)) {
                // 创建文件的那次写入没完成：其中不可能有已确认的事件
                log_journal.warn("日志 ${path} 文件头残缺（${content.size} 字节），按空日志处理")
                remove(path)
                loaded = true
                return
            }
            let (migrated, n) = migrateLegacyContent(content, persistenceId)
            writeFileAtomically(path, migrated, sync)
            log_journal.info("日志 ${path} 由 v1 格式迁移为 v2：${n} 条事件")
            content = migrated
        }
        // 删除水位取"日志头（旧格式写在这里）"与"独立标记（新格式）"的较大值
        let headerDeleted = getI64(content, JOURNAL_MAGIC.size)
        let effectiveDeleted = max(headerDeleted, readDeleteMarker())
        let scan = scanJournal(content, path, effectiveDeleted)
        if (scan.tornTail) {
            log_journal.warn("日志 ${path} 尾部残缺 ${content.size - scan.validLength} 字节（未确认的写入），截断到 ${scan.validLength}")
            let f = File(path, OpenMode.ReadWrite)
            try {
                f.setLength(scan.validLength)
                if (sync) {
                    fsyncFile(f, path)
                }
            } finally {
                f.close()
            }
        }
        deletedTo = scan.deletedTo
        highestSeq = scan.highestSeq
        headerEnd = scan.headerEnd
        length = scan.validLength
        anchors = scan.anchors
        tagHighest = scan.tagHighest
        loaded = true
    }

    private func openHandle(): File {
        match (handle) {
            case Some(f) => f
            case None =>
                let f = File(path, OpenMode.Append)
                handle = Some(f)
                openHandles.fetchAdd(1)
                f
        }
    }

    /** 关闭追加句柄：还有未落盘的写入时先 fsync；fsync 进行中则推迟到它结束 */
    private func closeHandle(): Unit {
        if (let Some(f) <- handle) {
            if (sync && writeGen > syncedGen) {
                fsyncFile(f, path)
                syncedGen = writeGen
            }
            handle = None
            openHandles.fetchSub(1)
            if (syncing) {
                retired.add(f)
            } else {
                f.close()
            }
        }
    }

    /**
     * 在本实例的 lock 内执行临界区；跨进程模式还持有同目录文件锁，并在真正执行前刷新缓存。
     * 保证跨进程的"读最高序号 → 校验 → 写"是串行的，且压缩替换文件后能重新对齐磁盘。
     */
    private func withDiskLock<T>(body: () -> T): T {
        if (!crossProcessLock) {
            return body()
        }
        let p = crossLockPath()
        let owner = acquireDurableLock(p)
        try {
            refreshIfChanged()
            body()
        } finally {
            releaseDurableLock(p, owner)
        }
    }

    // ---- 对外操作 ----

    func highestSequenceNr(): Int64 {
        synchronized(lock) {
            withDiskLock({ =>
                if (!crossProcessLock) {
                    ensureLoaded()
                }
                highestSeq
            })
        }
    }

    /** P2-5：本日志是否可能拥有带 tag 的可见事件（保守：true 表示"可能有"，false 表示"确定没有"） */
    func hasTag(tag: String): Bool {
        synchronized(lock) {
            withDiskLock({ =>
                if (!crossProcessLock) {
                    ensureLoaded()
                }
                tagHighest.contains(tag)
            })
        }
    }

    /** 追加；expectedSeq 为 None 时不校验（旧的 saveEvent 语义）。返回追加后的最高序号，返回时已落盘（sync 时） */
    func append(events: Array<Event>, expectedSeq: Option<Int64>): Int64 {
        let (myGen, newHighest, created, noop) = synchronized(lock) {
            withDiskLock({ =>
                if (!crossProcessLock) {
                    ensureLoaded()
                }
                if (let Some(exp) <- expectedSeq) {
                    if (exp != highestSeq) {
                        throw JournalConflictException(persistenceId, exp, highestSeq)
                    }
                }
                if (events.isEmpty()) {
                    // 空追加不写；用 noop 标记，避免在闭包里 return 影响返回类型
                    return (Int64(0), highestSeq, false, true)
                }
                let buf = ArrayList<UInt8>()
                let created = length == 0
                if (created) {
                    let header = journalHeader(deletedTo, persistenceId)
                    headerEnd = header.size
                    buf.add(all: header)
                }
                var seq = highestSeq
                for (e in events) {
                    seq++
                    // P2-5：新记录也可能成为稀疏锚点（首条必记，之后每 stride 条一个，与 scanJournal 一致）
                    let due = anchors.isEmpty() ||
                        seq - anchors[anchors.size - 1][0] >= SCAN_INDEX_STRIDE
                    if (due) {
                        let grown = ArrayList<(Int64, Int64)>(anchors)
                        grown.add((seq, length + buf.size))
                        anchors = grown.toArray()
                    }
                    // P2-5：标签索引随追加维护
                    for (t in e.getTags()) {
                        let cur = tagHighest.get(t) ?? 0
                        if (seq > cur) {
                            tagHighest[t] = seq
                        }
                    }
                    buf.add(all: encodeJournalRecord(seq, e))
                }
                let bytes = buf.toArray()
                try {
                    let f = openHandle()
                    f.write(bytes)
                    f.flush()
                } catch (e: Exception) {
                    // 可能留下半条记录：下次使用时按尾部残缺重新扫描
                    loaded = false
                    closeHandle()
                    throw PersistenceException("写入日志 ${path} 失败", e)
                }
                highestSeq = seq
                length += bytes.size
                writeGen++
                lastUse = journalUseTick.fetchAdd(1)
                // 本实例已是最新：同步版本号，下一次 ensureLoaded 不必 stat
                seenVersion = bumpJournalVersion(path)
                (writeGen, seq, created, false)
            })
        }
        if (noop) {
            return newHighest
        }
        if (sync) {
            groupSync(myGen)
            if (created) {
                syncDirectory(dir)
            }
        }
        newHighest
    }

    /**
     * 组提交：myGen 已被某次 fsync 覆盖就直接返回；否则由本线程执行一次 fsync，覆盖到当前为止的全部写入。
     * fsync 在 lock 之外进行，期间其他写者可以继续写入（它们由下一次 fsync 覆盖）
     */
    private func groupSync(myGen: Int64): Unit {
        synchronized(syncLock) {
            let (target, h) = synchronized(lock) {
                if (syncedGen >= myGen) {
                    return
                }
                syncing = true
                (writeGen, handle)
            }
            var ok = false
            try {
                if (let Some(f) <- h) {
                    fsyncFile(f, path)
                }
                ok = true
            } finally {
                synchronized(lock) {
                    syncing = false
                    if (ok && target > syncedGen) {
                        syncedGen = target
                    }
                    if (!ok) {
                        // 不知道哪些写入已落盘：下次使用时重新扫描
                        loaded = false
                    }
                    for (f in retired) {
                        f.close()
                    }
                    retired.clear()
                }
            }
        }
    }

    func replay(fromSeq: Int64, toSeq: Int64): Array<EventEnvelope> {
        // 快照当前状态（锁内），实际读取放到锁外，避免长 IO 阻塞写入
        let (start, end, empty, seekFrom, snapshotAnchors) = synchronized(lock) {
            withDiskLock({ =>
                if (!crossProcessLock) {
                    ensureLoaded()
                }
                if (length == 0 || fromSeq > highestSeq || toSeq <= deletedTo || fromSeq > toSeq) {
                    return (Int64(0), Int64(0), true, Int64(0), Array<(Int64, Int64)>())
                }
                // 已删事件可能仍物理存在（deleteTo 只写删除水位），从水位之后开始解码
                let effectiveFrom = max(fromSeq, deletedTo + 1)
                (headerEnd, length, false, anchorOffsetFor(effectiveFrom), anchors)
            })
        }
        if (empty) {
            return Array<EventEnvelope>()
        }
        // P2-5：大日志按稀疏锚点 seek 到 fromSeq 之前的最近记录，只读一段；小日志整读
        let content = readRange(seekFrom, end, end > SCAN_INDEX_MIN_BYTES)
        // 已删事件可能仍物理存在，从水位之后开始解码
        decodeRange(content, 0, min(end - seekFrom, content.size), max(fromSeq, deletedTo + 1), toSeq, path)
    }

    /** 找到序号 ≤ target 的最近锚点偏移；没有锚点时退回文件头（调用方保证 target ≥ deletedTo+1） */
    private func anchorOffsetFor(target: Int64): Int64 {
        if (anchors.isEmpty()) {
            return headerEnd
        }
        var best = headerEnd
        for ((seq, off) in anchors) {
            if (seq <= target) {
                best = off
            } else {
                break
            }
        }
        best
    }

    /**
     * 读取 [from, to) 区间。useSeek 时用随机访问只读这一段（返回内容从 from 开始）；
     * 否则整文件读入并切出 [from, to)。两种路径都计入 journalReplayBytes 供回归断言。
     */
    private func readRange(from: Int64, to: Int64, useSeek: Bool): Array<UInt8> {
        if (!useSeek || from <= 0) {
            let all = File.readFrom(path)
            let hi = min(to, Int64(all.size))
            if (hi <= from) {
                return Array<UInt8>()
            }
            let slice = all[from..hi]
            journalReplayBytes.fetchAdd(Int64(slice.size))
            return slice
        }
        let f = File(path, OpenMode.Read)
        try {
            f.seek(SeekPosition.Begin(from))
            var remaining = to - from
            let out = ArrayList<UInt8>()
            let buf = Array<UInt8>(64 * 1024, repeat: 0)
            while (remaining > 0) {
                let want = if (remaining < Int64(buf.size)) { remaining } else { Int64(buf.size) }
                let chunk = Array<UInt8>(want, repeat: 0)
                let n = f.read(chunk)
                if (n <= 0) {
                    break
                }
                for (i in 0..n) {
                    out.add(chunk[i])
                }
                remaining -= n
            }
            let bytes = out.toArray()
            journalReplayBytes.fetchAdd(Int64(bytes.size))
            bytes
        } finally {
            f.close()
        }
    }

    /**
     * 删除序号 ≤ toSeq 的事件（最高序号保留，对标 Akka deleteMessages(toSequenceNr)）。
     *
     * 不再整文件重写：把删除水位原子写进独立的 .del 文件（临时文件 + rename + fsync），读取/重放时跳过。
     * 只有已删部分超过阈值（大文件且删掉过半）才做一次惰性压缩重写回收空间。任何时刻 kill -9：
     * 标记要么是旧的要么是新的，日志本体的已确认事件不会因此丢失。
     */
    func deleteTo(toSeq: Int64): Unit {
        synchronized(syncLock) {
            synchronized(lock) {
                withDiskLock({ =>
                    if (!crossProcessLock) {
                        ensureLoaded()
                    }
                    let upTo = min(toSeq, highestSeq)
                    if (upTo <= deletedTo) {
                        return
                    }
                    writeDeleteMarker(upTo)
                    deletedTo = upTo
                    // P2-5：某标签的最高带标签序号 ≤ 删除水位时，该标签已无可见事件，从索引剔除
                    tagHighest.removeIf({ _, hi => hi <= upTo })
                    seenVersion = bumpJournalVersion(path)
                    compactIfNeeded()
                })
            }
        }
    }

    /** 已删记录占比过半且文件足够大时才重写；调用方已持有 syncLock 与 lock */
    private func compactIfNeeded(): Unit {
        if (length <= COMPACT_THRESHOLD_BYTES || highestSeq <= 0) {
            return
        }
        let live = highestSeq - deletedTo
        if (live * 2 >= highestSeq) {
            return
        }
        // 压缩会重写整个文件：先确认磁盘内容没有被别的进程追加过（否则按缓存长度重写会截掉它们）。
        // 这是低频路径，多做一次 stat 不影响追加热路径。
        let disk = diskSize()
        if (disk != length) {
            reload(disk)
            seenVersion = journalVersionOf(path)
            return
        }
        let content = File.readFrom(path)
        let header = journalHeader(deletedTo, persistenceId)
        let out = ArrayList<UInt8>(header)
        var pos = headerEnd
        while (pos < length) {
            match (recordAt(content, pos, length)) {
                case Some((seq, next)) =>
                    if (seq > deletedTo) {
                        out.add(all: content[pos..next])
                    }
                    pos = next
                case None => throw PersistenceCorruptionException("日志 ${path} 在偏移 ${pos} 处损坏，压缩中止")
            }
        }
        closeHandle()
        let bytes = out.toArray()
        writeFileAtomically(path, bytes, sync)
        headerEnd = header.size
        length = bytes.size
        syncedGen = writeGen
        // 保留 .del 文件：内容与刚写入的日志头一致，崩溃在任何一步结果都相同
        seenVersion = bumpJournalVersion(path)
        log_journal.info("日志 ${path} 惰性压缩：删除水位 ${deletedTo}，剩余 ${live} 条")
    }

    /** 删除整个日志（旧 deleteEvents 语义：连同最高序号一起清除） */
    func deleteAll(): Unit {
        synchronized(syncLock) {
            synchronized(lock) {
                withDiskLock({ =>
                    closeHandle()
                    if (exists(path)) {
                        remove(path)
                        if (sync) {
                            syncDirectory(dir)
                        }
                    }
                    // 先删数据文件再删标记：中间崩溃时下次打开看到"无数据文件 + 有标记"会清掉标记，不会复活事件
                    if (exists(deleteMarkerPath())) {
                        remove(deleteMarkerPath())
                        if (sync) {
                            syncDirectory(dir)
                        }
                    }
                    highestSeq = 0
                    deletedTo = 0
                    length = 0
                    loaded = true
                    seenVersion = bumpJournalVersion(path)
                })
            }
        }
    }

    /** 关闭追加句柄（LRU 淘汰或存储关闭）；未落盘的写入先 fsync */
    func release(): Unit {
        synchronized(lock) {
            closeHandle()
        }
    }
}
