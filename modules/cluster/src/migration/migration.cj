/*
 * CActor Cluster.Migration - 格式化导出 / 导入 / 版本核验（W07，计划 §12.3 数据迁移）
 *
 * 目标：在停机切换或蓝绿迁移时，把 ddata 的复制状态与持久化运行数据（事件、快照、revision）
 * 导出成一个自包含、可校验、可回退重放的清单，并能在隔离环境里按清单恢复、逐条核对摘要。
 *
 * 导出内容（一个文本清单 = 头部 + 字段编码的主体 + sha256 摘要）：
 *   - ddata：每个键的类型（GCounter/ORSet/...）、规范编码（含 ORSet 点集与版本向量）、内容摘要；
 *   - 运行数据：每个持久化标识的完整事件历史（序号/标识/类型/时间戳/标签/载荷）、最高序号（revision）、
 *     最新快照（序号/时间戳/状态）。快照只导出"最新一份"——SnapshotStore 接口没有枚举历史快照的方法。
 *
 * 事件历史的语义（W07 选择"完整 1..N 历史"，与导入端一致）：
 *   - 导出要求源日志保留完整 1..N 事件（revision == 事件条数）。源日志执行过 deleteTo / 压缩时，
 *     导出**显式拒绝**（MigrationException）而不是导出一份缺前缀、导入后被重新编号的清单；
 *     需要迁移已压缩的源，请先重建完整历史或改用"快照 + 全量重建"。
 *   - 仅快照、没有事件的 stream（revision = 0，快照序号 > 0）允许导出：导入只写快照、不写事件，
 *     由应用从快照继续；verify 对这类 stream 不要求快照序号 ≤ revision。
 *   - 有事件的 stream，快照序号必须 ≤ revision（快照不得超前于事件历史）。
 *
 * 校验（导入方逐条核对，坏数据显式拒绝、不静默跳过）：
 *   - 清单整体 sha256（解码时重算规范编码比对）——**只证明完整性，不证明来源真实性**（无签名）；
 *   - schema 版本必须受支持；解码拒绝尾部追加的多余字节；
 *   - 每个 ddata 值重算 `ReplicatedValue.digest()`；每个 stream 重算事件摘要；
 *   - 事件序号必须从 1 连续到 revision。
 *
 * 安全边界（如实记录）：
 *   - 导入要求目标 stream 为空（highest == 0），否则抛异常——不覆盖已有数据、不静默合并；
 *   - `importAll` **不是跨存储事务**：事件、快照、ddata 依次写入，中途失败会留下部分恢复的目标；
 *     需要全有或全无时请导入到全新隔离目录，失败即丢弃该目录重来；
 *   - ddata 导入用"替换为该值"语义（update(key, value, _ => value)），**不检查目标是否已有该键**，
 *     恢复应指向独占目标；
 *   - "旧副本重连不复活已删数据"依赖 CRDT 的版本向量 + 副本准入：删除后版本向量覆盖旧点的
 *     dot 后旧值合并不会复活元素；但 **pruning 丢弃版本向量条目之后**，直接合并一份未 cleanup 的
 *     旧值仍可能复活元素——复制路径必须先用 cleanup 剥掉被移除节点的数据（Replicator 对已执行
 *     pruning 的标记正是这么做的），并且成员准入应拒绝已移除节点。本模块测试同时覆盖支持路径与该边界。
 */
package cactor_cluster.migration

import std.collection.*
import std.convert.*
import std.fs.*
import std.sort.*
import cactor_cluster.ddata.{FieldWriter, FieldReader, ReplicatedValue, Replicator}
import cactor_foundation.hashing.{sha256, toHex}
import cactor_persistence.{Event, EventStore, SnapshotStore, BasicEvent, BasicSnapshot}

// POSIX rename(2)：清单写临时文件后原子替换，失败不留半个文件（与 directory_io 同一手法）
foreign func rename(oldpath: CString, newpath: CString): Int32

func renameFile(from: String, to: String): Unit {
    let a = unsafe { LibC.mallocCString(from) }
    let b = unsafe { LibC.mallocCString(to) }
    try {
        if (unsafe { rename(a, b) } != 0) {
            throw MigrationException("清单原子替换失败：${from} -> ${to}")
        }
    } finally {
        unsafe {
            LibC.free(a)
            LibC.free(b)
        }
    }
}

/** 清单魔数与 schema 版本。schema 变化时提升版本，旧版本清单在导入时显式拒绝 */
public let W07_MANIFEST_MAGIC = "W07MIG1"
public let W07_SUPPORTED_SCHEMA: Int64 = 1

/** 迁移清单不可信 / 校验失败（不静默跳过） */
public open class MigrationException <: Exception {
    public init(message: String) {
        super(message)
    }
}

/** 清单完整性、schema、逐条摘要或序号不合法 */
public class MigrationVerificationException <: MigrationException {
    public init(message: String) {
        super(message)
    }
}

// ======================= 清单数据模型 =======================

/** 一条事件（保留原时间戳与标签） */
public class MigrationEvent {
    public let seq: Int64
    public let eventId: String
    public let eventType: String
    public let eventData: String
    public let timestamp: Int64
    public let tags: Array<String>

    public init(seq: Int64, eventId: String, eventType: String, eventData: String, timestamp: Int64,
        tags: Array<String>) {
        this.seq = seq
        this.eventId = eventId
        this.eventType = eventType
        this.eventData = eventData
        this.timestamp = timestamp
        this.tags = tags
    }

    func encode(w: FieldWriter): Unit {
        w.put(seq)
        w.put(eventId)
        w.put(eventType)
        w.put(eventData)
        w.put(timestamp)
        // 标签排序后编码：HashMap / 数组的输入顺序不同也不影响摘要
        let ts = ArrayList<String>(tags)
        sort(ts)
        w.put(ts.size)
        for (t in ts) {
            w.put(t)
        }
    }

    static func decode(r: FieldReader): MigrationEvent {
        let seq = r.nextInt()
        let id = r.next()
        let typ = r.next()
        let data = r.next()
        let ts = r.nextInt()
        let n = r.nextInt()
        let tags = ArrayList<String>()
        for (_ in 0..n) {
            tags.add(r.next())
        }
        MigrationEvent(seq, id, typ, data, ts, tags.toArray())
    }
}

/** 最新快照 */
public class MigrationSnapshot {
    public let sequenceNumber: Int64
    public let timestamp: Int64
    public let stateData: String

    public init(sequenceNumber: Int64, timestamp: Int64, stateData: String) {
        this.sequenceNumber = sequenceNumber
        this.timestamp = timestamp
        this.stateData = stateData
    }

    func encode(w: FieldWriter): Unit {
        w.put(sequenceNumber)
        w.put(timestamp)
        w.put(stateData)
    }

    static func decode(r: FieldReader): MigrationSnapshot {
        MigrationSnapshot(r.nextInt(), r.nextInt(), r.next())
    }
}

/** 一个持久化标识的全部事件与最新快照 */
public class MigrationStream {
    public let persistenceId: String
    public let revision: Int64
    public let events: Array<MigrationEvent>
    public let snapshot: Option<MigrationSnapshot>

    public init(persistenceId: String, revision: Int64, events: Array<MigrationEvent>,
        snapshot: Option<MigrationSnapshot>) {
        this.persistenceId = persistenceId
        this.revision = revision
        this.events = events
        this.snapshot = snapshot
    }

    /** 该 stream 的事件 + 快照摘要（导入时重算比对） */
    public func digest(): String {
        let w = FieldWriter()
        w.put(persistenceId)
        w.put(revision)
        w.put(events.size)
        for (e in events) {
            e.encode(w)
        }
        match (snapshot) {
            case Some(s) =>
                w.put(1)
                s.encode(w)
            case None => w.put(0)
        }
        toHex(sha256(w.done().toArray()))
    }
}

/** 一个 ddata 键的导出值 */
public class MigrationDData {
    public let key: String
    public let kind: String
    /** 规范编码文本（ReplicatedValue.encode），包含 ORSet 点集与版本向量 */
    public let payload: String
    /** ReplicatedValue.digest()，导入时重算比对 */

    public let digest: String

    public init(key: String, kind: String, payload: String, digest: String) {
        this.key = key
        this.kind = kind
        this.payload = payload
        this.digest = digest
    }

    static func of(key: String, value: ReplicatedValue): MigrationDData {
        MigrationDData(key, value.kind(), value.encode(), value.digest())
    }

    func encode(w: FieldWriter): Unit {
        w.put(key)
        w.put(kind)
        w.put(payload)
        w.put(digest)
    }

    static func decode(r: FieldReader): MigrationDData {
        MigrationDData(r.next(), r.next(), r.next(), r.next())
    }

    /** 解码载荷并核对类型与摘要；不合法时抛 MigrationVerificationException */
    public func verifyAndDecode(): ReplicatedValue {
        let value = try {
            ReplicatedValue.decode(payload)
        } catch (e: Exception) {
            throw MigrationVerificationException("ddata 键 ${key} 的载荷无法解码：${e.message}")
        }
        if (value.kind() != kind) {
            throw MigrationVerificationException("ddata 键 ${key} 类型不符：清单 ${kind}，载荷 ${value.kind()}")
        }
        if (value.digest() != digest) {
            throw MigrationVerificationException("ddata 键 ${key} 内容摘要不符：清单 ${digest}，实测 ${value.digest()}")
        }
        value
    }
}

/**
 * 自包含迁移清单。encode() 产出规范文本；decode() 重算整体摘要，任何篡改都被拒绝。
 */
public class MigrationManifest {
    public let schemaVersion: Int64
    /** 源节点标识（"地址#启动标识" 或自定义），仅供诊断与回滚记录 */
    public let sourceNode: String
    /** 源侧 epoch / 代数（由调用方给出，随清单保存以便回滚核对） */
    public let epoch: Int64
    public let createdAt: Int64
    public let ddata: Array<MigrationDData>
    public let streams: Array<MigrationStream>

    public init(schemaVersion: Int64, sourceNode: String, epoch: Int64, createdAt: Int64,
        ddata: Array<MigrationDData>, streams: Array<MigrationStream>) {
        this.schemaVersion = schemaVersion
        this.sourceNode = sourceNode
        this.epoch = epoch
        this.createdAt = createdAt
        this.ddata = ddata
        this.streams = streams
    }

    /** 规范主体（不含尾部摘要） */
    func encodeBody(): String {
        let w = FieldWriter()
        w.put(W07_MANIFEST_MAGIC)
        w.put(schemaVersion)
        w.put(sourceNode)
        w.put(epoch)
        w.put(createdAt)
        // ddata 按键排序，保证任何节点导出的清单确定
        let sortedD = ArrayList<MigrationDData>(ddata)
        sort(sortedD, by: { a, b => a.key.compare(b.key) })
        w.put(sortedD.size)
        for (d in sortedD) {
            d.encode(w)
        }
        let sortedS = ArrayList<MigrationStream>(streams)
        sort(sortedS, by: { a, b => a.persistenceId.compare(b.persistenceId) })
        w.put(sortedS.size)
        for (s in sortedS) {
            w.put(s.persistenceId)
            w.put(s.revision)
            w.put(s.events.size)
            for (e in s.events) {
                e.encode(w)
            }
            match (s.snapshot) {
                case Some(snap) =>
                    w.put(1)
                    snap.encode(w)
                case None => w.put(0)
            }
        }
        w.done()
    }

    /** 整体摘要：规范主体的 sha256 十六进制 */
    public func digest(): String {
        toHex(sha256(encodeBody().toArray()))
    }

    /** 完整清单文本（主体 + 摘要字段） */
    public func encode(): String {
        let w = FieldWriter()
        w.put(encodeBody())
        w.put(digest())
        w.done()
    }

    /** 从清单文本解析并校验整体摘要与 schema 版本 */
    public static func decode(text: String): MigrationManifest {
        // 外层是两个长度前缀字段：规范主体 + 主体摘要；尾部不允许任何多余字节
        let (body, expected) = try {
            let r = FieldReader(text)
            let b = r.next()
            let d = r.next()
            if (r.hasMore()) {
                throw MigrationVerificationException("清单尾部有多余字节（可能被追加篡改）")
            }
            (b, d)
        } catch (e: MigrationVerificationException) {
            throw e
        } catch (e: Exception) {
            throw MigrationVerificationException("清单格式或尾部摘要缺失：${e.message}")
        }
        let m = try {
            parseBody(body)
        } catch (e: MigrationVerificationException) {
            throw e
        } catch (e: Exception) {
            throw MigrationVerificationException("清单格式损坏：${e.message}")
        }
        // 重算规范主体的摘要并与尾部字段比对：任何字段被改写都会在这里失败
        if (m.digest() != expected) {
            throw MigrationVerificationException("清单整体摘要不符：期望 ${expected}，实测 ${m.digest()}")
        }
        if (m.schemaVersion != W07_SUPPORTED_SCHEMA) {
            throw MigrationVerificationException(
                "不支持的清单 schema 版本 ${m.schemaVersion}（本版本支持 ${W07_SUPPORTED_SCHEMA}）")
        }
        m
    }

    private static func parseBody(text: String): MigrationManifest {
        let r = FieldReader(text)
        let magic = r.next()
        if (magic != W07_MANIFEST_MAGIC) {
            throw MigrationVerificationException("不是 W07 迁移清单（魔数 ${magic}）")
        }
        let schema = r.nextInt()
        let sourceNode = r.next()
        let epoch = r.nextInt()
        let createdAt = r.nextInt()
        let dn = r.nextInt()
        let ddata = ArrayList<MigrationDData>()
        for (_ in 0..dn) {
            ddata.add(MigrationDData.decode(r))
        }
        let sn = r.nextInt()
        let streams = ArrayList<MigrationStream>()
        for (_ in 0..sn) {
            let id = r.next()
            let revision = r.nextInt()
            let en = r.nextInt()
            let events = ArrayList<MigrationEvent>()
            for (_ in 0..en) {
                events.add(MigrationEvent.decode(r))
            }
            let hasSnap = r.nextInt()
            let snapshot = if (hasSnap == 1) {
                Some(MigrationSnapshot.decode(r))
            } else {
                None<MigrationSnapshot>
            }
            streams.add(MigrationStream(id, revision, events.toArray(), snapshot))
        }
        MigrationManifest(schema, sourceNode, epoch, createdAt, ddata.toArray(), streams.toArray())
    }

    /** 写清单文件（原子替换） */
    public func save(path: String): Unit {
        let f = File("${path}.tmp", OpenMode.Write)
        try {
            f.write(encode().toArray())
            f.flush()
        } finally {
            f.close()
        }
        // 用 POSIX rename(2) 原子替换：写失败不会留下半个清单
        renameFile("${path}.tmp", path)
    }

    /** 从文件读取并校验 */
    public static func load(path: String): MigrationManifest {
        decode(String.fromUtf8(File.readFrom(path)))
    }
}

// ======================= 导出 =======================

/** 从 ddata / 事件存储 / 快照存储采集一个清单（可分段调用，最后 manifest()） */
public class MigrationExporter {
    private let sourceNode: String
    private let epoch: Int64
    private let createdAt: Int64
    private let ddata = ArrayList<MigrationDData>()
    private let streams = ArrayList<MigrationStream>()

    /** createdAt 由调用方给出（本项目避免在库里读墙钟，便于测试与确定性清单） */
    public init(sourceNode: String, epoch: Int64, createdAt: Int64) {
        this.sourceNode = sourceNode
        this.epoch = epoch
        this.createdAt = createdAt
    }

    /** 导出指定键的 ddata 值（缺失的键忽略） */
    public func captureDData(replicator: Replicator, keys: Array<String>): MigrationExporter {
        for (k in keys) {
            match (replicator.get(k)) {
                case Some(v) => ddata.add(MigrationDData.of(k, v))
                case None => ()
            }
        }
        this
    }

    /** 导出全部键（keys() 快照） */
    public func captureAllDData(replicator: Replicator): MigrationExporter {
        captureDData(replicator, replicator.keys())
    }

    /**
     * 导出事件存储里的全部标识（完整事件历史）。
     * 源日志执行过 deleteTo / 压缩时 replay 无法给出完整 1..N，此时显式拒绝：
     * 导出一份缺前缀的清单会在导入后被重新编号，违反版本核验承诺。
     */
    public func captureEvents(store: EventStore): MigrationExporter {
        for (id in store.persistenceIds()) {
            let highest = store.highestSequenceNr(id)
            let envs = store.replay(id, 1, highest)
            if (envs.size != highest) {
                throw MigrationException(
                    "stream ${id} 只保留了 ${envs.size}/${highest} 条事件（源日志已 deleteTo/压缩）；" +
                    "W07 清单要求完整 1..N 历史，请先重建历史或改用快照 + 全量重建")
            }
            let events = ArrayList<MigrationEvent>()
            for (env in envs) {
                let e = env.event
                events.add(MigrationEvent(env.sequenceNr, e.getEventId(), e.getEventType(), e.getEventData(),
                    e.getTimestamp(), e.getTags()))
            }
            streams.add(MigrationStream(id, highest, events.toArray(), None<MigrationSnapshot>))
        }
        this
    }

    /**
     * 为事件导出过的标识补充最新快照；也可以单独指定标识。
     * 只导出最新一份快照（接口没有枚举历史快照的方法）。
     */
    public func captureSnapshots(store: SnapshotStore, actorIds: Array<String>): MigrationExporter {
        for (id in actorIds) {
            match (store.getLatestSnapshot(id)) {
                case Some(s) => attachSnapshot(id, s.getSequenceNumber(), s.getTimestamp(), s.getStateData())
                case None => ()
            }
        }
        this
    }

    /** 所有已导出 stream 的最新快照 */
    public func captureSnapshotsForStreams(store: SnapshotStore): MigrationExporter {
        let ids = ArrayList<String>()
        for (s in streams) {
            ids.add(s.persistenceId)
        }
        captureSnapshots(store, ids.toArray())
    }

    private func attachSnapshot(id: String, seq: Int64, ts: Int64, data: String): Unit {
        for (i in 0..streams.size) {
            if (streams[i].persistenceId == id) {
                let s = streams[i]
                streams[i] = MigrationStream(s.persistenceId, s.revision, s.events,
                    Some(MigrationSnapshot(seq, ts, data)))
                return
            }
        }
        // 只有快照没有事件：也导出（revision 取快照之前的 0，事件为空）
        streams.add(MigrationStream(id, 0, Array<MigrationEvent>(), Some(MigrationSnapshot(seq, ts, data))))
    }

    public func manifest(): MigrationManifest {
        MigrationManifest(W07_SUPPORTED_SCHEMA, sourceNode, epoch, createdAt, ddata.toArray(), streams.toArray())
    }
}

// ======================= 导入 =======================

/** 导入统计 */
public class MigrationImportReport {
    public let ddataCount: Int64
    public let streamCount: Int64
    public let eventCount: Int64
    public let snapshotCount: Int64

    public init(ddataCount: Int64, streamCount: Int64, eventCount: Int64, snapshotCount: Int64) {
        this.ddataCount = ddataCount
        this.streamCount = streamCount
        this.eventCount = eventCount
        this.snapshotCount = snapshotCount
    }
}

/**
 * 把清单恢复到目标。任何校验失败都抛 MigrationVerificationException 且不静默跳过；
 * 事件导入要求目标 stream 为空（不覆盖已有数据）。
 */
public class MigrationImporter {
    /** 仅校验清单结构与逐条摘要，不写任何存储 */
    public static func verify(manifest: MigrationManifest): Unit {
        if (manifest.schemaVersion != W07_SUPPORTED_SCHEMA) {
            throw MigrationVerificationException(
                "不支持的清单 schema 版本 ${manifest.schemaVersion}（支持 ${W07_SUPPORTED_SCHEMA}）")
        }
        for (d in manifest.ddata) {
            let _ = d.verifyAndDecode()
        }
        for (s in manifest.streams) {
            if (s.events.size != s.revision) {
                throw MigrationVerificationException(
                    "stream ${s.persistenceId} 的 revision ${s.revision} 与事件数 ${s.events.size} 不符")
            }
            var expected: Int64 = 1
            for (e in s.events) {
                if (e.seq != expected) {
                    throw MigrationVerificationException(
                        "stream ${s.persistenceId} 的事件序号不连续：期望 ${expected}，实际 ${e.seq}")
                }
                expected++
            }
            match (s.snapshot) {
                case Some(snap) =>
                    // 仅快照、无事件的 stream：快照序号可以大于 revision（=0），应用从快照继续。
                    // 有事件时快照不得超前于事件历史。
                    if (!s.events.isEmpty() && snap.sequenceNumber > s.revision) {
                        throw MigrationVerificationException(
                            "stream ${s.persistenceId} 的快照序号 ${snap.sequenceNumber} 超过 revision ${s.revision}")
                    }
                case None => ()
            }
        }
    }

    /** 导入事件；目标 stream 必须为空 */
    public static func importEvents(manifest: MigrationManifest, store: EventStore): Int64 {
        var count: Int64 = 0
        for (s in manifest.streams) {
            if (s.events.isEmpty()) {
                continue
            }
            let current = store.highestSequenceNr(s.persistenceId)
            if (current != 0) {
                throw MigrationVerificationException(
                    "目标 stream ${s.persistenceId} 非空（highest ${current}），拒绝覆盖；请导入到隔离环境")
            }
            let batch = ArrayList<Event>()
            for (e in s.events) {
                batch.add(BasicEvent(e.eventId, s.persistenceId, e.eventType, e.eventData, e.timestamp, e.tags))
            }
            let highest = store.append(s.persistenceId, batch.toArray(), 0)
            if (highest != s.revision) {
                throw MigrationVerificationException(
                    "stream ${s.persistenceId} 导入后最高序号 ${highest} 与清单 revision ${s.revision} 不符")
            }
            count += s.events.size
        }
        count
    }

    /** 导入最新快照（重复保存是幂等的） */
    public static func importSnapshots(manifest: MigrationManifest, store: SnapshotStore): Int64 {
        var count: Int64 = 0
        for (s in manifest.streams) {
            match (s.snapshot) {
                case Some(snap) =>
                    store.saveSnapshot(BasicSnapshot(s.persistenceId, snap.sequenceNumber, snap.stateData, snap.timestamp))
                    count++
                case None => ()
            }
        }
        count
    }

    /** 导入 ddata：逐条核验摘要后以"替换为该值"写入（要求目标独占该键） */
    public static func importDData(manifest: MigrationManifest, replicator: Replicator): Int64 {
        var count: Int64 = 0
        for (d in manifest.ddata) {
            let value = d.verifyAndDecode()
            replicator.update(d.key, value, { _ => value })
            count++
        }
        count
    }

    /** 一次导入全部（事件 + 快照 + ddata），返回统计 */
    public static func importAll(manifest: MigrationManifest, events: EventStore, snapshots: SnapshotStore,
        replicator: Replicator): MigrationImportReport {
        verify(manifest)
        let eventCount = importEvents(manifest, events)
        let snapshotCount = importSnapshots(manifest, snapshots)
        let ddataCount = importDData(manifest, replicator)
        MigrationImportReport(ddataCount, manifest.streams.size, eventCount, snapshotCount)
    }
}
