/*
 * CActor - W20 生产数据恢复演练（计划 docs/plan/20261212.md §12 / 20261213 §7 W20）
 *
 * 用真实文件存储（events / snapshots / run 事务日志 / durable stream / artifacts）构造可复现状态，
 * 供 tools/w20_release_acceptance.py 以独立进程执行故障注入与恢复：
 *   seed <dir> <n>             写入 1..n 条事件/快照/运行步骤/流/制品，打印 STATE
 *   append <dir> <start> <n>   在已有状态上继续追加 start..start+n-1（确定性数据），打印 STATE
 *   verify <dir>               全量重放校验，打印 STATE（失败抛异常退出 1）
 *   verify-events <dir>        只校验事件与快照（对应 W07 清单导入后的状态），打印 STATE-EVENTS
 *   damage <dir>               模拟生产存储损坏：删除快照/运行/流/对象并给日志追加残缺尾部
 *   export <dir> <manifest>    导出事件与快照为 W07 迁移清单
 *   import <manifest> <dir>    校验清单并导入到全新隔离目录
 *   check-manifest <manifest>  只校验清单（篡改/坏 schema 时退出 1）
 *   compat                     打印系统兼容矩阵常量（供兼容矩阵核对）
 * 无网络访问，无外部依赖。
 */
package cactor_examples.w20_recovery

import std.collection.*
import std.convert.*
import std.fs.*
import std.time.*
import cactor_foundation.hashing.{sha256, toHex}
import cactor_persistence.{Event, FileEventStore, FileSnapshotStore, BasicEvent, BasicSnapshot, FileCommitStore,
    OwnershipGrant, FileDurableStateStore}
import cactor_cluster.migration.{MigrationExporter, MigrationImporter, MigrationManifest}
import cactor_cluster.membership.{SHARDING_HASH_VERSION, SHARDING_PROTOCOL_VERSION, CLUSTER_GOSSIP_VERSION}
import cactor_cluster.ddata.{REPLICATOR_PROTOCOL_VERSION}
import cactor_cluster.membership.{joinIncompatibility}
import cactor_agent.{RunStore, RunEngine, RunEnvelope, RunCommand, RunSpec, RunState,
    ManualRunClock, MemoryToolPort, runResource, deriveRunId}
import cactor_adapters.{TenantStreamScope}
import cactor_platform.durable.{DurableStreamRegistry}
import cactor_tasks.{FileArtifactStore, makeObjectRef}
import cactor_ops.{ReleaseManifest, ReleaseArtifact}

let TENANT = "tenant-a"
let CLIENT_REQ = "w20-req-1"
let BASE_TS: Int64 = 1_700_000_000_000

func ensureDir(path: String): Unit {
    if (!exists(path)) {
        Directory.create(path, recursive: true)
    }
}

func removeTree(path: String): Unit {
    if (exists(path)) {
        try {
            remove(path, recursive: true)
        } catch (_: Exception) {}
    }
}

class Stores {
    let dir: String
    let events: FileEventStore
    let snapshots: FileSnapshotStore
    let commits: FileCommitStore
    let runStore: RunStore
    let engine: RunEngine
    let runId: String
    let grant: OwnershipGrant
    let registry: DurableStreamRegistry
    let scope: TenantStreamScope
    let artifacts: FileArtifactStore

    init(dir: String) {
        this.dir = dir
        ensureDir(dir)
        this.events = FileEventStore("${dir}/events")
        this.snapshots = FileSnapshotStore("${dir}/snapshots")
        this.commits = FileCommitStore("${dir}/runs")
        this.runStore = RunStore(commits)
        this.runId = deriveRunId(TENANT, CLIENT_REQ)
        this.grant = OwnershipGrant(runResource(TENANT, runId), 1, "w20-node", 600_000)
        this.engine = RunEngine(runStore, MemoryToolPort(), ManualRunClock(), TENANT, runId)
        this.registry = DurableStreamRegistry(FileDurableStateStore("${dir}/streams"))
        this.scope = TenantStreamScope(registry, TENANT)
        this.artifacts = FileArtifactStore("${dir}/objects")
    }

    func close(): Unit {
        try { events.close() } catch (_: Exception) {}
        try { snapshots.close() } catch (_: Exception) {}
    }
}

func eventDigest(events: FileEventStore): (Int64, String) {
    let ids = events.persistenceIds()
    var total: Int64 = 0
    let sb = StringBuilder()
    for (id in ids) {
        let highest = events.highestSequenceNr(id)
        let rows = events.replay(id, 1, highest)
        if (rows.size != highest) {
            throw Exception("事件历史不完整：${id} 只有 ${rows.size}/${highest}")
        }
        var expected: Int64 = 1
        for (row in rows) {
            if (row.sequenceNr != expected) {
                throw Exception("事件序号不连续：${id} 期望 ${expected} 实际 ${row.sequenceNr}")
            }
            expected++
            let e = row.event
            sb.append("${id}|${row.sequenceNr}|${e.getEventId()}|${e.getEventType()}|${e.getEventData()}|${e.getTimestamp()}|${String.join(e.getTags(), delimiter: ",")}\n")
            total++
        }
    }
    (total, toHex(sha256(sb.toString().toArray())))
}

func snapshotSeq(snapshots: FileSnapshotStore): Int64 {
    match (snapshots.getLatestSnapshot("orders")) {
        case Some(s) => s.getSequenceNumber()
        case None => -1
    }
}

func writeData(stores: Stores, start: Int64, count: Int64): Unit {
    // 1) events（按 expectedSeq 校验追加；每个事件内容与序号确定性绑定）
    if (count > 0) {
        let current = stores.events.highestSequenceNr("orders")
        if (current + 1 != start) {
            throw Exception("事件续写起点不符：当前最高 ${current}，请求起点 ${start}")
        }
        let batch = ArrayList<Event>()
        for (i in start..(start + count)) {
            batch.add(BasicEvent("evt-${i}", "orders", "OrderEvent", "payload-${i}", BASE_TS + i, ["orders"]))
        }
        let _ = stores.events.append("orders", batch.toArray(), start - 1)
    }
    let highest = stores.events.highestSequenceNr("orders")
    // 2) snapshot
    stores.snapshots.saveSnapshot(BasicSnapshot("orders", highest, "state:${highest}", BASE_TS + highest))
    // 3) agent run：先创建并推进到 Running；每条事件对应一个步骤 + 费用预留/结算
    let snapOpt = stores.runStore.load(TENANT, stores.runId)
    if (snapOpt.isNone()) {
        let spec = RunSpec(TENANT, CLIENT_REQ, 1, traceId: "trace-w20", totalBudget: 100, deadlineAt: 2_000_000_000_000)
        let _ = stores.engine.create(stores.grant, spec, "w20-input-digest")
        let _ = stores.engine.execute(stores.grant, RunEnvelope("w20-admit", RunCommand.Admit))
        let _ = stores.engine.execute(stores.grant, RunEnvelope("w20-start", RunCommand.Start))
    }
    for (i in start..(start + count)) {
        let _ = stores.engine.execute(stores.grant,
            RunEnvelope("w20-step-${i}", RunCommand.StartStep("step-${i}", 1, "in-${i}", 1, 10, 0)))
        let _ = stores.engine.execute(stores.grant,
            RunEnvelope("w20-res-${i}", RunCommand.ReserveCost("res-${i}", "step-${i}", 1)))
        let _ = stores.engine.execute(stores.grant,
            RunEnvelope("w20-settle-${i}", RunCommand.SettleCost("res-${i}", 1)))
        let _ = stores.engine.execute(stores.grant,
            RunEnvelope("w20-done-${i}", RunCommand.CompleteStep("step-${i}", 1, "out-${i}", 1)))
    }
    // 4) durable stream
    for (i in start..(start + count)) {
        let _ = stores.scope.append("results", "r-${i}")
    }
    // 5) artifacts：每个序号一个不可变对象
    for (i in start..(start + count)) {
        let data = "report:${i}".toArray()
        let ref = makeObjectRef(TENANT, "report-${i}", data)
        stores.artifacts.put(ref, data)
    }
}

func runStateLine(stores: Stores, eventsOnly!: Bool = false): String {
    let (evCount, evDigest) = eventDigest(stores.events)
    let snap = snapshotSeq(stores.snapshots)
    if (eventsOnly) {
        return "STATE-EVENTS events=${evCount} eventDigest=${evDigest} snapshot=${snap}"
    }
    let runSnap = match (stores.runStore.load(TENANT, stores.runId)) {
        case Some(s) => s
        case None => throw Exception("运行日志缺失")
    }
    let page = stores.scope.readPage("results", 1, maxRows: 100)
    let off = if (page.records.isEmpty()) { 0 } else { page.records[page.records.size - 1].offset }
    let objCount = stores.artifacts.objectCount()
    var latestDigest = ""
    var objectOk = false
    if (objCount > 0) {
        let latestId = "report-${evCount}"
        try {
            let bytes = stores.artifacts.readAll(TENANT, latestId, 0)
            latestDigest = toHex(sha256(bytes))
            objectOk = String.fromUtf8(bytes) == "report:${evCount}"
        } catch (e: Exception) {
            latestDigest = "error"
        }
    }
    let c = runSnap.cost
    "STATE events=${evCount} eventDigest=${evDigest} snapshot=${snap} runState=${runSnap.state.toString()} " +
        "runRev=${runSnap.revision} consumed=${c.consumed} reserved=${c.reserved()} available=${c.available()} " +
        "invariant=${c.checkInvariant()} streamOffset=${off} streamCount=${page.records.size} " +
        "objects=${objCount} latestObjectDigest=${latestDigest} objectOk=${objectOk}"
}

func cmdSeed(dir: String, n: Int64): Int64 {
    let stores = Stores(dir)
    try {
        writeData(stores, 1, n)
        println(runStateLine(stores))
        0
    } catch (e: Exception) {
        eprintln("SEED ERROR ${e.message}")
        1
    } finally {
        stores.close()
    }
}

func cmdAppend(dir: String, start: Int64, n: Int64): Int64 {
    let stores = Stores(dir)
    try {
        writeData(stores, start, n)
        println(runStateLine(stores))
        0
    } catch (e: Exception) {
        eprintln("APPEND ERROR ${e.message}")
        1
    } finally {
        stores.close()
    }
}

func cmdVerify(dir: String, eventsOnly: Bool): Int64 {
    let stores = Stores(dir)
    try {
        println(runStateLine(stores, eventsOnly: eventsOnly))
        0
    } catch (e: Exception) {
        println("VERIFY-ERROR ${e.message}")
        1
    } finally {
        stores.close()
    }
}

func cmdDamage(dir: String): Int64 {
    // 模拟灾难性损失：快照/运行日志/流/对象目录丢失，事件日志尾部有一个写到一半的残缺记录
    let stores = Stores(dir)
    try {
        removeTree("${dir}/snapshots")
        removeTree("${dir}/runs")
        removeTree("${dir}/streams")
        removeTree("${dir}/objects")
        // 给事件日志追加 3 字节残缺头部（长度前缀 1，但缺少后续内容）
        let evDir = "${dir}/events"
        var journalPath = ""
        for (entry in Directory.readFrom(evDir)) {
            if (entry.name.endsWith(".journal")) {
                journalPath = "${evDir}/${entry.name}"
            }
        }
        if (!journalPath.isEmpty()) {
            let f = File(journalPath, OpenMode.Append)
            try {
                f.write([0u8, 0u8, 0u8, 1u8, 0u8])
            } finally {
                f.close()
            }
        }
        println("DAMAGED dir=${dir} removed=snapshots,runs,streams,objects tornTail=5bytes")
        0
    } catch (e: Exception) {
        eprintln("DAMAGE ERROR ${e.message}")
        1
    } finally {
        stores.close()
    }
}

func cmdExport(dir: String, manifestPath: String): Int64 {
    let stores = Stores(dir)
    try {
        let manifest = MigrationExporter("w20-node", 1, BASE_TS)
            .captureEvents(stores.events)
            .captureSnapshotsForStreams(stores.snapshots)
            .manifest()
        manifest.save(manifestPath)
        let (evCount, _) = eventDigest(stores.events)
        println("EXPORTED events=${evCount} digest=${manifest.digest()} streams=${manifest.streams.size}")
        0
    } catch (e: Exception) {
        eprintln("EXPORT ERROR ${e.message}")
        1
    } finally {
        stores.close()
    }
}

func cmdImport(manifestPath: String, dir: String): Int64 {
    ensureDir(dir)
    let stores = Stores(dir)
    try {
        let manifest = MigrationManifest.load(manifestPath)
        MigrationImporter.verify(manifest)
        let evCount = MigrationImporter.importEvents(manifest, stores.events)
        let snapCount = MigrationImporter.importSnapshots(manifest, stores.snapshots)
        println("IMPORTED events=${evCount} snapshots=${snapCount}")
        println(runStateLine(stores, eventsOnly: true))
        0
    } catch (e: Exception) {
        eprintln("IMPORT ERROR ${e.message}")
        1
    } finally {
        stores.close()
    }
}

func cmdCheckManifest(manifestPath: String): Int64 {
    try {
        let manifest = MigrationManifest.load(manifestPath)
        MigrationImporter.verify(manifest)
        println("MANIFEST-OK digest=${manifest.digest()}")
        0
    } catch (e: Exception) {
        println("MANIFEST-ERROR ${e.message}")
        1
    }
}

func asMap(entries: Array<(String, String)>): HashMap<String, String> {
    let m = HashMap<String, String>()
    for ((k, v) in entries) {
        m[k] = v
    }
    m
}

func cmdCompat(): Int64 {
    // 兼容矩阵常量与拒绝行为（来自 cactor_cluster.membership / ddata）
    let mine = [
        ("cactor.sharding.hash", SHARDING_HASH_VERSION),
        ("cactor.sharding.protocol", SHARDING_PROTOCOL_VERSION.toString()),
        ("cactor.cluster.gossip", CLUSTER_GOSSIP_VERSION),
        ("cactor.ddata.protocol", REPLICATOR_PROTOCOL_VERSION)
    ]
    let same = joinIncompatibility(mine, Some(asMap(mine)))
    let mismatchEntries = ArrayList<(String, String)>()
    for ((k, v) in mine) {
        mismatchEntries.add((k, if (k == "cactor.ddata.protocol") { "2" } else { v }))
    }
    let mismatch = joinIncompatibility(mine, Some(asMap(mismatchEntries.toArray())))
    let missing = joinIncompatibility(mine, None<HashMap<String, String>>)
    let sameAccepted = same.isNone()
    let mismatchRejected = mismatch.isSome()
    let missingRejected = missing.isSome()
    let sb = StringBuilder()
    sb.append("COMPAT")
    for ((k, v) in mine) {
        sb.append(" ${k}=${v}")
    }
    sb.append(" sameAccepted=${sameAccepted} mismatchRejected=${mismatchRejected} missingRejected=${missingRejected}")
    println(sb.toString())
    if (sameAccepted && mismatchRejected && missingRejected) { 0 } else { 1 }
}


func fileArtifact(dir: String, name: String, role: String): ReleaseArtifact {
    let path = "${dir}/${name}"
    let bytes = File.readFrom(path)
    ReleaseArtifact(name, role, Int64(bytes.size), toHex(sha256(bytes)))
}

func cmdReleaseWrite(out: String, version: String, commit: String, buildTime: String, platform: String,
    compiler: String, dir: String): Int64 {
    try {
        let names = ArrayList<String>()
        for (entry in Directory.readFrom(dir)) {
            if (entry.isDirectory()) {
                continue
            }
            names.add(entry.name)
        }
        if (names.isEmpty()) {
            throw Exception("目录 ${dir} 为空")
        }
        let arr = names.toArray()
        for (i in 1..arr.size) {
            let cur = arr[i]
            var j = i - 1
            while (j >= 0 && arr[j] > cur) {
                arr[j + 1] = arr[j]
                j--
            }
            arr[j + 1] = cur
        }
        let artifacts = ArrayList<ReleaseArtifact>()
        for (name in arr) {
            artifacts.add(fileArtifact(dir, name, "artifact"))
        }
        let manifest = ReleaseManifest(version, commit, buildTime, platform, compiler, artifacts.toArray())
        File.writeTo(out, manifest.canonicalText().toArray())
        println("RELEASE-WRITTEN version=${version} artifacts=${artifacts.size} digest=${manifest.digest()}")
        0
    } catch (e: Exception) {
        eprintln("RELEASE-WRITE ERROR ${e.message}")
        1
    }
}

func cmdReleaseCheck(manifestPath: String, dir: String): Int64 {
    try {
        let text = String.fromUtf8(File.readFrom(manifestPath))
        let manifest = ReleaseManifest.parse(text)
        let files = ArrayList<ReleaseArtifact>()
        for (entry in Directory.readFrom(dir)) {
            if (entry.isDirectory()) {
                continue
            }
            files.add(fileArtifact(dir, entry.name, "artifact"))
        }
        let problems = manifest.verify(files.toArray())
        if (problems.isEmpty()) {
            println("RELEASE-OK version=${manifest.version} artifacts=${manifest.artifacts.size} digest=${manifest.digest()}")
            return 0
        }
        println("RELEASE-PROBLEMS count=${problems.size} first=${problems[0]}")
        1
    } catch (e: Exception) {
        println("RELEASE-ERROR ${e.message}")
        1
    }
}

main(args: Array<String>): Int64 {
    if (args.size < 1) {
        eprintln("用法: w20_recovery seed <dir> <n> | append <dir> <start> <n> | verify <dir> | verify-events <dir> | damage <dir> | export <dir> <manifest> | import <manifest> <dir> | check-manifest <manifest> | compat")
        return 2
    }
    let mode = args[0]
    if (mode == "seed" && args.size >= 3) {
        return cmdSeed(args[1], Int64.parse(args[2]))
    }
    if (mode == "append" && args.size >= 4) {
        return cmdAppend(args[1], Int64.parse(args[2]), Int64.parse(args[3]))
    }
    if (mode == "verify" && args.size >= 2) {
        return cmdVerify(args[1], false)
    }
    if (mode == "verify-events" && args.size >= 2) {
        return cmdVerify(args[1], true)
    }
    if (mode == "damage" && args.size >= 2) {
        return cmdDamage(args[1])
    }
    if (mode == "export" && args.size >= 3) {
        return cmdExport(args[1], args[2])
    }
    if (mode == "import" && args.size >= 3) {
        return cmdImport(args[1], args[2])
    }
    if (mode == "check-manifest" && args.size >= 2) {
        return cmdCheckManifest(args[1])
    }
    if (mode == "compat") {
        return cmdCompat()
    }
    if (mode == "release-write" && args.size >= 8) {
        return cmdReleaseWrite(args[1], args[2], args[3], args[4], args[5], args[6], args[7])
    }
    if (mode == "release-check" && args.size >= 3) {
        return cmdReleaseCheck(args[1], args[2])
    }
    eprintln("未知模式或参数不足: ${mode}")
    2
}
