/*
 * CActor - W07 迁移闭环演示（独立进程证据）
 *
 *   cactor_examples.w07_migration export <dir> <manifest>
 *       在自己的进程里建 ddata + 文件事件/快照存储，写入样本状态，导出清单，打印 RESULT 行
 *   cactor_examples.w07_migration import <dir> <manifest>
 *       从清单恢复到新的隔离目录（进程内全新的存储与 Replicator），打印 RESULT 行
 *
 * tools/w07_migration_e2e.py 分别启动两个进程，比较 RESULT 行证明清单可跨进程恢复。
 */
package cactor_examples.w07_migration

import std.time.*
import cactor.api.{CActorSystemFactory}
import cactor_foundation.network.{NetworkAddress, TransportProtocol}
import cactor_remote.{SimpleRemoteManager}
import cactor_cluster.ddata.{Replicator}
import cactor_cluster.migration.*
import cactor_persistence.{FileEventStore, FileSnapshotStore, BasicEvent, BasicSnapshot}

let GOSSIP = Duration.millisecond * 100

class DemoNode {
    let system = CActorSystemFactory.create("w07-demo-${MonoTime.now().hashCode()}")
    let remote = SimpleRemoteManager(NetworkAddress("127.0.0.1", 0), TransportProtocol.TCP)
    let rep: Replicator

    init() {
        remote.start()
        rep = Replicator(system, remote, GOSSIP)
    }

    func close(): Unit {
        rep.stop()
        try { remote.stop() } catch (_: Exception) {}
    }
}

/** 业务结果的可核验投影（导入方打印同样的行，脚本逐字比较） */
func resultLine(rep: Replicator, events: FileEventStore, snaps: FileSnapshotStore): String {
    let members = rep.setElements("members")
    let hits = rep.counterValue("hits")
    let highest = events.highestSequenceNr("order-1")
    let snapSeq = match (snaps.getLatestSnapshot("order-1")) {
        case Some(s) => s.getSequenceNumber()
        case None => -1
    }
    let snapState = match (snaps.getLatestSnapshot("order-1")) {
        case Some(s) => s.getStateData()
        case None => "-"
    }
    "RESULT members=${members} hits=${hits} highest=${highest} snapSeq=${snapSeq} snapState=${snapState}"
}

func exportMode(dir: String, manifestPath: String): Int64 {
    let node = DemoNode()
    let events = FileEventStore("${dir}/events")
    let snaps = FileSnapshotStore("${dir}/snapshots")
    try {
        node.rep.addToSet("members", "x")
        node.rep.addToSet("members", "y")
        node.rep.removeFromSet("members", "y")
        node.rep.incrementCounter("hits", 8)
        let _ = events.append("order-1", [
            BasicEvent("e1", "order-1", "Created", "{}", 1000, ["orders"]),
            BasicEvent("e2", "order-1", "Paid", "{\"amt\":42}", 1001, ["orders"]),
            BasicEvent("e3", "order-1", "Shipped", "{}", 1002, Array<String>())
        ], 0)
        snaps.saveSnapshot(BasicSnapshot("order-1", 2, "{\"state\":\"paid\"}", 1001))
        let manifest = MigrationExporter("w07-src#1", 7, 123456)
            .captureAllDData(node.rep)
            .captureEvents(events)
            .captureSnapshotsForStreams(snaps)
            .manifest()
        manifest.save(manifestPath)
        println(resultLine(node.rep, events, snaps))
        println("DIGEST ${manifest.digest()}")
        0
    } finally {
        node.close()
    }
}

func importMode(dir: String, manifestPath: String): Int64 {
    let manifest = MigrationManifest.load(manifestPath)
    MigrationImporter.verify(manifest)
    let node = DemoNode()
    let events = FileEventStore("${dir}/events")
    let snaps = FileSnapshotStore("${dir}/snapshots")
    try {
        let report = MigrationImporter.importAll(manifest, events, snaps, node.rep)
        println(resultLine(node.rep, events, snaps))
        println("IMPORTED ddata=${report.ddataCount} events=${report.eventCount} snapshots=${report.snapshotCount}")
        0
    } finally {
        node.close()
    }
}

main(args: Array<String>): Int64 {
    if (args.size < 3) {
        eprintln("用法: w07_migration export|import <dir> <manifest>")
        return 2
    }
    match (args[0]) {
        case "export" => exportMode(args[1], args[2])
        case "import" => importMode(args[1], args[2])
        case _ =>
            eprintln("未知模式: ${args[0]}")
            2
    }
}
