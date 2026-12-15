/*
 * CActor - W07 迁移闭环验收（计划 §12.3）：导出 → 清空/新环境 → 导入 → 结果一致 → 可回退重放
 *
 * 用例：
 *   1. ddata（ORSet / PNCounter）+ 运行数据（事件 / 最新快照）导出导入后业务结果一致；
 *      清单字节可重复使用（回退重放到第三个隔离环境结果仍一致）。
 *   2. 清单被篡改（任意字段 / 整体摘要）或 schema 不受支持时显式拒绝，不静默跳过。
 *   3. 目标非空时拒绝覆盖。
 *   4. 负例：旧副本（持删除前状态）重连合并，已删 ORSet 元素不复活。
 *   5. pruning 边界：丢弃版本向量条目后，未 cleanup 的旧值合并会复活元素（如实记录），
 *      先 cleanup 则不会——复制路径必须先 cleanup。
 */
package cactor_tests.unit.cluster

import std.collection.*
import std.fs.*
import std.random.*
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_foundation.network.{NetworkAddress, TransportProtocol}
import cactor_remote.{SimpleRemoteManager}
import cactor_cluster.ddata.*
import cactor_cluster.migration.*
import cactor_persistence.{MemoryEventStore, MemorySnapshotStore, BasicEvent, BasicSnapshot}
import cactor_testkit.*

func w07TempDir(tag: String): String {
    let d = "/tmp/cactor-w07-${tag}-${Random().nextUInt64()}"
    Directory.create(d, recursive: true)
    d
}

func w07Cleanup(dir: String): Unit {
    try {
        remove(dir, recursive: true)
    } catch (_: Exception) {}
}

/** 一个可用的本地节点（系统 + 远程管理器 + Replicator） */
class W07Node {
    let kit: ActorTestKit
    let remote: SimpleRemoteManager
    let rep: Replicator

    init(tag: String) {
        this.kit = ActorTestKit(tag)
        this.remote = SimpleRemoteManager(NetworkAddress("127.0.0.1", 0), TransportProtocol.TCP)
        this.remote.start()
        this.rep = Replicator(this.kit.system, this.remote, GOSSIP)
    }

    func close(): Unit {
        rep.stop()
        try { remote.stop() } catch (_: Exception) {}
        kit.shutdown()
    }
}

@Test
public class MigrationRoundTripTest {
    /** ddata + 事件 + 快照的导出导入闭环，且清单可再次用于回退重放 */
    @TestCase
    public func exportImportRestoresBusinessState(): Unit {
        let dir = w07TempDir("roundtrip")
        let src = W07Node("w07-src")
        try {
            // ddata：ORSet 增删（y 被删，v 覆盖其 dot）、PNCounter
            src.rep.addToSet("members", "x")
            src.rep.addToSet("members", "y")
            src.rep.removeFromSet("members", "y")
            src.rep.incrementCounter("hits", 5)
            src.rep.incrementCounter("hits", 3)

            // 运行数据：3 条事件 + 最新快照（序号 2）
            let events = MemoryEventStore()
            events.append("order-1", [
                BasicEvent("e1", "order-1", "Created", "{}", 1000, ["orders"]),
                BasicEvent("e2", "order-1", "Paid", "{\"amt\":42}", 1001, ["orders"]),
                BasicEvent("e3", "order-1", "Shipped", "{}", 1002, Array<String>())
            ], 0)
            let snaps = MemorySnapshotStore()
            snaps.saveSnapshot(BasicSnapshot("order-1", 2, "{\"state\":\"paid\"}", 1001))

            let manifest = MigrationExporter("src#1", 7, 123456)
                .captureAllDData(src.rep)
                .captureEvents(events)
                .captureSnapshotsForStreams(snaps)
                .manifest()
            let path = "${dir}/manifest.w07"
            manifest.save(path)
            // 从磁盘重新装载：整体摘要与 schema 校验通过
            let loaded = MigrationManifest.load(path)
            @Expect(loaded.digest(), manifest.digest())
            @Expect(loaded.sourceNode, "src#1")
            @Expect(loaded.epoch, 7)
            MigrationImporter.verify(loaded)

            // 导入到隔离的新环境
            let dst = W07Node("w07-dst")
            try {
                let events2 = MemoryEventStore()
                let snaps2 = MemorySnapshotStore()
                let report = MigrationImporter.importAll(loaded, events2, snaps2, dst.rep)
                @Expect(report.eventCount, 3)
                @Expect(report.snapshotCount, 1)
                @Expect(report.ddataCount, 2)

                // ddata 结果一致
                @Expect(dst.rep.setElements("members"), ["x"])
                @Expect(dst.rep.counterValue("hits"), 8)
                // 事件逐条一致（序号、类型、载荷、时间戳、标签）
                let replayed = events2.replay("order-1", 1, 3)
                @Expect(replayed.size, 3)
                @Expect(replayed[1].sequenceNr, 2)
                @Expect(replayed[1].event.getEventType(), "Paid")
                @Expect(replayed[1].event.getEventData(), "{\"amt\":42}")
                @Expect(replayed[1].event.getTimestamp(), 1001)
                @Expect(replayed[1].event.getTags(), ["orders"])
                // 最新快照一致
                let s = snaps2.getLatestSnapshot("order-1").getOrThrow()
                @Expect(s.getSequenceNumber(), 2)
                @Expect(s.getStateData(), "{\"state\":\"paid\"}")
                @Expect(s.getTimestamp(), 1001)
            } finally {
                dst.close()
            }

            // 回退重放：同一清单字节导入第三个环境，结果仍一致
            let rollback = W07Node("w07-rb")
            try {
                let events3 = MemoryEventStore()
                let snaps3 = MemorySnapshotStore()
                let _ = MigrationImporter.importAll(MigrationManifest.load(path), events3, snaps3, rollback.rep)
                @Expect(rollback.rep.counterValue("hits"), 8)
                @Expect(events3.highestSequenceNr("order-1"), 3)
            } finally {
                rollback.close()
            }
        } finally {
            src.close()
            w07Cleanup(dir)
        }
    }

    /** 任意字段被改写（整体摘要不符）或 schema 不受支持时显式拒绝 */
    @TestCase
    public func tamperedOrUnsupportedManifestIsRejected(): Unit {
        let src = W07Node("w07-tamper")
        try {
            src.rep.addToSet("members", "x")
            src.rep.incrementCounter("hits", 1)
            let manifest = MigrationExporter("src", 1, 1).captureAllDData(src.rep).manifest()
            let good = manifest.encode()
            // 原样可解析
            @Expect(MigrationManifest.decode(good).ddata.size, 2)

            // 篡改主体里的一个字符（把 ORSet 元素 x 改成 z）→ 整体摘要失败
            var tampered = good.replace("x", "z")
            @Expect(tampered != good, true)
            var rejected = false
            try {
                let _ = MigrationManifest.decode(tampered)
            } catch (e: MigrationVerificationException) {
                rejected = e.message.contains("摘要")
            }
            @Expect(rejected, true)

            // 篡改尾部摘要字段 → 同样拒绝
            var digestTampered = good + "!"
            var rejected2 = false
            try {
                let _ = MigrationManifest.decode(digestTampered)
            } catch (_: MigrationVerificationException) {
                rejected2 = true
            }
            @Expect(rejected2, true)

            // 不支持的 schema 版本：清单自身摘要正确，但版本检查拒绝
            let v2 = MigrationManifest(2, "src", 1, 1, manifest.ddata, manifest.streams)
            var rejected3 = false
            try {
                let _ = MigrationManifest.decode(v2.encode())
            } catch (e: MigrationVerificationException) {
                rejected3 = e.message.contains("schema")
            }
            @Expect(rejected3, true)
        } finally {
            src.close()
        }
    }

    /**
     * 仅快照、没有事件的 stream：导出 → verify → 导入必须零误拒（快照序号 > revision=0）。
     */
    @TestCase
    public func snapshotOnlyStreamExportsAndImports(): Unit {
        let src = W07Node("w07-snaponly")
        try {
            let snaps = MemorySnapshotStore()
            snaps.saveSnapshot(BasicSnapshot("actor-7", 5, "{\"v\":1}", 2000))
            // 该标识没有任何事件：captureSnapshots 单独导出
            let manifest = MigrationExporter("src", 1, 1)
                .captureSnapshots(snaps, ["actor-7"])
                .manifest()
            // 自己的合法产物必须能通过校验（此前会因 snapshotSeq > revision=0 被误拒）
            MigrationImporter.verify(manifest)

            let events2 = MemoryEventStore()
            let snaps2 = MemorySnapshotStore()
            let dst = W07Node("w07-snaponly-dst")
            try {
                let report = MigrationImporter.importAll(manifest, events2, snaps2, dst.rep)
                @Expect(report.snapshotCount, 1)
                @Expect(report.eventCount, 0)
                @Expect(events2.highestSequenceNr("actor-7"), 0)
                let s = snaps2.getLatestSnapshot("actor-7").getOrThrow()
                @Expect(s.getSequenceNumber(), 5)
                @Expect(s.getStateData(), "{\"v\":1}")
            } finally {
                dst.close()
            }
        } finally {
            src.close()
        }
    }

    /**
     * 源日志执行过 deleteTo：导出必须显式拒绝（不导出缺前缀、导入后被重编号的清单），
     * 错误信息说明限制与出路。
     */
    @TestCase
    public func deleteToSourceIsRejectedInsteadOfSilentlyTruncated(): Unit {
        let src = W07Node("w07-deleteto")
        try {
            let events = MemoryEventStore()
            let _ = events.append("order-2", [
                BasicEvent("e1", "order-2", "A", "{}", 1),
                BasicEvent("e2", "order-2", "B", "{}", 2),
                BasicEvent("e3", "order-2", "C", "{}", 3)
            ], 0)
            events.deleteTo("order-2", 1)   // 只剩 e2/e3，最高序号仍是 3
            @Expect(events.highestSequenceNr("order-2"), 3)
            var rejected = false
            try {
                let _ = MigrationExporter("src", 1, 1).captureEvents(events).manifest()
            } catch (e: MigrationException) {
                rejected = e.message.contains("deleteTo")
            }
            @Expect(rejected, true)
        } finally {
            src.close()
        }
    }

    /** 目标 stream 非空时拒绝覆盖（不静默合并） */
    @TestCase
    public func importRejectsNonEmptyTarget(): Unit {
        let src = W07Node("w07-nonempty")
        try {
            let events = MemoryEventStore()
            events.append("order-9", [BasicEvent("e1", "order-9", "Created", "{}", 1)], 0)
            let manifest = MigrationExporter("src", 1, 1).captureEvents(events).manifest()
            let target = MemoryEventStore()
            target.append("order-9", [BasicEvent("x", "order-9", "Other", "{}", 2)], 0)
            var rejected = false
            try {
                let _ = MigrationImporter.importEvents(manifest, target)
            } catch (e: MigrationVerificationException) {
                rejected = e.message.contains("非空")
            }
            @Expect(rejected, true)
            // 原有事件未被覆盖
            @Expect(target.highestSequenceNr("order-9"), 1)
        } finally {
            src.close()
        }
    }
}

@Test
public class MigrationReconnectTest {
    /**
     * 负例：副本 A/B 同步 a、b 后，B 留下删除前的旧快照；B 删除 b 并同步给 A。
     * 旧副本重连时把旧值合并回来（rep.update 走真实 Replicator merge 路径），b 不得复活。
     */
    @TestCase
    public func staleReplicaMergeDoesNotResurrectDeletedElement(): Unit {
        let a = W07Node("w07-rc-a")
        let b = W07Node("w07-rc-b")
        try {
            a.rep.join(b.remote.getLocalAddress())
            b.rep.join(a.remote.getLocalAddress())
            a.rep.addToSet("members", "a")
            a.rep.addToSet("members", "b")
            @Expect(awaitCondition(Duration.second * 10, { => b.rep.setElements("members").size == 2 }), true)

            // B 存下"删除前"的旧状态（模拟旧副本离线时持有的快照）
            let stale = b.rep.get("members").getOrThrow()

            // B 删除 b，A 通过复制看到删除
            b.rep.removeFromSet("members", "b")
            @Expect(awaitCondition(Duration.second * 10, { => !a.rep.setElements("members").contains("b") }), true)

            // 旧副本重连：把删除前的旧值合并回 A（真实 Replicator 路径）
            a.rep.update("members", stale, { cur => cur.merge(stale) })
            @Expect(a.rep.setElements("members"), ["a"])
            // B 侧同样合并旧值也不会复活
            b.rep.update("members", stale, { cur => cur.merge(stale) })
            @Expect(b.rep.setElements("members"), ["a"])
        } finally {
            a.close()
            b.close()
        }
    }

    /**
     * pruning 边界（如实记录）：
     *   - 执行 pruning 的副本已把 removed 节点的点/版本向量换成本节点的点并**丢弃了版本向量条目**；
     *     此时直接合并一份未 cleanup 的旧值，旧点不再被判"已见过"，已删元素会复活；
     *   - 按复制路径要求先 cleanup(removed) 再合并，则不会复活。
     * 因此成员移除后旧副本不得再被准入，或在合并前先 cleanup。
     */
    @TestCase
    public func pruningDropsVersionVectorSoCleanupIsRequired(): Unit {
        // n1 添加 a、b；n2 作为执行 pruning 的节点
        let old = ORSet().add("n1", "a").add("n1", "b").remove("b")
        let pruned = old.prune("n1", "n2")
        @Expect(pruned.needsPruning("n1"), false)

        // 旧值直接合并：b 的部分来自 n1 的点，版本向量已无 n1 → 判为"没见过" → 复活
        let stale = ORSet().add("n1", "a").add("n1", "b")   // 删除前状态（含 b）
        let mergedDirect = pruned.merge(stale)
        @Expect(mergedDirect.contains("b"), true)

        // 先 cleanup 旧值再合并：n1 的点被剥掉 → b 不复活
        let mergedCleaned = pruned.merge(stale.cleanup("n1"))
        @Expect(mergedCleaned.contains("b"), false)
        @Expect(mergedCleaned.contains("a"), true)
    }
}
