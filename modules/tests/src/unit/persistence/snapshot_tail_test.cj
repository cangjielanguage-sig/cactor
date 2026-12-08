/*
 * CActor - 快照文件尾部残缺不再静默（P2-6）
 *
 * 快照文件用「4 字节长度前缀 + 负载」的连续记录。此前 splitRecords 遇到残缺尾部会直接 break、
 * 静默丢弃，且不提示——如果丢的正好是最新一份快照，恢复会悄悄回退到更旧的状态。
 * 现在至少会记 WARN；读路径仍返回完好的记录、不抛异常。
 */
package cactor_tests.unit.persistence

import std.fs.*
import std.time.*
import std.collection.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_persistence.{FileSnapshotStore, BasicSnapshot}

func snapTempDir(tag: String): String {
    let d = "/tmp/cactor-snapshot-tail/${tag}-${DateTime.now().toUnixTimeStamp().toMilliseconds()}"
    if (exists(d)) {
        remove(d, recursive: true)
    }
    Directory.create(d, recursive: true)
    d
}

@Test
public class SnapshotTailTest {
    @TestCase
    public func tornTailIsIgnoredButValidSnapshotsSurvive(): Unit {
        let dir = snapTempDir("torn")
        let store = FileSnapshotStore(dir, 3)
        store.saveSnapshot(BasicSnapshot("acct", 10, "s10", 1000))
        store.saveSnapshot(BasicSnapshot("acct", 20, "s20", 2000))
        @Expect(store.getLatestSnapshot("acct").getOrThrow().getSequenceNumber(), 20)

        // 找到 .snapshots 文件并追加一段不完整的记录（声明长度比实际数据长）
        var snapFile = ""
        for (info in Directory.readFrom(dir)) {
            if (info.name.endsWith(".snapshots")) {
                snapFile = "${dir}/${info.name}"
            }
        }
        @Expect(snapFile.isEmpty(), false)
        let f = File(snapFile, OpenMode.Append)
        // 长度前缀 = 100，但只写 4 字节数据：残缺尾部
        f.write([0u8, 0u8, 0u8, 100u8, 1u8, 2u8, 3u8, 4u8])
        f.close()

        // 读路径不因残缺尾部抛异常，仍返回两条完好快照
        let latest = store.getLatestSnapshot("acct")
        @Expect(latest.isSome(), true)
        @Expect(latest.getOrThrow().getSequenceNumber(), 20)
        @Expect(store.getSnapshot("acct", 10).isSome(), true)
    }
}
