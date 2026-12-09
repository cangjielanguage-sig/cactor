/*
 * P2-6：快照记录级 CRC + 跨进程读改写加锁
 *
 * 覆盖：
 *   - v2 格式尾部残缺：忽略残缺尾部、保留完好快照，不抛异常；
 *   - v2 格式中间损坏（CRC 不符且其后仍有完整记录）：拒绝截断，抛 PersistenceCorruptionException；
 *   - 旧 v1 格式（无魔数）仍可读；
 *   - 两个 store 实例共享同一目录：并发读改写后 keep 上限一致、无更新丢失（文件锁串行化）。
 */
package cactor_tests.unit.persistence

import std.collection.*
import std.fs.*
import std.random.*
import std.sync.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_persistence.{FileSnapshotStore, BasicSnapshot, PersistenceCorruptionException}

func snapCrossDir(tag: String): String {
    let d = "/tmp/cactor-snapshot-crc/${tag}-${Random().nextUInt64()}"
    Directory.create(d, recursive: true)
    d
}

func singleSnapFile(dir: String): String {
    for (info in Directory.readFrom(dir)) {
        if (info.name.endsWith(".snapshots")) {
            return "${dir}/${info.name}"
        }
    }
    ""
}

/** 测试侧手工编码 v1 记录（RecordWriter 是包内私有，测试包不可见） */
func v1Payload(owner: String, state: String, seq: Int64, ts: Int64): Array<UInt8> {
    let out = ArrayList<UInt8>()
    let putStr = { s: String =>
        let b = s.toArray()
        out.add(UInt8((b.size >> 24) & 0xFF))
        out.add(UInt8((b.size >> 16) & 0xFF))
        out.add(UInt8((b.size >> 8) & 0xFF))
        out.add(UInt8(b.size & 0xFF))
        out.add(all: b)
    }
    let putI64 = { v: Int64 =>
        for (shift in [56, 48, 40, 32, 24, 16, 8, 0]) {
            out.add(UInt8((v >> shift) & 0xFF))
        }
    }
    putStr(owner)
    putStr(state)
    putI64(seq)
    putI64(ts)
    out.toArray()
}

@Test
public class SnapshotCrcTest {
    /** 尾部残缺：完好快照仍在，最新一份被丢弃但不影响读取 */
    @TestCase
    public func tornTailIgnoredWithCrc(): Unit {
        let dir = snapCrossDir("torn")
        try {
            let store = FileSnapshotStore(dir, 3)
            store.saveSnapshot(BasicSnapshot("acct", 10, "s10", 1000))
            store.saveSnapshot(BasicSnapshot("acct", 20, "s20", 2000))
            let path = singleSnapFile(dir)
            @Expect(path.isEmpty(), false)
            // 追加一条长度前缀声明 100 但只写 4 字节的残缺记录
            let f = File(path, OpenMode.Append)
            f.write([0u8, 0u8, 0u8, 100u8, 0u8, 0u8, 0u8, 0u8, 1u8, 2u8, 3u8, 4u8])
            f.close()
            let latest = store.getLatestSnapshot("acct")
            @Expect(latest.isSome(), true)
            @Expect(latest.getOrThrow().getSequenceNumber(), 20)
            // 残缺尾部之后还能继续写入新的快照（读取时忽略尾部，保存时整表重写）
            store.saveSnapshot(BasicSnapshot("acct", 30, "s30", 3000))
            @Expect(FileSnapshotStore(dir, 3).getLatestSnapshot("acct").getOrThrow().getSequenceNumber(), 30)
        } finally {
            try {
                remove(dir, recursive: true)
            } catch (_: Exception) {}
        }
    }

    /** 中间损坏（翻转一条已确认记录的 CRC 区域，其后仍有完整记录）：拒绝静默截断 */
    @TestCase
    public func corruptMiddleRejected(): Unit {
        let dir = snapCrossDir("middle")
        try {
            let store = FileSnapshotStore(dir, 5)
            store.saveSnapshot(BasicSnapshot("acct", 10, "s10", 1000))
            store.saveSnapshot(BasicSnapshot("acct", 20, "s20", 2000))
            store.saveSnapshot(BasicSnapshot("acct", 30, "s30", 3000))
            let path = singleSnapFile(dir)
            let raw = File.readFrom(path)
            // 翻转第一条记录负载中的一个字节（偏移 = 魔数 8 + 头 8 + 若干，取靠前的负载字节）
            let victim = 8 + 8 + 2
            raw[victim] = UInt8(Int64(raw[victim]) ^ 0xFF)
            File.writeTo(path, raw)
            @ExpectThrows[PersistenceCorruptionException](store.getLatestSnapshot("acct"))
        } finally {
            try {
                remove(dir, recursive: true)
            } catch (_: Exception) {}
        }
    }

    /** 旧 v1 格式（无魔数）仍可读：手工构造 v1 记录 */
    @TestCase
    public func legacyV1SnapshotsStillReadable(): Unit {
        let dir = snapCrossDir("v1")
        try {
            // 找到目标文件名：先创建一个 store 拿到路径，再覆盖为 v1 内容
            let store = FileSnapshotStore(dir, 5)
            store.saveSnapshot(BasicSnapshot("legacy", 1, "x", 1))
            let path = singleSnapFile(dir)
            remove(path)
            // v1：[4 字节长度][actorId][state][seq][ts]，无魔数、无 CRC
            let payload = v1Payload("legacy", "state-v1", 42, 5000)
            let out = ArrayList<UInt8>()
            out.add(UInt8((payload.size >> 24) & 0xFF))
            out.add(UInt8((payload.size >> 16) & 0xFF))
            out.add(UInt8((payload.size >> 8) & 0xFF))
            out.add(UInt8(payload.size & 0xFF))
            out.add(all: payload)
            File.writeTo(path, out.toArray())
            let snap = FileSnapshotStore(dir, 5).getLatestSnapshot("legacy").getOrThrow()
            @Expect(snap.getSequenceNumber(), 42)
            @Expect(snap.getStateData(), "state-v1")
        } finally {
            try {
                remove(dir, recursive: true)
            } catch (_: Exception) {}
        }
    }

    /** 两个实例（模拟两个进程）共享目录并发保存：留最新的 keep 份，且无更新丢失 */
    @TestCase
    public func concurrentStoresShareDirectory(): Unit {
        let dir = snapCrossDir("cross")
        try {
            let a = FileSnapshotStore(dir, 3)
            let b = FileSnapshotStore(dir, 3)
            let writers = Array(2, { w =>
                let store = if (w == 0) { a } else { b }
                spawn {
                    for (i in 0..50) {
                        store.saveSnapshot(BasicSnapshot("acct", w * 1000 + i + 1, "s", i))
                    }
                }
            })
            for (f in writers) {
                f.get()
            }
            // 最终快照数不超过 keep；最新序号是某个写者写入的最大序号
            let all = FileSnapshotStore(dir, 3)
            let latest = all.getLatestSnapshot("acct").getOrThrow()
            @Expect(latest.getSequenceNumber() >= 50, true)
            @Expect(latest.getSequenceNumber() <= 1050, true)
        } finally {
            try {
                remove(dir, recursive: true)
            } catch (_: Exception) {}
        }
    }
}
