/*
 * 日志 v2（E8′）：期望序号拒绝双写（P10）、deleteTo 保留最高序号、零填充尾部截断（P6）、
 * 中间损坏拒绝启动、v1 旧日志迁移、组提交与批量 fsync、tags、句柄 LRU
 */
package cactor_persistence

import std.fs.*
import std.sync.*
import std.collection.*
import std.unittest.*
import std.unittest.testmacro.*

func ev(pid: String, n: Int64): Event {
    BasicEvent("${pid}-${n}", pid, "T", "data-${n}", 1000 + n)
}

func journalFileOf(dir: String, pid: String): String {
    "${dir}/${safeFileName(pid)}.journal"
}

func seqsOf(envs: Array<EventEnvelope>): String {
    let sb = StringBuilder()
    for (i in 0..envs.size) {
        if (i > 0) {
            sb.append(",")
        }
        sb.append(envs[i].sequenceNr)
    }
    sb.toString()
}

func joined(xs: Array<String>): String {
    String.join(xs, delimiter: ",")
}

@Test
public class JournalV2Test {
    @TestCase
    func appendRejectsStaleWriter(): Unit {
        let dir = freshDir("conflict")
        let store = FileEventStore(dir)
        @Expect(store.append("p", [ev("p", 1), ev("p", 2)], 0), 2)
        // 期望序号过期：一条也不写
        @ExpectThrows[JournalConflictException](store.append("p", [ev("p", 3)], 1))
        @Expect(store.highestSequenceNr("p"), 2)
        // 另一个存储实例（另一个写者）追加后，本实例按文件大小发现变化，旧期望序号被拒绝
        let other = FileEventStore(dir)
        @Expect(other.append("p", [ev("p", 3)], 2), 3)
        @ExpectThrows[JournalConflictException](store.append("p", [ev("p", 4)], 2))
        @Expect(store.append("p", [ev("p", 4)], 3), 4)
        @Expect(seqsOf(FileEventStore(dir).replay("p", 1, Int64.Max)), "1,2,3,4")
        remove(dir, recursive: true)
    }

    @TestCase
    func deleteToKeepsHighestSequenceNr(): Unit {
        let dir = freshDir("deleteto")
        let store = FileEventStore(dir)
        store.append("p", [ev("p", 1), ev("p", 2), ev("p", 3), ev("p", 4), ev("p", 5)], 0)
        store.deleteTo("p", 3)
        @Expect(seqsOf(store.replay("p", 1, Int64.Max)), "4,5")
        @Expect(store.getEvents("p").size, 2)
        // 重启后仍是同样的结果，序号按记录而不是按位置
        let reopened = FileEventStore(dir)
        @Expect(reopened.highestSequenceNr("p"), 5)
        @Expect(reopened.replay("p", 5, 5)[0].event.getEventData(), "data-5")
        reopened.deleteTo("p", 100)
        @Expect(reopened.replay("p", 1, Int64.Max).size, 0)
        @Expect(reopened.highestSequenceNr("p"), 5)
        @Expect(FileEventStore(dir).append("p", [ev("p", 6)], 5), 6)
        @Expect(exists(journalFileOf(dir, "p") + ".tmp"), false)
        remove(dir, recursive: true)
    }

    @TestCase
    func zeroFilledTailIsTruncated(): Unit {
        let dir = freshDir("zerotail")
        let store = FileEventStore(dir)
        store.append("p", [ev("p", 1), ev("p", 2), ev("p", 3)], 0)
        let path = journalFileOf(dir, "p")
        let good = FileInfo(path).size
        // 断电后文件尾被零填充（P6：此前长度为 0 的记录被当成合法记录，恢复报损坏，Actor 永远起不来）
        let f = File(path, OpenMode.Append)
        f.write(Array<UInt8>(4096, repeat: 0))
        f.close()
        let reopened = FileEventStore(dir)
        @Expect(seqsOf(reopened.replay("p", 1, Int64.Max)), "1,2,3")
        @Expect(FileInfo(path).size, good)
        @Expect(reopened.append("p", [ev("p", 4)], 3), 4)
        @Expect(FileEventStore(dir).getEvents("p").size, 4)
        remove(dir, recursive: true)
    }

    @TestCase
    func midFileCorruptionIsRefusedNotTruncated(): Unit {
        let dir = freshDir("midcorrupt")
        let store = FileEventStore(dir)
        store.append("p", [ev("p", 1), ev("p", 2), ev("p", 3)], 0)
        let path = journalFileOf(dir, "p")
        let bytes = File.readFrom(path)
        // 翻转第 2 条记录负载中的一个字节：其后第 3 条记录仍完整，说明不是尾部残缺
        let first = journalHeaderEnd(bytes).getOrThrow()
        let second = first + RECORD_HEADER_SIZE + getU32(bytes, first)
        bytes[second + RECORD_HEADER_SIZE + 12] = bytes[second + RECORD_HEADER_SIZE + 12] ^ 0xFF
        File.writeTo(path, bytes)
        @ExpectThrows[PersistenceCorruptionException](FileEventStore(dir).replay("p", 1, Int64.Max))
        // 不截断：已确认的第 3 条事件仍在文件里，等待人工处理
        @Expect(FileInfo(path).size, bytes.size)
        remove(dir, recursive: true)
    }

    @TestCase
    func legacyV1JournalIsMigrated(): Unit {
        let dir = freshDir("legacy")
        Directory.create(dir, recursive: true)
        let path = journalFileOf(dir, "acct")
        let v1 = ArrayList<UInt8>()
        for (i in 1..=3) {
            v1.add(all: RecordWriter().putString("e${i}").putString("acct").putString("Deposited")
                .putString("amount=${i}").putInt64(500 + i).toRecord())
        }
        // v1 的残缺尾部也一并丢弃
        v1.add(all: [0, 0, 0, 40, 1, 2])
        File.writeTo(path, v1.toArray())
        let store = FileEventStore(dir)
        let envs = store.replay("acct", 1, Int64.Max)
        @Expect(seqsOf(envs), "1,2,3")
        @Expect(envs[2].event.getEventData(), "amount=3")
        @Expect(envs[0].event.getTimestamp(), 501)
        @Expect(hasJournalMagic(File.readFrom(path)), true)
        @Expect(store.append("acct", [ev("acct", 4)], 3), 4)
        @Expect(FileEventStore(dir).getEvents("acct").size, 4)
        remove(dir, recursive: true)
    }

    @TestCase
    func batchIsOneFsyncAndConcurrentWritersShareFsyncs(): Unit {
        let dir = freshDir("groupcommit")
        let store = FileEventStore(dir)
        store.append("p", [ev("p", 1)], 0)
        // 一批 100 条：一次写入、一次 fsync
        let before = persistenceFsyncCount()
        let batch = Array<Event>(100, { i => ev("p", i + 2) })
        @Expect(store.append("p", batch, 1), 101)
        @Expect(persistenceFsyncCount() - before, 1)
        // 8 个线程各追加 50 条到同一日志：fsync 次数少于追加次数（组提交）
        let start = persistenceFsyncCount()
        let futures = Array(8, { t =>
            spawn {
                for (i in 0..50) {
                    store.saveEvent(BasicEvent("t${t}-${i}", "shared", "T", "x", i))
                }
            }
        })
        for (f in futures) {
            f.get()
        }
        let used = persistenceFsyncCount() - start
        @Expect(store.highestSequenceNr("shared"), 400)
        @Expect(used < 400, true)
        @Expect(FileEventStore(dir).replay("shared", 1, Int64.Max).size, 400)
        remove(dir, recursive: true)
    }

    @TestCase
    func tagsSurviveAndCanBeQueried(): Unit {
        let dir = freshDir("tags")
        let store = FileEventStore(dir)
        store.append("a", [BasicEvent("a1", "a", "T", "x", 1).withTags(["vip", "eu"])], 0)
        store.append("b", [BasicEvent("b1", "b", "T", "y", 2).withTags(["vip"]), BasicEvent("b2", "b", "T", "z", 3)], 0)
        let reopened = FileEventStore(dir)
        @Expect(joined(reopened.replay("a", 1, 1)[0].event.getTags()), "vip,eu")
        let vip = ReadJournal(reopened).currentEventsByTag("vip")
        @Expect(vip.size, 2)
        @Expect(vip[0].persistenceId, "a")
        @Expect(vip[1].event.getEventId(), "b1")
        @Expect(ReadJournal(reopened).currentEventsByTag("eu").size, 1)
        remove(dir, recursive: true)
    }

    @TestCase
    func openHandlesAreBoundedByLru(): Unit {
        let dir = freshDir("lru")
        let store = FileEventStore(dir, fsync: false, maxOpenFiles: 4)
        for (i in 0..12) {
            store.append("p${i}", [ev("p${i}", 1)], 0)
        }
        @Expect(store.openFileCount() <= 4, true)
        // 被关闭句柄的日志照常可写可读
        @Expect(store.append("p0", [ev("p0", 2)], 1), 2)
        @Expect(store.openFileCount() <= 4, true)
        for (i in 0..12) {
            @Expect(FileEventStore(dir).highestSequenceNr("p${i}"), if (i == 0) { 2 } else { 1 })
        }
        store.close()
        @Expect(store.openFileCount(), 0)
        remove(dir, recursive: true)
    }

    @TestCase
    func longPersistenceIdsUseHashedFileNames(): Unit {
        let dir = freshDir("longid")
        let longId = "tenant/" + String(Array<Rune>(300, repeat: r'长'))
        let store = FileEventStore(dir)
        @Expect(store.append(longId, [ev(longId, 1)], 0), 1)
        @Expect(safeFileName(longId).size < 100, true)
        let reopened = FileEventStore(dir)
        @Expect(reopened.highestSequenceNr(longId), 1)
        @Expect(reopened.persistenceIds().contains(longId), true)
        reopened.deleteTo(longId, 1)
        @Expect(FileEventStore(dir).persistenceIds().contains(longId), true)
        let states = FileDurableStateStore("${dir}/state")
        states.upsert(longId, 1, "s")
        @Expect(states.persistenceIds().contains(longId), true)
        @Expect(states.get(longId).getOrThrow().state, "s")
        remove(dir, recursive: true)
    }

    @TestCase
    func memoryStoreHasTheSameSemantics(): Unit {
        let store = MemoryEventStore()
        store.append("p", [ev("p", 1), ev("p", 2), ev("p", 3)], 0)
        @ExpectThrows[JournalConflictException](store.append("p", [ev("p", 4)], 2))
        store.deleteTo("p", 2)
        @Expect(seqsOf(store.replay("p", 1, Int64.Max)), "3")
        @Expect(store.highestSequenceNr("p"), 3)
        @Expect(store.append("p", [ev("p", 4)], 3), 4)
        @ExpectThrows[IllegalArgumentException](store.append("p", [ev("other", 1)], 4))
    }

    /**
     * 扩展性回归（G2-3）：打开过的日志再次 append 不再 stat。
     * 旧实现每次 append 前都 FileInfo(path).size，N 个标识逐个追加时系统调用随事件数线性增长；
     * 现在只在打开/恢复（或本进程内其他实例写过）时 stat。
     */
    @TestCase
    func appendDoesNotStatAfterOpen(): Unit {
        let dir = freshDir("nostat")
        // 句柄上限放大，保证 5000 个标识的句柄不会被 LRU 关掉（关掉后重开需要重新 stat，不算追加的锅）
        let store = FileEventStore(dir, fsync: false, maxOpenFiles: 6000)
        let ids = Array<String>(5000, { i => "acct-${i}" })
        // 每个标识先追加 3 条（首批打开文件，允许每个标识 stat 一次）
        for (id in ids) {
            store.append(id, [ev(id, 1), ev(id, 2), ev(id, 3)], 0)
        }
        let before = journalStatCounter.load()
        // 第二轮：每个标识再追加 1 条，句柄已常驻，不应触发任何 stat
        for (id in ids) {
            store.append(id, [ev(id, 4)], 3)
        }
        @Expect(journalStatCounter.load() - before, 0)
        @Expect(store.highestSequenceNr("acct-4999"), 4)
        store.close()
        remove(dir, recursive: true)
    }

    /**
     * deleteTo 不再整文件重写：数据文件大小不变，删除水位原子写入 .del；
     * 重启后已删事件不重新出现，序号不回退，后续 append 继续连续。
     */
    @TestCase
    func deleteToDoesNotRewriteJournal(): Unit {
        let dir = freshDir("delnowrite")
        let store = FileEventStore(dir)
        store.append("p", [ev("p", 1), ev("p", 2), ev("p", 3), ev("p", 4), ev("p", 5)], 0)
        let path = journalFileOf(dir, "p")
        let before = FileInfo(path).size
        store.deleteTo("p", 3)
        @Expect(FileInfo(path).size, before) // 没有重写
        @Expect(exists("${path}.del"), true) // 水位在独立文件里
        @Expect(seqsOf(store.replay("p", 1, Int64.Max)), "4,5")
        @Expect(store.highestSequenceNr("p"), 5)
        @Expect(store.append("p", [ev("p", 6)], 5), 6)
        // 重启：删除水位仍然生效（物理上 1..6 都在文件里）
        let reopened = FileEventStore(dir)
        @Expect(seqsOf(reopened.replay("p", 1, Int64.Max)), "4,5,6")
        @Expect(reopened.highestSequenceNr("p"), 6)
        reopened.deleteTo("p", 5)
        @Expect(seqsOf(FileEventStore(dir).replay("p", 1, Int64.Max)), "6")
        @Expect(FileEventStore(dir).highestSequenceNr("p"), 6)
        remove(dir, recursive: true)
    }

    /** 已删部分过半且文件够大时才惰性压缩：空间回收、事件语义不变 */
    @TestCase
    func deleteToCompactsWhenMostEventsAreDeleted(): Unit {
        let dir = freshDir("compact")
        let store = FileEventStore(dir)
        let payload = String(Array<Rune>(2000, repeat: r'x'))
        let events = Array<Event>(200, { i => BasicEvent("e${i}", "p", "T", payload, i) })
        store.append("p", events, 0)
        let path = journalFileOf(dir, "p")
        let before = FileInfo(path).size
        @Expect(before > COMPACT_THRESHOLD_BYTES, true)
        store.deleteTo("p", 190)
        let after = FileInfo(path).size
        @Expect(after < before / 4, true) // 压缩后只剩 10 条
        @Expect(seqsOf(store.replay("p", 1, Int64.Max)), joined(Array<String>(10, { i => "${191 + i}" })))
        @Expect(store.highestSequenceNr("p"), 200)
        // 重启后同样正确
        @Expect(FileEventStore(dir).replay("p", 1, Int64.Max).size, 10)
        @Expect(FileEventStore(dir).append("p", [ev("p", 201)], 200), 201)
        remove(dir, recursive: true)
    }

    /** persistenceIds 首次扫目录后走缓存：本实例新增/删除即时反映；外部（另一实例）新增需重新打开 */
    @TestCase
    func persistenceIdsUsesCache(): Unit {
        let dir = freshDir("idcache")
        let store = FileEventStore(dir)
        store.append("a", [ev("a", 1)], 0)
        let first = store.persistenceIds()
        @Expect(first.size, 1)
        @Expect(first.contains("a"), true)
        // 同一实例的新增立即出现在缓存里
        store.append("b", [ev("b", 1)], 0)
        let second = store.persistenceIds()
        @Expect(second.size, 2)
        @Expect(second.contains("a") && second.contains("b"), true)
        // 另一个实例（模拟外部写入）新增的标识，旧实例走缓存看不到；新实例能看到
        let other = FileEventStore(dir)
        other.append("c", [ev("c", 1)], 0)
        @Expect(store.persistenceIds().contains("c"), false)
        @Expect(FileEventStore(dir).persistenceIds().contains("c"), true)
        store.deleteEvents("a")
        @Expect(store.persistenceIds().contains("a"), false)
        // 缓存生效：反复调用不再扫目录（首次加载已经发生；这里的 delta 必须是 0）
        let before = persistenceIdScanCounter.load()
        for (_ in 0..100) {
            store.persistenceIds()
        }
        @Expect(persistenceIdScanCounter.load() - before, 0)
        remove(dir, recursive: true)
    }

    @TestCase
    func persistenceIdIndexHandlesManyEntities(): Unit {
        let dir = freshDir("manyids")
        let entityCount = 1000
        let writer = FileEventStore(dir, fsync: false, maxOpenFiles: 16)
        try {
            for (i in 0..entityCount) {
                let id = "entity-${i}"
                writer.append(id, [ev(id, 1)], 0)
            }
            writer.close()
            let reopened = FileEventStore(dir)
            try {
                @Expect(reopened.persistenceIds().size, entityCount)
                let scans = persistenceIdScanCounter.load()
                reopened.append("new-id", [ev("new-id", 1)], 0)
                reopened.deleteEvents("entity-0")
                let ids = reopened.persistenceIds()
                @Expect(ids.size, entityCount)
                @Expect(ids.contains("new-id"), true)
                @Expect(ids.contains("entity-0"), false)
                @Expect(persistenceIdScanCounter.load(), scans)
            } finally {
                reopened.close()
            }
        } finally {
            writer.close()
            remove(dir, recursive: true)
        }
    }

    /**
     * P2-5：标签查询剪枝。多标识、部分带标签的场景下，currentEventsByTag 只读带该标签的日志
     * （读取字节数可观测，远小于全量扫描）；内存存储走同一接口结果一致；
     * deleteTo 后标签可见事件随删除水位变化。
     */
    @TestCase
    func tagQueryIsPrunedAcrossIds(): Unit {
        let dir = freshDir("tag-prune")
        let store = FileEventStore(dir, fsync: false)
        // 10 个标识各 20 条事件，只有 p3/p7 带 "hot" 标签
        for (p in 0..10) {
            let pid = "p${p}"
            let batch = ArrayList<Event>()
            for (i in 0..20) {
                let e = BasicEvent("${pid}-${i}", pid, "T", "x", 1000 + i)
                if (p == 3 || p == 7) {
                    batch.add(e.withTags(["hot"]))
                } else {
                    batch.add(e)
                }
            }
            store.append(pid, batch.toArray(), 0)
        }
        let reopened = FileEventStore(dir)
        let before = journalReplayBytes.load()
        let hot = ReadJournal(reopened).currentEventsByTag("hot")
        let readBytes = journalReplayBytes.load() - before
        @Expect(hot.size, 40)
        @Expect(hot[0].persistenceId, "p3")
        // 剪枝生效：只读了 p3/p7 两个日志（各 20 条小事件），远小于全部 10 个日志
        @Expect(readBytes < 40 * 200, true)
        // 内存存储的索引走同一接口，结果一致
        let mem = MemoryEventStore()
        mem.append("m1", [BasicEvent("m1a", "m1", "T", "x", 1).withTags(["hot"])], 0)
        mem.append("m2", [BasicEvent("m2a", "m2", "T", "x", 2)], 0)
        let memHot = ReadJournal(mem).currentEventsByTag("hot")
        @Expect(memHot.size, 1)
        @Expect(memHot[0].persistenceId, "m1")
        // p3 的标签事件全部被 deleteTo 后：只剩 p7 的 20 条
        reopened.deleteTo("p3", 20)
        @Expect(ReadJournal(FileEventStore(dir)).currentEventsByTag("hot").size, 20)
        remove(dir, recursive: true)
    }

    /**
     * P2-5：replay 不再整文件读入——大日志只读 fromSeq 附近的一段，读取字节数远小于文件大小。
     * 同时校验稀疏锚点路径的结果与整读一致（序号连续、内容对应）。
     */
    @TestCase
    func replayReadsOnlyRequestedRangeOnLargeJournal(): Unit {
        let dir = freshDir("replay-range")
        let store = FileEventStore(dir, fsync: false)
        let payload = String(Array<Rune>(400, repeat: r'z'))
        let n: Int64 = 6000
        // 分批写入，避免单次数组过大
        var seq: Int64 = 0
        while (seq < n) {
            let base = seq
            let batch = Array<Event>(500, { i: Int64 => BasicEvent("e${base + i}", "big", "T", payload, 1000 + base + i) })
            seq = store.append("big", batch, base)
        }
        let path = journalFileOf(dir, "big")
        let fileSize = FileInfo(path).size
        @Expect(fileSize > SCAN_INDEX_MIN_BYTES, true)  // 确保走了 seek 路径
        // 只读最后 10 条：读取字节数应远小于整个文件
        let before = journalReplayBytes.load()
        let tail = store.replay("big", n - 9, n)
        let readBytes = journalReplayBytes.load() - before
        @Expect(tail.size, 10)
        @Expect(tail[0].sequenceNr, n - 9)
        @Expect(tail[9].sequenceNr, n)
        // 每次只读一个 stride 内的记录（约 1024 条 × ~430B），远小于 2.5MB+ 的文件
        @Expect(readBytes < fileSize / 2, true)
        // 从中间序号起读，内容与序号对应
        let mid = store.replay("big", 3000, 3005)
        @Expect(mid.size, 6)
        @Expect(mid[0].sequenceNr, 3000)
        @Expect(mid[0].event.getEventId(), "e2999")
        @Expect(mid[5].event.getEventId(), "e3004")
        remove(dir, recursive: true)
    }
}
