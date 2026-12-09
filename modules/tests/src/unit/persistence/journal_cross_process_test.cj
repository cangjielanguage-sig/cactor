/*
 * P1-20 / P1-21：日志跨进程写安全（共享目录 = 协调点）
 *
 * 背景：进程内版本号只覆盖本进程的其他实例；两个 OS 进程共享目录时，"读最高序号 → 校验 → 写"不是原子的，
 * 且压缩用 rename 替换 inode 后，另一进程持有的追加句柄仍指向被 unlink 的旧文件（写入不可见）。
 *
 * 开启 `crossProcessLock: true` 后，每次读写临界区先取同目录文件锁（link(2) 原子创建 + 到期认领），
 * 并在锁内按"磁盘大小 + 删除水位"重载：跨进程写者被串行化，压缩替换文件后追加句柄重新对齐。
 *
 * 与真实多进程的差别（如实说明）：本用例在同一进程里用两个 store 实例共享目录，验证的是
 * "锁 + 磁盘状态重载"这条路径；进程内版本号恰好也会触发重载，所以它不能单独证明跨进程行为，
 * 但能守住不变量：并发写永远不产生重复序号/损坏日志，压缩后追加不丢。真实跨进程覆盖见
 * tools/lease_contend_demo.sh 与 tools/journal_crash_demo.sh 的模式。
 */
package cactor_tests.unit.persistence

import std.collection.*
import std.fs.*
import std.random.*
import std.sync.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_persistence.*

func journalCrossDir(): String {
    let dir = "/tmp/cactor-journal-cross-${Random().nextUInt64()}-${Random().nextUInt64()}"
    Directory.create(dir, recursive: true)
    dir
}

func crossEv(pid: String, n: Int64): Event {
    BasicEvent("${pid}-${n}", pid, "T", "data-${n}", 1000 + n)
}

@Test
public class JournalCrossProcessTest {
    /**
     * 两个写者并发"读最高序号 → append(expected)"：开启跨进程锁后，
     * 每次成功的 append 都恰好推进一个序号，不出现重复序号导致整条日志不可读。
     */
    @TestCase
    public func concurrentWritersNeverCorruptLog(): Unit {
        let dir = journalCrossDir()
        try {
            let a = FileEventStore(dir, fsync: false, crossProcessLock: true)
            let b = FileEventStore(dir, fsync: false, crossProcessLock: true)
            a.append("p", [crossEv("p", 1)], 0)
            let successes = AtomicInt64(0)
            let conflicts = AtomicInt64(0)
            let perWriter = 150
            let writer = { store: FileEventStore, tag: String =>
                spawn {
                    for (i in 0..perWriter) {
                        try {
                            let next = store.highestSequenceNr("p") + 1
                            store.append("p", [BasicEvent("${tag}-${i}", "p", "T", "${tag}", 2000 + i)], next - 1)
                            successes.fetchAdd(1)
                        } catch (_: JournalConflictException) {
                            // 另一写者先推进了：本次被正确拒绝，而不是写进重复序号
                            conflicts.fetchAdd(1)
                        }
                    }
                }
            }
            let fa = writer(a, "a")
            let fb = writer(b, "b")
            fa.get()
            fb.get()
            // 不变量：成功的每一次都恰好对应一个序号推进；无重复序号、无损坏
            let reopened = FileEventStore(dir, fsync: false, crossProcessLock: true)
            let finalHighest = reopened.highestSequenceNr("p")
            @Expect(finalHighest, successes.load() + 1)
            @Expect(successes.load() + conflicts.load(), perWriter * 2)
            @Expect(successes.load() > 0, true)
            // 整条日志仍可完整读取且序号连续（旧实现会出现重复序号 → 扫描判损坏）
            let envs = reopened.replay("p", 1, Int64.Max)
            @Expect(envs.size, finalHighest)
            for (i in 0..envs.size) {
                @Expect(envs[i].sequenceNr, i + 1)
            }
        } finally {
            try {
                remove(dir, recursive: true)
            } catch (_: Exception) {}
        }
    }

    /**
     * P1-21：一个实例压缩（rename 替换 inode）后，另一个实例继续追加不能丢写。
     * 第二个实例在 append 的临界区内按磁盘大小发现文件已变，重载并让追加句柄指向新文件。
     */
    @TestCase
    public func appendAfterOtherInstanceCompactedIsNotLost(): Unit {
        let dir = journalCrossDir()
        try {
            let payload = String(Array<Rune>(2000, repeat: r'x'))
            let writer = FileEventStore(dir, fsync: false, crossProcessLock: true)
            let events = Array<Event>(200, { i => BasicEvent("e${i}", "p", "T", payload, i) })
            writer.append("p", events, 0)
            // 第二个实例在压缩前已加载（持有旧文件缓存/句柄路径）
            let other = FileEventStore(dir, fsync: false, crossProcessLock: true)
            @Expect(other.highestSequenceNr("p"), 200)
            // 第一个实例触发惰性压缩：只有 10 条存活
            writer.deleteTo("p", 190)
            @Expect(writer.replay("p", 1, Int64.Max).size, 10)
            // 第二个实例继续追加：必须落在新文件里、可被第三个实例读到
            @Expect(other.append("p", [crossEv("p", 201)], 200), 201)
            @Expect(other.append("p", [crossEv("p", 202)], 201), 202)
            let reopened = FileEventStore(dir, fsync: false, crossProcessLock: true)
            let envs = reopened.replay("p", 1, Int64.Max)
            @Expect(envs.size, 12)
            @Expect(envs[10].sequenceNr, 201)
            @Expect(envs[11].sequenceNr, 202)
            @Expect(reopened.highestSequenceNr("p"), 202)
        } finally {
            try {
                remove(dir, recursive: true)
            } catch (_: Exception) {}
        }
    }

    /** 锁文件（.wlock）不会被 persistenceIds 当成日志标识；默认（不开锁）路径仍正常工作 */
    @TestCase
    public func lockFileHiddenAndDefaultPathWorks(): Unit {
        let dir = journalCrossDir()
        try {
            let store = FileEventStore(dir, fsync: false, crossProcessLock: true)
            store.append("p", [crossEv("p", 1)], 0)
            let reopened = FileEventStore(dir, fsync: false, crossProcessLock: true)
            @Expect(reopened.persistenceIds().contains("p"), true)
            @Expect(reopened.append("p", [crossEv("p", 2)], 1), 2)
            // 默认构造（不开跨进程锁）保持 1.x 行为
            let plain = FileEventStore(dir, fsync: false)
            @Expect(plain.append("p", [crossEv("p", 3)], 2), 3)
            @Expect(plain.replay("p", 1, Int64.Max).size, 3)
        } finally {
            try {
                remove(dir, recursive: true)
            } catch (_: Exception) {}
        }
    }
}
