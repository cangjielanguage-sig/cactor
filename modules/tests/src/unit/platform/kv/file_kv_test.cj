/*
 * CActor Platform.KV - 单节点文件实现（F6 的第二种本地实现）
 *
 * 覆盖：往返 / 前缀列举 / 删除、重新打开后数据仍在、删除后重写走墓碑修订号、
 * 并发 incr 的原子性（进程内由互斥锁串行化），以及租约 + fencing 下丢失租约后拒绝写入。
 */
package cactor_tests.unit.platform.kv

import std.collection.*
import std.fs.*
import std.random.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_foundation.coordination.*
import cactor_persistence.{LeaseNotHeldException}
import cactor_platform.kv.*

func fileKvTestDir(): String {
    let dir = "/tmp/cactor-file-kv-${Random().nextUInt64()}"
    Directory.create(dir, recursive: true)
    dir
}

func cleanupFileKvTestDir(dir: String): Unit {
    try {
        remove(dir, recursive: true)
    } catch (_: Exception) {}
}

@Test
public class FileKvStoreTest {
    @TestCase
    public func fileKvRoundTripsAndPersistsAcrossReopen(): Unit {
        let dir = fileKvTestDir()
        try {
            let kv = FileKvStore(dir)
            @Expect(kv.get("a").isNone(), true)
            kv.put("a", "1")
            kv.put("ab", "2")
            kv.put("b", "3")
            @Expect(kv.get("a") ?? "", "1")
            @Expect(kv.keys().size, 3)
            @Expect(kv.list("a").size, 2)
            @Expect(kv.delete("a"), true)
            @Expect(kv.delete("a"), false)
            @Expect(kv.get("a").isNone(), true)
            @Expect(kv.list("a").size, 1)

            // 重新打开同一目录：未删除的键仍在，删除的键不复活
            let reopened = FileKvStore(dir)
            @Expect(reopened.get("ab") ?? "", "2")
            @Expect(reopened.get("a").isNone(), true)
            @Expect(reopened.keys().size, 2)

            // 删除后再次写入：修订号从墓碑继续，不会被误判为冲突
            reopened.put("a", "9")
            @Expect(reopened.get("a") ?? "", "9")
            @Expect(reopened.keys().size, 3)
        } finally {
            cleanupFileKvTestDir(dir)
        }
    }

    @TestCase
    public func fileKvIncrIsAtomicUnderConcurrency(): Unit {
        let dir = fileKvTestDir()
        try {
            let kv = FileKvStore(dir)
            let workers = 8
            let perWorker = 500
            let futures = ArrayList<Future<Unit>>()
            for (_ in 0..workers) {
                futures.add(spawn {
                    for (_ in 0..perWorker) {
                        kv.incr("counter", 1)
                    }
                })
            }
            for (f in futures) {
                f.get()
            }
            @Expect(kv.get("counter") ?? "", (workers * perWorker).toString())
            @Expect(kv.incr("counter", -5), Int64(workers * perWorker - 5))
            @Expect(kv.get("counter") ?? "", (workers * perWorker - 5).toString())
        } finally {
            cleanupFileKvTestDir(dir)
        }
    }

    /** 租约 + fencing：释放租约后旧实例的写入被拒绝；新持有者用更大的 token 继续写 */
    @TestCase
    public func fileKvWithLeaseRejectsWritesAfterLeaseReleased(): Unit {
        let dir = fileKvTestDir()
        try {
            let leaseStore = InMemoryLeaseStore()
            let settings = LeaseSettings("file-kv-lease", "owner-a")
            let leaseA = InMemoryLease(leaseStore, settings)
            @Expect(leaseA.acquire({ _ => () }), true)
            let kvA = FileKvStore(dir, leaseA)
            kvA.put("k", "v1")
            @Expect(kvA.get("k") ?? "", "v1")

            @Expect(leaseA.release(), true)
            var rejected = false
            try {
                kvA.put("k", "v2")
            } catch (_: LeaseNotHeldException) {
                rejected = true
            }
            @Expect(rejected, true)
            // 读不需要租约，仍是最后一次成功写入的值
            @Expect(kvA.get("k") ?? "", "v1")

            // 新持有者拿到严格递增的 token 后继续写
            let leaseB = InMemoryLease(leaseStore, settings.withOwnerName("owner-b"))
            @Expect(leaseB.acquire({ _ => () }), true)
            let kvB = FileKvStore(dir, leaseB)
            kvB.put("k", "v3")
            @Expect(kvB.get("k") ?? "", "v3")
            @Expect(leaseB.release(), true)
        } finally {
            cleanupFileKvTestDir(dir)
        }
    }
}
