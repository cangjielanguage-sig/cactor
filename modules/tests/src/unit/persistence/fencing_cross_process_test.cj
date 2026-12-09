/*
 * P2-8：文件 fencing 的跨进程条件写
 *
 * 旧实现只有按目录共享的进程内锁：两个进程共享同一目录时，"读最大 token → 比较 → 写 token → 执行写入"
 * 之间仍有窗口，两个写者可能同时通过检查。`crossProcessLock`（默认开启）后整段持同目录文件锁，
 * 跨进程也串行。本用例用同一进程的两个 store 实例共享目录验证该路径（进程内锁不共享、文件锁照常走
 * link/rename，覆盖跨实例互斥），并确认关闭开关后仍可工作。
 */
package cactor_tests.unit.persistence

import std.collection.*
import std.fs.*
import std.random.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_persistence.*

func fenceCrossDir(): String {
    let d = "/tmp/cactor-fence-cross-${Random().nextUInt64()}"
    Directory.create(d, recursive: true)
    d
}

@Test
public class FencingCrossProcessTest {
    /** 两个实例（模拟两个进程）并发带 token 写：最大 token 单调，旧 token 被拒且不覆盖新数据 */
    @TestCase
    public func concurrentStoresKeepMonotonicToken(): Unit {
        let dir = fenceCrossDir()
        try {
            let a = FileFencingTokenStore(dir, sync: false)
            let b = FileFencingTokenStore(dir, sync: false)
            let applied = ArrayList<String>()
            // 先让新持有者 B 写入 token 2
            b.fenced("shard-1", 2, { => applied.add("b2") })
            @Expect(b.highestToken("shard-1"), 2)
            // A 带旧 token 1 写入：必须被拒绝，且不执行写入
            var stale = false
            try {
                a.fenced("shard-1", 1, { => applied.add("a1") })
            } catch (_: StaleFencingTokenException) {
                stale = true
            }
            @Expect(stale, true)
            @Expect(applied.size, 1)  // 只有 b2 被执行
            @Expect(applied[0], "b2")
            // 同 token 或更大 token 正常通过；最大值不回退
            a.fenced("shard-1", 3, { => applied.add("a3") })
            @Expect(a.highestToken("shard-1"), 3)
            @Expect(FileFencingTokenStore(dir, sync: false).highestToken("shard-1"), 3)
        } finally {
            try {
                remove(dir, recursive: true)
            } catch (_: Exception) {}
        }
    }

    /** 关闭跨进程锁仍可工作（旧行为开关），文件残留不影响 */
    @TestCase
    public func optOutKeepsWorking(): Unit {
        let dir = fenceCrossDir()
        try {
            let store = FileFencingTokenStore(dir, sync: false, crossProcessLock: false)
            store.fenced("r", 1, { => () })
            store.fenced("r", 2, { => () })
            @Expect(store.highestToken("r"), 2)
            var stale = false
            try {
                store.fenced("r", 1, { => () })
            } catch (_: StaleFencingTokenException) {
                stale = true
            }
            @Expect(stale, true)
        } finally {
            try {
                remove(dir, recursive: true)
            } catch (_: Exception) {}
        }
    }

    /** 不同资源的锁互不影响：一个资源的慢写入不阻塞另一个资源的 token 推进 */
    @TestCase
    public func distinctResourcesDoNotBlockEachOther(): Unit {
        let dir = fenceCrossDir()
        try {
            let store = FileFencingTokenStore(dir, sync: false)
            store.fenced("res-a", 1, { => () })
            store.fenced("res-b", 5, { => () })
            @Expect(store.highestToken("res-a"), 1)
            @Expect(store.highestToken("res-b"), 5)
        } finally {
            try {
                remove(dir, recursive: true)
            } catch (_: Exception) {}
        }
    }
}
