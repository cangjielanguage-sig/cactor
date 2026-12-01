/*
 * G2-3：FileDurableStateStore 跨进程条件写（共享目录 = 协调点）
 *
 * 两个独立 store 实例指向同一目录（模拟两个进程各自打开同一共享卷），并发执行
 * "读修订号 → 写修订号 + 1"。每次成功的 upsert 必须恰好推进一次修订号：
 *   finalRevision == 1(初始) + 成功次数
 * 旧实现只有进程内 Mutex，两个实例会同时通过 check 再各自 rename，成功次数会多于修订号增量（更新丢失）。
 *
 * 与真实多进程的差别（必须如实说明）：
 *   - 这里用同一进程的两个实例验证文件锁逻辑：Mutex 不共享、文件锁照常走 link/rename，覆盖了跨实例的互斥路径；
 *   - 同一进程里两个线程的调度窗口比两个进程小，竞争不如真实多进程激烈；
 *   - 真实跨进程的完整验证需要两个 OS 进程（参考 tools/lease_contend_demo.sh 的模式），
 *     仓库没有提供直接驱动裸 FileDurableStateStore 的多进程示例二进制，本任务未新增示例（改动范围只到 persistence 与 tools）。
 *     跨进程的租约 + fencing 路径由 tools/lease_contend_demo.sh 持续覆盖。
 *   - 进程在临界区内停顿超过锁 ttl（5 s）时，接管者会进入；这一小概率场景仍需要 FencedDurableStateStore + 租约兜底。
 */
package cactor_tests.unit.persistence

import std.fs.*
import std.sync.*
import std.random.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_persistence.*

func durableStateCrossDir(): String {
    let dir = "/tmp/cactor-dstate-cross-${Random().nextUInt64()}-${Random().nextUInt64()}"
    Directory.create(dir, recursive: true)
    dir
}

@Test
public class DurableStateCrossProcessTest {
    @TestCase
    public func concurrentStoresNeverLoseUpdates(): Unit {
        let dir = durableStateCrossDir()
        try {
            let id = "shared-entity"
            let a = FileDurableStateStore(dir)
            let b = FileDurableStateStore(dir)
            a.upsert(id, 1, "init")
            let successes = AtomicInt64(0)
            let conflicts = AtomicInt64(0)
            let perWriter = 300
            let writer = { store: FileDurableStateStore, tag: String =>
                spawn {
                    for (i in 0..perWriter) {
                        try {
                            let rev = store.revisionOf(id) + 1
                            store.upsert(id, rev, "${tag}-${rev}")
                            successes.fetchAdd(1)
                        } catch (_: DurableStateConflictException) {
                            // 另一写者先推进了修订号：本次被正确拒绝，不算丢失更新
                            conflicts.fetchAdd(1)
                        }
                    }
                }
            }
            let fa = writer(a, "a")
            let fb = writer(b, "b")
            fa.get()
            fb.get()
            let reopened = FileDurableStateStore(dir)
            let finalRev = reopened.revisionOf(id)
            // 每一次成功都恰好对应一次修订号推进；无锁实现会出现 successes > finalRev - 1（后写覆盖先写）
            @Expect(finalRev, successes.load() + 1)
            @Expect(successes.load() + conflicts.load(), perWriter * 2)
            @Expect(successes.load() > 0, true)
            @Expect(finalRev > 1, true)
            // 文件内容与修订号一致，不是"修订号推进了但状态是旧的"
            let record = reopened.get(id).getOrThrow()
            @Expect(record.revision, finalRev)
            @Expect(record.state.contains("${finalRev}"), true)
        } finally {
            try {
                remove(dir, recursive: true)
            } catch (_: Exception) {}
        }
    }

    /** 关闭跨进程锁时仍可工作（旧行为开关），且不会因为锁文件残留而报错 */
    @TestCase
    public func optOutKeepsWorking(): Unit {
        let dir = durableStateCrossDir()
        try {
            let store = FileDurableStateStore(dir, crossProcessLock: false)
            store.upsert("p", 1, "v1")
            store.upsert("p", 2, "v2")
            @Expect(store.revisionOf("p"), 2)
            @Expect(store.get("p").getOrThrow().state, "v2")
        } finally {
            try {
                remove(dir, recursive: true)
            } catch (_: Exception) {}
        }
    }
}
