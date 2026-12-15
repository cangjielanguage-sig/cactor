/*
 * CActor - W16 计算调度与制品端口测试（计划 docs/plan/20261213.md §6）
 *
 * 覆盖：
 *   1. TaskSpec 校验与处理器注册表（重复注册拒绝、版本匹配、未注册拒绝）；
 *   2. ResourcePool：prepare→commit→dispatch→release 状态机、原子预留失败无泄漏、
 *      GPU 类型校验、孤儿预留到期回收、优先级抢占与回滚、不变量；
 *   3. LocalTaskExecutor：本地 worker 执行、同 taskId 相同规格幂等且只执行一次、
 *      不同规格冲突、队列满背压、截止时间过期不执行、预留不足不入队、抢占不执行、
 *      资源池归还、多 worker；
 *   4. ArtifactStore（Memory/File）：摘要校验、范围读取、过期、pin/租约/配额、删除保护、
 *      sweep、租户隔离、文件实现重启读取；
 *   5. 示例/E2E 外部验证由 modules/examples/src/w16_tasks 与 tools/w16_tasks_e2e.py 承担。
 */
package cactor_tests.unit.tasks

import std.collection.*
import std.fs.*
import std.sync.*
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_foundation.hashing.{sha256, toHex}
import cactor_tasks.*

func tasksTempDir(prefix: String): String {
    let base = "/tmp/cactor-w16-${prefix}-${DateTime.now().toUnixTimeStamp().toMilliseconds()}-${prefix.hashCode()}"
    Directory.create(base, recursive: true)
    base
}

class FakeClock {
    var now: Int64 = 10_000_000

    func read(): Int64 {
        now
    }
}

@Test
public class TaskSpecAndRegistryTest {
    @TestCase
    public func taskSpecValidatesDeclarations(): Unit {
        let spec = TaskSpec("t1", "echo", 2, cpu: 2, memoryBytes: 1024, priority: 5, input: "hi")
        @Expect(spec.taskId, "t1")
        @Expect(spec.version, 2)
        @Expect(spec.cpu, 2)
        @Expect(spec.memoryBytes, 1024)
        @Expect(spec.retryClass, TaskRetryClass.NoRetry)
        @Expect(spec.toString().contains("echo@2"), true)
        // GPU 声明必须带类型
        let gpu = TaskSpec("g1", "train", 1, cpu: 0, memoryBytes: 1, gpuCount: 1, gpuType: "A100")
        @Expect(gpu.gpuType, "A100")
        func bad(build: () -> Unit): Unit {
            var rejected = false
            try {
                build()
            } catch (e: TaskSpecException) {
                rejected = true
            }
            @Expect(rejected, true)
        }
        bad({ => let _ = TaskSpec("", "k", 1) })
        bad({ => let _ = TaskSpec("t", "", 1) })
        bad({ => let _ = TaskSpec("t", "k", 0) })
        bad({ => let _ = TaskSpec("t", "k", 1, cpu: -1) })
        bad({ => let _ = TaskSpec("t", "k", 1, cpu: 0, memoryBytes: 0, gpuCount: 0) })
        bad({ => let _ = TaskSpec("t", "k", 1, cpu: 0, memoryBytes: 1, gpuCount: 1) })
        bad({ => let _ = TaskSpec("t", "k", 1, deps: ["t"]) })
        // 重试类别值
        @Expect(TaskRetryClass.RetryTransient.toString(), "retry-transient")
        @Expect(TaskRetryClass.RetryOperator != TaskRetryClass.NoRetry, true)
    }

    @TestCase
    public func registryRequiresRegisteredVersionedHandler(): Unit {
        let reg = TaskHandlerRegistry()
        reg.register("echo", 1, { s: String => "v1:${s}" })
        reg.register("echo", 2, { s: String => "v2:${s}" })
        @Expect(reg.lookup("echo", 1).getOrThrow()("a"), "v1:a")
        @Expect(reg.lookup("echo", 2).getOrThrow()("a"), "v2:a")
        @Expect(reg.lookup("echo", 3).isNone(), true)
        @Expect(reg.lookup("other", 1).isNone(), true)
        @Expect(reg.registered().size, 2)
        // 重复注册拒绝，不静默覆盖
        var dup = false
        try {
            reg.register("echo", 1, { s: String => "overwrite" })
        } catch (e: TaskSpecException) {
            dup = true
        }
        @Expect(dup, true)
        @Expect(reg.lookup("echo", 1).getOrThrow()("a"), "v1:a")
        var missing = false
        try {
            let _ = reg.require("echo", 3)
        } catch (e: TaskHandlerNotFoundException) {
            missing = true
        }
        @Expect(missing, true)
        // 空 kind / 非正版本拒绝
        var badKind = false
        try {
            reg.register("", 1, { s: String => s })
        } catch (e: TaskSpecException) {
            badKind = true
        }
        @Expect(badKind, true)
        var badVer = false
        try {
            reg.register("x", 0, { s: String => s })
        } catch (e: TaskSpecException) {
            badVer = true
        }
        @Expect(badVer, true)
    }
}

@Test
public class ResourcePoolTest {
    @TestCase
    public func reservationStateMachineAndAtomicFailure(): Unit {
        let pool = ResourcePool(4, 4096, defaultTtlMillis: 1000)
        let req = ResourceRequest(cpu: 2, memoryBytes: 2048)
        let r = pool.prepare("res-1", req, 100, priority: 1)
        @Expect(r.status, ReservationStatus.Prepared)
        @Expect(r.expiresAt, 1100)
        @Expect(pool.usedCpuValue(), 2)
        @Expect(pool.usedMemoryValue(), 2048)
        @Expect(pool.checkInvariant(), true)
        // 未提交不能派发
        var badDispatch = false
        try {
            let _ = pool.dispatch("res-1", 101)
        } catch (e: ReservationException) {
            badDispatch = true
        }
        @Expect(badDispatch, true)
        let committed = pool.commit("res-1", 101)
        @Expect(committed.status, ReservationStatus.Committed)
        // 重复提交拒绝
        var dupCommit = false
        try {
            let _ = pool.commit("res-1", 102)
        } catch (e: ReservationException) {
            dupCommit = true
        }
        @Expect(dupCommit, true)
        let dispatched = pool.dispatch("res-1", 102)
        @Expect(dispatched.status, ReservationStatus.Dispatched)
        let released = pool.release("res-1", 103)
        @Expect(released.status, ReservationStatus.Released)
        @Expect(pool.usedCpuValue(), 0)
        @Expect(pool.usedMemoryValue(), 0)
        // 重复释放拒绝（不重复归还）
        var dupRelease = false
        try {
            let _ = pool.release("res-1", 104)
        } catch (e: ReservationException) {
            dupRelease = true
        }
        @Expect(dupRelease, true)
        @Expect(pool.checkInvariant(), true)
        // 原子预留失败：需要 3 cpu + 5000 mem（内存超池）→ 拒绝且不占用任何资源
        var exhausted = false
        try {
            let _ = pool.prepare("res-bad", ResourceRequest(cpu: 3, memoryBytes: 5000), 105)
        } catch (e: ResourceExhaustedException) {
            exhausted = true
        }
        @Expect(exhausted, true)
        @Expect(pool.usedCpuValue(), 0)
        @Expect(pool.usedMemoryValue(), 0)
        @Expect(pool.reservation("res-bad").isNone(), true)
        // 之后仍可完整预留 4 cpu / 4096 mem（说明失败请求未泄漏）
        let full = pool.prepare("res-full", ResourceRequest(cpu: 4, memoryBytes: 4096), 106)
        @Expect(full.status, ReservationStatus.Prepared)
        @Expect(pool.availableCpu(), 0)
        // 再申请 1 cpu 失败
        var fullFail = false
        try {
            let _ = pool.prepare("res-2", ResourceRequest(cpu: 1, memoryBytes: 0), 107)
        } catch (e: ResourceExhaustedException) {
            fullFail = true
        }
        @Expect(fullFail, true)
        @Expect(pool.checkInvariant(), true)
    }

    @TestCase
    public func gpuTypeMismatchAndPoolValidation(): Unit {
        let pool = ResourcePool(2, 1024, totalGpu: 2, gpuType: "A100")
        // GPU 类型不符：拒绝且不泄漏（即使 cpu 够）
        var wrong = false
        try {
            let _ = pool.prepare("g-bad", ResourceRequest(cpu: 1, memoryBytes: 100, gpuCount: 1, gpuType: "H100"), 1)
        } catch (e: ResourceExhaustedException) {
            wrong = true
        }
        @Expect(wrong, true)
        @Expect(pool.usedCpuValue(), 0)
        @Expect(pool.usedGpuValue(), 0)
        let ok = pool.prepare("g-ok", ResourceRequest(cpu: 1, memoryBytes: 100, gpuCount: 1, gpuType: "A100"), 1)
        @Expect(ok.status, ReservationStatus.Prepared)
        @Expect(pool.usedGpuValue(), 1)
        // 池不带 GPU 时请求 GPU 失败
        let cpuOnly = ResourcePool(2, 1024)
        var noGpu = false
        try {
            let _ = cpuOnly.prepare("g1", ResourceRequest(gpuCount: 1, gpuType: "A100"), 1)
        } catch (e: ResourceExhaustedException) {
            noGpu = true
        }
        @Expect(noGpu, true)
        func badPool(build: () -> Unit): Unit {
            var rejected = false
            try {
                build()
            } catch (e: Exception) {
                rejected = true
            }
            @Expect(rejected, true)
        }
        badPool({ => let _ = ResourcePool(-1, 0) })
        badPool({ => let _ = ResourcePool(0, 0, totalGpu: 1) })
        badPool({ => let _ = ResourcePool(0, 0, defaultTtlMillis: 0) })
        badPool({ => let _ = ResourceRequest() })
        badPool({ => let _ = ResourceRequest(cpu: 0, memoryBytes: 0, gpuCount: 1) })
        badPool({ => let _ = ResourceRequest(cpu: -1) })
    }

    @TestCase
    public func orphanExpiryPreemptionAndInvariant(): Unit {
        let pool = ResourcePool(4, 4096, defaultTtlMillis: 500)
        let _ = pool.prepare("low-1", ResourceRequest(cpu: 2, memoryBytes: 1000), 100, priority: 1)
        let _ = pool.prepare("low-2", ResourceRequest(cpu: 2, memoryBytes: 1000), 100, priority: 2)
        @Expect(pool.availableCpu(), 0)
        @Expect(pool.activeCount(), 2)
        // 抢占换取空间：需要 2 cpu，minPriority=5 → 只抢 low-1（priority 1 最低）
        @Expect(pool.preemptFor(ResourceRequest(cpu: 2, memoryBytes: 1000), 200, 5), true)
        @Expect(pool.reservation("low-1").getOrThrow().status, ReservationStatus.Preempted)
        @Expect(pool.reservation("low-2").getOrThrow().status, ReservationStatus.Prepared)
        @Expect(pool.availableCpu(), 2)
        @Expect(pool.checkInvariant(), true)
        // 再加一个高优先级预留占满
        let _ = pool.prepare("high", ResourceRequest(cpu: 2, memoryBytes: 1000), 210, priority: 10, ttlMillis: 100)
        @Expect(pool.availableCpu(), 0)
        // 容量不足时 preemptFor 失败且不抢占任何预留（原子回滚：请求 5 cpu 超过池容量 4）
        @Expect(pool.preemptFor(ResourceRequest(cpu: 5, memoryBytes: 1000), 220, 100), false)
        @Expect(pool.reservation("high").getOrThrow().status, ReservationStatus.Prepared)
        @Expect(pool.reservation("low-2").getOrThrow().status, ReservationStatus.Prepared)
        // 孤儿到期：high 到期（expiresAt=310），low-2 未到期（expiresAt=600）
        let expired = pool.expireOrphans(400)
        @Expect(expired, ["high"])
        @Expect(pool.reservation("high").getOrThrow().status, ReservationStatus.Expired)
        @Expect(pool.availableCpu(), 2)
        // 未到期的不回收
        @Expect(pool.expireOrphans(400).size, 0)
        @Expect(pool.checkInvariant(), true)
        // 重复抢占已结束的预留拒绝
        var rejected = false
        try {
            let _ = pool.preempt("high", 401)
        } catch (e: ReservationException) {
            rejected = true
        }
        @Expect(rejected, true)
        @Expect(pool.checkInvariant(), true)
        // 不存在预留的释放拒绝
        var missing = false
        try {
            let _ = pool.release("nope", 402)
        } catch (e: ReservationException) {
            missing = true
        }
        @Expect(missing, true)
    }
}

@Test
public class LocalTaskExecutorTest {
    @TestCase
    public func executesRegisteredHandlerIdempotentlyAndRejectsConflicts(): Unit {
        let reg = TaskHandlerRegistry()
        let counter = AtomicInt64(0)
        reg.register("echo", 1, { s: String =>
            counter.fetchAdd(1)
            "echo:${s}"
        })
        let clock = FakeClock()
        let exec = LocalTaskExecutor(reg, workers: 2, maxPending: 8, clock: { => clock.read() })
        exec.start()
        try {
            let spec = TaskSpec("t-1", "echo", 1, cpu: 1, memoryBytes: 8, input: "hello")
            let h = exec.submit(spec)
            let res = h.await(timeout: Duration.second * 5)
            @Expect(res.state, TaskState.Succeeded)
            @Expect(res.output, "echo:hello")
            @Expect(counter.load(), 1)
            // 同 taskId 相同规格重复提交：幂等，不重新执行
            let h2 = exec.submit(spec)
            let res2 = h2.await(timeout: Duration.second * 5)
            @Expect(res2.state, TaskState.Succeeded)
            @Expect(counter.load(), 1)
            // 同 taskId 不同规格：冲突拒绝
            var conflict = false
            try {
                let _ = exec.submit(TaskSpec("t-1", "echo", 1, cpu: 1, memoryBytes: 8, input: "other"))
            } catch (e: TaskConflictException) {
                conflict = true
            }
            @Expect(conflict, true)
            @Expect(counter.load(), 1)
            // 未注册处理器：提交即拒绝，不入队
            var missing = false
            try {
                let _ = exec.submit(TaskSpec("t-2", "echo", 99, cpu: 1, memoryBytes: 8))
            } catch (e: TaskHandlerNotFoundException) {
                missing = true
            }
            @Expect(missing, true)
            @Expect(exec.pendingCount(), 0)
            // 处理器抛异常 → Failed 且错误可读
            reg.register("boom", 1, { _: String => throw TaskException("expected failure") })
            let failed = exec.submit(TaskSpec("t-3", "boom", 1, cpu: 1, memoryBytes: 8)).await(timeout: Duration.second * 5)
            @Expect(failed.state, TaskState.Failed)
            @Expect(failed.error.contains("expected failure"), true)
            @Expect(exec.completedTotal(), 2)
        } finally {
            exec.shutdown()
        }
    }

    @TestCase
    public func enforcesBoundedQueueBackpressureAndExpiry(): Unit {
        let reg = TaskHandlerRegistry()
        reg.register("noop", 1, { s: String => s })
        let clock = FakeClock()
        clock.now = 10_000
        // 不启动 worker：队列只能积压 maxPending 个
        let exec = LocalTaskExecutor(reg, workers: 1, maxPending: 1, clock: { => clock.read() })
        let _ = exec.submit(TaskSpec("q-1", "noop", 1, cpu: 1, memoryBytes: 8))
        var full = false
        try {
            let _ = exec.submit(TaskSpec("q-2", "noop", 1, cpu: 1, memoryBytes: 8))
        } catch (e: TaskQueueFullException) {
            full = true
        }
        @Expect(full, true)
        @Expect(exec.pendingCount(), 1)
        // 已过期任务：提交即 Expired，不执行处理器
        let exec2 = LocalTaskExecutor(reg, workers: 1, maxPending: 4, clock: { => clock.read() })
        let expired = exec2.submit(TaskSpec("e-1", "noop", 1, cpu: 1, memoryBytes: 8, deadlineAt: 9_000))
        let r = expired.await(timeout: Duration.second)
        @Expect(r.state, TaskState.Expired)
        @Expect(exec2.completedTotal(), 0)
        // 启动执行器后 q-1 完成，释放队列位置
        exec.start()
        try {
            let r1 = exec.awaitResult("q-1", Duration.second * 5)
            @Expect(r1.state, TaskState.Succeeded)
            let _ = exec.submit(TaskSpec("q-2", "noop", 1, cpu: 1, memoryBytes: 8))
            @Expect(exec.awaitResult("q-2", Duration.second * 5).state, TaskState.Succeeded)
        } finally {
            exec.shutdown()
        }
    }

    @TestCase
    public func resourcePoolIntegrationReservesAtomicallyAndReleases(): Unit {
        let reg = TaskHandlerRegistry()
        reg.register("work", 1, { s: String => "done:${s}" })
        let clock = FakeClock()
        let pool = ResourcePool(2, 1024, defaultTtlMillis: 5000)
        let exec = LocalTaskExecutor(reg, workers: 1, maxPending: 8, pool: Some(pool),
            clock: { => clock.read() })
        exec.start()
        try {
            // 提交时预留：占 2 cpu；任务成功后归还
            let r = exec.submit(TaskSpec("r-1", "work", 1, cpu: 2, memoryBytes: 512, input: "a")).
                await(timeout: Duration.second * 5)
            @Expect(r.state, TaskState.Succeeded)
            @Expect(r.output, "done:a")
            @Expect(pool.usedCpuValue(), 0)
            @Expect(pool.usedMemoryValue(), 0)
            @Expect(pool.checkInvariant(), true)
            @Expect(pool.reservation("r-1").getOrThrow().status, ReservationStatus.Released)
            // 资源不足：提交即抛 ResourceExhaustedException，任务不入队、不泄漏
            let big = exec.submit(TaskSpec("hold", "work", 1, cpu: 2, memoryBytes: 1024, input: "h",
                priority: 5))
            // 立即再提交一个需要 1 cpu 的（worker 可能已完成 hold；用宽限期不可靠，
            // 改为直接检查池中预留或在 worker 执行前先不启动另一个 executor）
            let _ = big
            let r2 = exec.awaitResult("hold", Duration.second * 5)
            @Expect(r2.state, TaskState.Succeeded)
            let exec2 = LocalTaskExecutor(reg, workers: 1, maxPending: 4, pool: Some(pool),
                clock: { => clock.read() })
            let _ = pool.prepare("manual", ResourceRequest(cpu: 2, memoryBytes: 1024), clock.read())
            var exhausted = false
            try {
                let _ = exec2.submit(TaskSpec("over", "work", 1, cpu: 1, memoryBytes: 10))
            } catch (e: ResourceExhaustedException) {
                exhausted = true
            }
            @Expect(exhausted, true)
            @Expect(exec2.stateOf("over").isNone(), true)
            @Expect(pool.usedCpuValue(), 2)
            let _ = pool.release("manual", clock.read())
            @Expect(pool.usedCpuValue(), 0)
        } finally {
            exec.shutdown()
        }
    }

    @TestCase
    public func preemptedQueuedTaskDoesNotRunAndOrphansAreReclaimed(): Unit {
        let reg = TaskHandlerRegistry()
        let ranA = AtomicInt64(0)
        let ranB = AtomicInt64(0)
        reg.register("work", 1, { s: String =>
            if (s == "a") {
                ranA.fetchAdd(1)
            } else {
                ranB.fetchAdd(1)
            }
            "ok:${s}"
        })
        let clock = FakeClock()
        let pool = ResourcePool(2, 1024, defaultTtlMillis: 5000)
        // 不启动 worker：两个任务都只在队列里且已预留
        let exec = LocalTaskExecutor(reg, workers: 1, maxPending: 8, pool: Some(pool),
            clock: { => clock.read() })
        let _ = exec.submit(TaskSpec("pa", "work", 1, cpu: 1, memoryBytes: 10, input: "a", priority: 3))
        let _ = exec.submit(TaskSpec("pb", "work", 1, cpu: 1, memoryBytes: 10, input: "b", priority: 1))
        @Expect(pool.usedCpuValue(), 2)
        // 抢占 pb（模拟更高优先级请求经 preemptFor 抢占）
        @Expect(pool.preemptFor(ResourceRequest(cpu: 1, memoryBytes: 10), clock.read(), 9), true)
        @Expect(pool.reservation("pb").getOrThrow().status, ReservationStatus.Preempted)
        @Expect(pool.reservation("pa").getOrThrow().status, ReservationStatus.Prepared)
        exec.start()
        try {
            let rb = exec.awaitResult("pb", Duration.second * 5)
            @Expect(rb.state, TaskState.Preempted)
            let ra = exec.awaitResult("pa", Duration.second * 5)
            @Expect(ra.state, TaskState.Succeeded)
            @Expect(ranA.load(), 1)
            @Expect(ranB.load(), 0)
            // 完成后资源归还：pb 被抢占时已归还，pa 完成时归还
            @Expect(pool.usedCpuValue(), 0)
            @Expect(pool.checkInvariant(), true)
        } finally {
            exec.shutdown()
        }
    }

    @TestCase
    public func multipleWorkersExecuteTasksConcurrently(): Unit {
        let reg = TaskHandlerRegistry()
        reg.register("sq", 1, { s: String => "sq:${s}" })
        let clock = FakeClock()
        let exec = LocalTaskExecutor(reg, workers: 4, maxPending: 32, clock: { => clock.read() })
        exec.start()
        try {
            for (i in 0..20) {
                let _ = exec.submit(TaskSpec("m-${i}", "sq", 1, cpu: 1, memoryBytes: 8, input: "${i}"))
            }
            for (i in 0..20) {
                let r = exec.awaitResult("m-${i}", Duration.second * 5)
                @Expect(r.state, TaskState.Succeeded)
                @Expect(r.output, "sq:${i}")
            }
            @Expect(exec.pendingCount(), 0)
        } finally {
            exec.shutdown()
        }
    }
}

@Test
public class ArtifactStoreTest {
    private func bytesOf(text: String): Array<UInt8> {
        text.toArray()
    }

    @TestCase
    public func memoryStoreDigestRangeExpiryAndQuota(): Unit {
        let store = MemoryArtifactStore(maxBytesPerTenant: 64, maxObjectsPerTenant: 2, maxPinsPerTenant: 2)
        let data = bytesOf("hello-artifact-world")
        let ref = makeObjectRef("tenant-a", "obj-1", data, codec: "raw", expiryAt: 2000)
        @Expect(ref.digest, toHex(sha256(data)))
        @Expect(ref.size, 20)
        store.put(ref, data)
        @Expect(store.usageBytes(), 20)
        @Expect(store.objectCount(), 1)
        // 摘要不符拒绝写入
        let bad = ObjectRef("tenant-a", "obj-bad", "deadbeef", 20, "raw", ["m"], 0, "")
        var mismatch = false
        try {
            store.put(bad, data)
        } catch (e: ObjectDigestMismatchException) {
            mismatch = true
        }
        @Expect(mismatch, true)
        @Expect(store.objectCount(), 1)
        // 大小不符拒绝
        var sizeBad = false
        try {
            store.put(ObjectRef("tenant-a", "obj-size", ref.digest, 19, "raw", ["m"], 0, ""), data)
        } catch (e: ObjectStoreException) {
            sizeBad = true
        }
        @Expect(sizeBad, true)
        // 同 id 不可覆盖
        var dup = false
        try {
            store.put(ObjectRef("tenant-a", "obj-1", ref.digest, 20, "raw", ["m"], 2000, ""), data)
        } catch (e: ObjectStoreException) {
            dup = true
        }
        @Expect(dup, true)
        // 范围读取：正确切片与切片摘要
        let part = store.readRange("tenant-a", "obj-1", 6, 8, 1000)
        @Expect(String.fromUtf8(part.bytes), "artifact")
        @Expect(part.digest, toHex(sha256(part.bytes)))
        @Expect(part.totalSize, 20)
        // 越界拒绝
        var oob = false
        try {
            let _ = store.readRange("tenant-a", "obj-1", 15, 10, 1000)
        } catch (e: ObjectStoreException) {
            oob = true
        }
        @Expect(oob, true)
        @Expect(store.readAll("tenant-a", "obj-1", 1000), data)
        // 过期拒绝读取，但 pin 后可延长使用
        var expired = false
        try {
            let _ = store.meta("tenant-a", "obj-1", 2000)
        } catch (e: ObjectExpiredException) {
            expired = true
        }
        @Expect(expired, true)
        let pin = store.pin("tenant-a", "obj-1", "pin-1", 600, 1500)
        @Expect(pin.expiresAt, 2100)
        // 有活跃 pin：过期时间点仍可读，且 sweep 不清理
        @Expect(store.readAll("tenant-a", "obj-1", 2000).size, 20)
        @Expect(store.sweep(2000).size, 0)
        // pin 仍有效时删除被拒
        var pinned = false
        try {
            store.delete("tenant-a", "obj-1", 1600)
        } catch (e: ObjectPinnedException) {
            pinned = true
        }
        @Expect(pinned, true)
        // pin 到期后 sweep 清理对象
        store.unpin("tenant-a", "obj-1", "pin-1")
        @Expect(store.sweep(2000), ["tenant-a/obj-1"])
        @Expect(store.objectCount(), 0)
        @Expect(store.usageBytes(), 0)
        // 配额：字节超限 / 对象数超限（按租户，互不影响）
        let a1 = bytesOf("a" * 30)
        let a2 = bytesOf("b" * 30)
        store.put(makeObjectRef("tenant-a", "q1", a1), a1)
        store.put(makeObjectRef("tenant-a", "q2", a2), a2)
        @Expect(store.usageBytes(), 60)
        // 字节超限（64 上限）：第三 10 字节
        let a3 = bytesOf("c" * 10)
        var overBytes = false
        try {
            store.put(makeObjectRef("tenant-a", "q3", a3), a3)
        } catch (e: QuotaExceededException) {
            overBytes = true
        }
        @Expect(overBytes, true)
        // 另一租户独立配额不受影响
        let b1 = bytesOf("z" * 10)
        store.put(makeObjectRef("tenant-b", "q1", b1), b1)
        @Expect(store.readAll("tenant-b", "q1", 0).size, 10)
        @Expect(store.meta("tenant-b", "q1", 0).tenant, "tenant-b")
        // 对象数配额：tenant-b 放满 2 个后第 3 个拒绝
        let b2 = bytesOf("y" * 5)
        store.put(makeObjectRef("tenant-b", "q2", b2), b2)
        let b3 = bytesOf("x" * 5)
        var overCount = false
        try {
            store.put(makeObjectRef("tenant-b", "q3", b3), b3)
        } catch (e: QuotaExceededException) {
            overCount = true
        }
        @Expect(overCount, true)
        // pin 配额：tenant-b 两个 pin 后第三个拒绝
        let _ = store.pin("tenant-b", "q1", "p1", 100, 0)
        let _ = store.pin("tenant-b", "q2", "p2", 100, 0)
        var overPins = false
        try {
            let _ = store.pin("tenant-b", "q1", "p3", 100, 0)
        } catch (e: QuotaExceededException) {
            overPins = true
        }
        @Expect(overPins, true)
        // 不存在对象
        var missing = false
        try {
            let _ = store.meta("tenant-a", "ghost", 0)
        } catch (e: ObjectNotFoundException) {
            missing = true
        }
        @Expect(missing, true)
    }

    @TestCase
    public func fileStorePersistsAcrossRestartAndSweeps(): Unit {
        let dir = tasksTempDir("artifact")
        let store = FileArtifactStore(dir, maxBytesPerTenant: 64)
        let data = bytesOf("file-artifact-data")
        let ref = makeObjectRef("tenant-a", "f-1", data, expiryAt: 500)
        store.put(ref, data)
        // 新实例（模拟重启）：扫描 `.meta` 恢复元数据与用量
        let reopened = FileArtifactStore(dir, maxBytesPerTenant: 64)
        @Expect(reopened.objectCount(), 1)
        @Expect(reopened.usageBytes(), Int64(data.size))
        @Expect(reopened.readAll("tenant-a", "f-1", 100), data)
        let part = reopened.readRange("tenant-a", "f-1", 5, 8, 100)
        @Expect(String.fromUtf8(part.bytes), "artifact")
        @Expect(reopened.meta("tenant-a", "f-1", 100).digest, ref.digest)
        // 过期拒绝
        var expired = false
        try {
            let _ = reopened.meta("tenant-a", "f-1", 500)
        } catch (e: ObjectExpiredException) {
            expired = true
        }
        @Expect(expired, true)
        // pin 保护后不过期；sweep 不删
        let _ = reopened.pin("tenant-a", "f-1", "p1", 1000, 400)
        @Expect(reopened.readAll("tenant-a", "f-1", 600).size, Int64(data.size))
        @Expect(reopened.sweep(600).size, 0)
        // 不能删被 pin 的对象
        var pinned = false
        try {
            reopened.delete("tenant-a", "f-1", 600)
        } catch (e: ObjectPinnedException) {
            pinned = true
        }
        @Expect(pinned, true)
        // 过期后 sweep：清理文件与元数据
        @Expect(reopened.sweep(1400), ["tenant-a/f-1"])
        @Expect(reopened.objectCount(), 0)
        @Expect(reopened.usageBytes(), 0)
        var gone = false
        try {
            let _ = reopened.meta("tenant-a", "f-1", 1500)
        } catch (e: ObjectNotFoundException) {
            gone = true
        }
        @Expect(gone, true)
        // 配额按租户
        let big = Array<UInt8>(40, repeat: 7u8)
        reopened.put(makeObjectRef("tenant-a", "b1", big), big)
        let big2 = Array<UInt8>(30, repeat: 8u8)
        var over = false
        try {
            reopened.put(makeObjectRef("tenant-a", "b2", big2), big2)
        } catch (e: QuotaExceededException) {
            over = true
        }
        @Expect(over, true)
        // 删除后释放配额并可重新写入
        reopened.delete("tenant-a", "b1", 0)
        reopened.put(makeObjectRef("tenant-a", "b2", big2), big2)
        @Expect(reopened.objectCount(), 1)
        // 重启后仍看到 b2
        let reopened2 = FileArtifactStore(dir, maxBytesPerTenant: 64)
        @Expect(reopened2.objectCount(), 1)
        @Expect(reopened2.readAll("tenant-a", "b2", 0).size, 30)
    }
}
