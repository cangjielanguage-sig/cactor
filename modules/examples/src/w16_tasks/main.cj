/*
 * CActor - W16 计算调度与制品端口自检（计划 20261213 §6）
 *
 * 演示：TaskSpec/处理器注册表、资源组原子预留（不足/抢占/到期回收）、本地执行器
 * （幂等、冲突、截止时间、抢占不执行）、ArtifactStore（范围读取、摘要、pin、配额、过期）。
 * 无网络、无 GPU、无外部对象存储。通过打印「w16_tasks：通过」并退出 0。
 */
package cactor_examples.w16_tasks

import std.collection.*
import std.fs.*
import std.sync.*
import std.time.*
import cactor_tasks.*

main(): Int64 {
    // 1) 处理器注册表与 TaskSpec
    let reg = TaskHandlerRegistry()
    reg.register("echo", 1, { s: String => "echo:${s}" })
    var badSpec = false
    try {
        let _ = TaskSpec("t", "k", 1, cpu: 0, memoryBytes: 0, gpuCount: 0)
    } catch (e: TaskSpecException) {
        badSpec = true
    }
    if (!badSpec) {
        println("w16_tasks：失败（TaskSpec 校验）")
        return 1
    }

    // 2) 资源池：原子预留、抢占、孤儿回收
    let now = AtomicInt64(10_000)
    let pool = ResourcePool(2, 1024, defaultTtlMillis: 500)
    let r1 = pool.prepare("low", ResourceRequest(cpu: 1, memoryBytes: 100), now.load(), priority: 1)
    let r2 = pool.prepare("high", ResourceRequest(cpu: 1, memoryBytes: 100), now.load(), priority: 5)
    check(pool.availableCpu(), 0)
    var exhausted = false
    try {
        let _ = pool.prepare("over", ResourceRequest(cpu: 1, memoryBytes: 100), now.load())
    } catch (e: ResourceExhaustedException) {
        exhausted = true
    }
    check(exhausted, true)
    check(pool.usedCpuValue(), 2)
    check(pool.preemptFor(ResourceRequest(cpu: 1, memoryBytes: 100), now.load(), 9), true)
    check(pool.reservation("low").getOrThrow().status, ReservationStatus.Preempted)
    check(pool.reservation("high").getOrThrow().status, ReservationStatus.Prepared)
    check(pool.checkInvariant(), true)
    let expired = pool.expireOrphans(now.load() + 1000)
    check(expired, ["high"])
    check(pool.usedCpuValue(), 0)
    println("POOL reserved=${r1.reservationId}/${r2.reservationId} preempted=low expired=${expired.size} invariant=${pool.checkInvariant()}")

    // 3) 本地执行器：幂等、冲突、过期、资源集成
    let counter = AtomicInt64(0)
    reg.register("count", 1, { s: String =>
        counter.fetchAdd(1)
        "ok:${s}"
    })
    let exec = LocalTaskExecutor(reg, workers: 2, maxPending: 8, pool: Some(pool),
        clock: { => now.load() })
    exec.start()
    try {
        let h = exec.submit(TaskSpec("job-1", "count", 1, cpu: 1, memoryBytes: 100, input: "a"))
        let res = h.await(timeout: Duration.second * 5)
        check(res.state, TaskState.Succeeded)
        check(res.output, "ok:a")
        // 重复提交幂等
        let _ = exec.submit(TaskSpec("job-1", "count", 1, cpu: 1, memoryBytes: 100, input: "a"))
        check(counter.load(), 1)
        // 不同规格冲突
        var conflict = false
        try {
            let _ = exec.submit(TaskSpec("job-1", "count", 1, cpu: 1, memoryBytes: 100, input: "b"))
        } catch (e: TaskConflictException) {
            conflict = true
        }
        check(conflict, true)
        // 已过期任务不执行
        let expiredTask = exec.submit(TaskSpec("late", "count", 1, cpu: 1, memoryBytes: 10,
            deadlineAt: now.load() - 1)).await(timeout: Duration.second)
        check(expiredTask.state, TaskState.Expired)
        check(counter.load(), 1)
        // 资源不足不入队
        let _ = pool.prepare("blocker", ResourceRequest(cpu: 2, memoryBytes: 1024), now.load())
        var resExhausted = false
        try {
            let _ = exec.submit(TaskSpec("blocked", "count", 1, cpu: 1, memoryBytes: 10))
        } catch (e: ResourceExhaustedException) {
            resExhausted = true
        }
        check(resExhausted, true)
        check(exec.stateOf("blocked").isNone(), true)
        check(pool.release("blocker", now.load()).status, ReservationStatus.Released)
        check(pool.checkInvariant(), true)
        println("EXEC completed=${res.toString()} idempotent=${counter.load()} conflict=${conflict} expired=${expiredTask.state.toString()} poolFree=${pool.usedCpuValue() == 0}")
    } finally {
        exec.shutdown()
    }

    // 4) 制品存储
    let dir = "/tmp/cactor-w16-example-${DateTime.now().toUnixTimeStamp().toMilliseconds()}"
    if (exists(dir)) {
        remove(dir, recursive: true)
    }
    Directory.create(dir, recursive: true)
    let store = FileArtifactStore(dir, maxBytesPerTenant: 64)
    let data = "object-artifact-payload".toArray()
    let ref = makeObjectRef("tenant-a", "obj-1", data, expiryAt: 1000)
    store.put(ref, data)
    let reopened = FileArtifactStore(dir, maxBytesPerTenant: 64)
    let part = reopened.readRange("tenant-a", "obj-1", 7, 8, 500)
    check(String.fromUtf8(part.bytes), "artifact")
    check(reopened.meta("tenant-a", "obj-1", 500).digest, ref.digest)
    // 过期拒绝
    var expiredObj = false
    try {
        let _ = reopened.meta("tenant-a", "obj-1", 1000)
    } catch (e: ObjectExpiredException) {
        expiredObj = true
    }
    check(expiredObj, true)
    let pin = reopened.pin("tenant-a", "obj-1", "pin-1", 1000, 900)
    check(reopened.sweep(1000).size, 0)
    reopened.unpin("tenant-a", "obj-1", "pin-1")
    check(reopened.sweep(2000), ["tenant-a/obj-1"])
    check(reopened.objectCount(), 0)
    println("OBJECT range=${String.fromUtf8(part.bytes)} digest=${ref.digest} pinUntil=${pin.expiresAt} swept=${reopened.objectCount() == 0}")
    remove(dir, recursive: true)
    println("w16_tasks：通过")
    0
}

/** 本地模拟的断言（失败抛出并让 main 返回非零） */
func check<T>(actual: T, expected: T): Unit where T <: Equatable<T> & ToString {
    if (actual != expected) {
        throw Exception("自检失败：期望 ${expected}，实际 ${actual}")
    }
}
