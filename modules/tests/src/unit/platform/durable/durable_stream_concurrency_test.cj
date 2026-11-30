/*
 * CActor Platform.Durable - 同一 path 并发追加（G0-2 / P0-2 复现）
 *
 * `registry.stream(path)` 每次返回新句柄（HTTP 协议层每个请求都会这样取），
 * 多个句柄并发 append 时必须共享同一个串行化点，否则会读到同一个 nextOffset、
 * 写同一个 offset 互相覆盖（或在存储侧修订号冲突时抛异常）。
 * 验收：N 次并发追加全部成功，记录数 == N，offset 恰为 1..N 且各不相同。
 */
package cactor_tests.unit.platform.durable

import std.collection.*
import std.sync.*
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_persistence.{MemoryDurableStateStore}
import cactor_platform.durable.*

/** N 个线程各取一个新句柄，屏障对齐后同时追加 perThread 条；返回成功拿到的 offset 与失败数 */
func concurrentAppend(reg: DurableStreamRegistry, path: String, threads: Int64, perThread: Int64): (Array<Int64>, Int64) {
    let barrier = Barrier(threads)
    let lock = Mutex()
    let offsets = ArrayList<Int64>()
    let failures = AtomicInt64(0)
    let futures = ArrayList<Future<Unit>>()
    for (t in 0..threads) {
        futures.add(spawn {
            let handle = reg.stream(path)
            barrier.wait()
            for (i in 0..perThread) {
                try {
                    let off = handle.append("t${t}-m${i}", producerId: "p${t}")
                    synchronized(lock) {
                        offsets.add(off)
                    }
                } catch (e: Exception) {
                    failures.fetchAdd(1)
                }
            }
        })
    }
    for (f in futures) {
        f.get()
    }
    (offsets.toArray(), failures.load())
}

func readAll(stream: DurableStream): ArrayList<StreamRecord> {
    let all = ArrayList<StreamRecord>()
    var from = ZERO_OFFSET
    while (true) {
        let chunk = stream.read(fromOffset: from)
        if (chunk.isEmpty()) {
            break
        }
        all.add(all: chunk.records)
        from = chunk.nextOffset
    }
    all
}

@Test
public class DurableStreamConcurrencyTest {
    @TestCase
    public func durableStreamConcurrentAppendsOnSamePathDoNotLoseWrites(): Unit {
        let reg = DurableStreamRegistry(MemoryDurableStateStore())
        let threads: Int64 = 8
        let perThread: Int64 = 50
        let n = threads * perThread
        let (offsets, failures) = concurrentAppend(reg, "shared/room", threads, perThread)
        @Expect(failures, 0)
        @Expect(Int64(offsets.size), n)
        // offset 各不相同且恰好是 1..N
        let seen = HashSet<Int64>(offsets)
        @Expect(Int64(seen.size), n)
        var contiguous = true
        for (i in 1..=n) {
            if (!seen.contains(i)) {
                contiguous = false
            }
        }
        @Expect(contiguous, true)
        let s = reg.stream("shared/room")
        @Expect(s.nextOffset(), n + 1)
        let records = readAll(s)
        @Expect(Int64(records.size), n)
        // 每条记录内容唯一（没有被后写者覆盖）
        let payloads = HashSet<String>()
        for (r in records) {
            payloads.add(r.payload)
        }
        @Expect(Int64(payloads.size), n)
        // 每个生产者的最近位置都被记下（生产者状态与追加同一临界区）
        @Expect(Int64(s.producers().size), threads)
    }

    @TestCase
    public func durableStreamConcurrentAppendsOnDifferentPathsStayIndependent(): Unit {
        let reg = DurableStreamRegistry(MemoryDurableStateStore())
        let futures = ArrayList<Future<(Array<Int64>, Int64)>>()
        for (p in 0..4) {
            futures.add(spawn { concurrentAppend(reg, "room-${p}", 4, 25) })
        }
        for (p in 0..4) {
            let (offsets, failures) = futures[p].get()
            @Expect(failures, 0)
            @Expect(offsets.size, 100)
            @Expect(reg.stream("room-${p}").nextOffset(), 101)
        }
    }
}
