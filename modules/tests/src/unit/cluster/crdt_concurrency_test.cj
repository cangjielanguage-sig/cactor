/*
 * CActor Cluster - CRDT 并发读 / 合并回归测试
 *
 * 背景（N0 / E43）：`ReplicatorDigestTest` 在全量并行跑时曾偶发 SIGSEGV（ORSet.merge → HashMap.contains，addr 0x8），
 * 3e48028 / 4157d01 归因于"锁外并发遍历 HashMap"和 `?? HashSet()` 临时空集，把读路径全部挪进锁内。
 * E43 复核否定了这个归因：CRDT 值深度不可变、经锁发布，多线程只读共享没有数据竞争；
 * 独立压测（9 线程并发 merge / 编码同一批对象，含旧的临时空集写法，四种 GC 配置）50 轮无崩溃，
 * Replicator 改回"锁内只取引用、遍历在锁外"后并行集群套件 50 轮无崩溃（计划 §3.7 第 13 批）。
 *
 * 本文件固化这些并发路径：
 *   1. 纯 CRDT 层：多线程对同一对 ORSet / GCounter 反复 merge + 遍历 + 编解码，结果必须正确；
 *   2. Replicator 层：多线程并发 get / setElements / keys / stats，同时 Actor 线程持续本地更新；
 *      读线程不能压住 Actor 的写入（此前读路径锁内编码，负载高时本例超时）；
 *   3. get() 返回不可变快照：之后的更新不影响已取得的值。
 *
 * 断言只依赖本地确定性条件（元素数、无异常），不依赖集群拓扑或选主时机，避免宿主机负载导致 flake。
 */
package cactor_tests.unit.cluster

import std.sync.*
import std.time.*
import std.collection.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_cluster.ddata.*
import cactor_foundation.network.{NetworkTransport}
import cactor_testkit.*

/**
 * 等到 done(进度) 成立。只要进度在 stall 内有推进就继续等；stall 内毫无推进才判失败。
 * 进度单调且有上限，所以总等待有界（负载再高也会结束），不会因为整体变慢而误报
 */
func awaitWhileProgressing(stall: Duration, progress: () -> Int64, done: (Int64) -> Bool): Bool {
    var last = progress()
    while (!done(last)) {
        let before = last
        let moved = awaitCondition(stall, { => progress() != before })
        last = progress()
        if (!moved && !done(last)) {
            return false
        }
    }
    true
}

@Test
public class CrdtConcurrencyTest {
    /**
     * 两个副本的键集合不相交：merge 时每一侧都会走到"对方缺这个键"的分支
     * （正是旧实现 `?? HashSet()` 临时空集被并发触达的路径）。
     * 多线程同时 merge/遍历/编码解码，任何崩溃或元素缺失都会被抓到。
     */
    @TestCase
    public func testConcurrentMergeDisjointOrSets(): Unit {
        var a = ORSet()
        var b = ORSet()
        for (i in 0..50) {
            a = a.add("n1", "e${i}")
        }
        for (i in 50..100) {
            b = b.add("n2", "e${i}")
        }
        var ga = GCounter()
        var gb = GCounter()
        for (i in 0..50) {
            ga = ga.increment("n1", i)
            gb = gb.increment("n2", i)
        }
        // 闭包只能捕获 let（仓颉不允许逃逸捕获 var）
        let sa = a
        let sb = b
        let c1 = ga
        let c2 = gb
        let threads = 8
        let rounds = 400
        let errors = AtomicInt64(0)
        let errSize = AtomicInt64(0)
        let errContains = AtomicInt64(0)
        let errElements = AtomicInt64(0)
        let errDigest = AtomicInt64(0)
        let errCounter = AtomicInt64(0)
        let done = AtomicInt64(0)

        let futures = ArrayList<Future<Unit>>()
        for (t in 0..threads) {
            futures.add(spawn {
                for (_ in 0..rounds) {
                    let m = if (t % 2 == 0) { sa.merge(sb) } else { sb.merge(sa) }
                    if (m.size() != 100) {
                        errors.fetchAdd(1)
                        errSize.fetchAdd(1)
                    }
                    if (!m.contains("e0") || !m.contains("e99") || m.contains("nope")) {
                        errors.fetchAdd(1)
                        errContains.fetchAdd(1)
                    }
                    // 遍历 + 编码/解码：旧实现在这些读路径上与 merge 并发时会触碰内部 HashMap
                    let es = m.elements()
                    if (es.size != 100) {
                        errors.fetchAdd(1)
                        errElements.fetchAdd(1)
                    }
                    let value = ReplicatedValue.ORSetValue(m)
                    if (ReplicatedValue.decode(value.encode()).digest() != value.digest()) {
                        errors.fetchAdd(1)
                        errDigest.fetchAdd(1)
                    }
                    let g = c1.merge(c2)
                    // 两侧分量节点不同（n1 / n2）：合并后总值为两者之和
                    if (g.value() != c1.value() + c2.value()) {
                        errors.fetchAdd(1)
                        errCounter.fetchAdd(1)
                    }
                }
                done.fetchAdd(1)
            })
        }
        for (f in futures) {
            f.get()
        }
        @Expect(done.load(), threads)
        @Expect(errSize.load(), 0)
        @Expect(errContains.load(), 0)
        @Expect(errElements.load(), 0)
        @Expect(errDigest.load(), 0)
        @Expect(errCounter.load(), 0)
        @Expect(errors.load(), 0)
    }

    /** 读线程在锁外遍历不可变快照，Actor 同时更新 ORSet。 */
    @TestCase
    public func testConcurrentReadsDuringLocalUpdates(): Unit {
        let node = Node("rep-crdt-concurrent", None<NetworkTransport>)
        let keys: Int64 = 20
        let expected: Int64 = 4000 / keys
        let completed = AtomicInt64(0)
        let stop = AtomicBool(false)
        let futures = ArrayList<Future<Unit>>()
        // 每轮最后一个键更新后发布进度，避免写线程被抢占时读者不断分配相同快照。
        node.rep.subscribe("set-${keys - 1}", { _ => completed.fetchAdd(1); () })
        try {
            for (r in 0..4) {
                futures.add(spawn {
                    for (round in 0..expected) {
                        if (!awaitCondition(Duration.second * 20, { => stop.load() || completed.load() >= round })) {
                            throw Exception("并发读取等待写入第 ${round} 轮超时")
                        }
                        if (stop.load()) { break }
                        for (i in 0..keys) {
                            let k = "set-${(i + r) % keys}"
                            match (node.rep.get(k)) {
                                case Some(ORSetValue(s)) => s.elements()
                                case _ => ()
                            }
                            node.rep.setElements(k)
                            node.rep.keys()
                            node.rep.stats()
                        }
                    }
                })
            }
            for (i in 0..4000) {
                node.rep.addToSetAsync("set-${i % keys}", "element-${i}")
            }
            @Expect(awaitWhileProgressing(Duration.second * 20, { => completed.load() }, { n => n >= expected }), true)
            for (f in futures) { f.get() }
            for (i in 0..keys) {
                @Expect(node.rep.setElements("set-${i}").size, expected)
            }
        } finally {
            stop.store(true)
            node.shutdown()
        }
    }

    /**
     * DA8 回归：本地更新临界区合并后，高并发读写仍然正确、无死锁。
     * 4 个写线程各 100 次同步 incrementCounter，同时 4 个读线程反复 get / counterValue / keys / stats：
     * - 每次读到的计数单调不减且不超过最终值（get 返回不可变快照）；
     * - 写线程在 update 的 10 s 超时前全部返回（死锁会让写线程抛超时异常）；
     * - 最终计数精确，deltaPushes + fullPushes 恰好等于写次数（每次本地更新只记一次推送）。
     */
    @TestCase
    public func testConcurrentWritersAndReadersStayConsistent(): Unit {
        let node = Node("rep-crdt-rw", None<NetworkTransport>)
        let writers: Int64 = 4
        let perWriter: Int64 = 100
        let total: Int64 = writers * perWriter
        let writeErrors = AtomicInt64(0)
        let readErrors = AtomicInt64(0)
        let stop = AtomicBool(false)

        // 读线程先起：持续与写入抢 store 锁（合并临界区要保证读不会压住写）
        let readers = ArrayList<Future<Unit>>()
        for (_ in 0..4) {
            readers.add(spawn {
                var last: Int64 = 0
                while (!stop.load()) {
                    let v = node.rep.counterValue("hot")
                    // 只做正向 increment：并发读到的任何快照都必须落在 [last, total] 内
                    if (v < last || v > total) {
                        readErrors.fetchAdd(1)
                    }
                    last = v
                    node.rep.get("hot")
                    node.rep.keys()
                    node.rep.stats()
                    node.rep.deltaStats()
                }
            })
        }

        // 写线程：同步更新，每次都在 Actor 线程走 锁 1（取值）+ 锁 2（发布）的合并路径
        let futures = ArrayList<Future<Unit>>()
        for (_ in 0..writers) {
            futures.add(spawn {
                for (_ in 0..perWriter) {
                    try {
                        node.rep.incrementCounter("hot", 1)
                    } catch (_: Exception) {
                        writeErrors.fetchAdd(1)
                    }
                }
            })
        }
        for (f in futures) {
            f.get()
        }
        @Expect(writeErrors.load(), 0)
        @Expect(awaitCondition(Duration.second * 30, { => node.rep.counterValue("hot") == total }), true)
        @Expect(node.rep.counterValue("hot"), total)
        let ds = node.rep.deltaStats()
        @Expect(ds.deltaPushes + ds.fullPushes, total)
        // 单节点没有对等节点：不应产生远程合并或发送
        @Expect(node.rep.stats()[1], 0)
        @Expect(node.rep.stats()[0], 0)
        stop.store(true)
        for (f in readers) {
            f.get()
        }
        @Expect(readErrors.load(), 0)
        node.shutdown()
    }

    /** get() 是不可变快照：之后的本地更新生成新值，不改动已经交给调用方的那一份 */
    @TestCase
    public func testGetReturnsImmutableSnapshot(): Unit {
        let node = Node("rep-crdt-snapshot", None<NetworkTransport>)
        node.rep.addToSet("s", "a")
        node.rep.incrementCounter("c", 2)
        let set = node.rep.get("s")
        let counter = node.rep.get("c")
        node.rep.addToSet("s", "b")
        node.rep.removeFromSet("s", "a")
        node.rep.incrementCounter("c", 5)
        match (set) {
            case Some(ORSetValue(s)) =>
                @Expect(s.contains("a"), true)
                @Expect(s.contains("b"), false)
            case _ => @Expect(false, true)
        }
        match (counter) {
            case Some(PNCounterValue(c)) => @Expect(c.value(), 2)
            case _ => @Expect(false, true)
        }
        @Expect(String.join(node.rep.setElements("s"), delimiter: ","), "b")
        @Expect(node.rep.counterValue("c"), 7)
        // modify 返回其他类型的值：拒绝并把异常交给调用方，原值不变
        @ExpectThrows[IllegalArgumentException](node.rep.update("s", ReplicatedValue.ORSetValue(ORSet()), { _ =>
            ReplicatedValue.PNCounterValue(PNCounter())
        }))
        @Expect(String.join(node.rep.setElements("s"), delimiter: ","), "b")
        node.shutdown()
    }
}
