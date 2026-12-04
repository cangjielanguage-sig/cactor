/*
 * CActor - R6 测试：虚拟 Actor（Grain）——按需激活、单一激活与回合制、异常与超时、空闲停用、宕机后重新激活
 * 全部在本机回环 TCP 上的真实节点之间进行。
 */
package cactor_tests.unit.cluster

import std.sync.*
import std.time.*
import std.convert.*
import std.collection.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_core.message.{Message, StringMessage}
import cactor_cluster.membership.*
import cactor_persistence.{DurableStateStore, MemoryDurableStateStore}
import cactor_testkit.*

/** 计数 Grain：inc 加一并返回新值；boom 抛异常；slow 睡 500ms；where 返回所在节点 */
class CounterGrain <: Grain {
    let store: Option<DurableStateStore>
    let events: EventRecorder
    var count: Int64 = 0
    var revision: Int64 = 0

    init(store: Option<DurableStateStore>, events: EventRecorder) {
        this.store = store
        this.events = events
    }

    public func onActivate(ctx: GrainContext): Unit {
        if (let Some(st) <- store) {
            if (let Some(r) <- st.get("grain-${ctx.id}")) {
                count = Int64.parse(r.state)
                revision = r.revision
            }
        }
        events.record("activate:${ctx.id}@${ctx.node}")
    }

    public func onDeactivate(ctx: GrainContext): Unit {
        events.record("deactivate:${ctx.id}")
    }

    public func onCall(request: Message, ctx: GrainContext): Message {
        let cmd = (request as StringMessage).getOrThrow().getContent()
        match (cmd) {
            case "inc" =>
                count++
                if (let Some(st) <- store) {
                    revision++
                    st.upsert("grain-${ctx.id}", revision, "${count}")
                }
                StringMessage("${count}")
            case "boom" => throw IllegalStateException("计数器拒绝了请求")
            case "slow" =>
                sleep(Duration.millisecond * 500)
                StringMessage("slow")
            case "where" => StringMessage(ctx.node)
            case _ => StringMessage("?")
        }
    }
}

/** 框架级状态存储：内存 map，记录写入次数 */
class MapGrainStorage <: GrainStorage {
    let lock = Mutex()
    let values = HashMap<String, String>()
    let writes = AtomicInt64(0)

    private func key(kind: String, id: String): String {
        "${kind}/${id}"
    }

    public func read(kind: String, id: String): Option<String> {
        synchronized(lock) {
            values.get(key(kind, id))
        }
    }

    public func write(kind: String, id: String, state: String): Unit {
        synchronized(lock) {
            values[key(kind, id)] = state
        }
        writes.fetchAdd(1)
    }

    public func remove(kind: String, id: String): Unit {
        synchronized(lock) {
            values.remove(key(kind, id))
        }
    }
}

/** 只实现 encodeState/decodeState：读写由框架在激活/停用边界完成 */
class StoredGrain <: Grain {
    var count: Int64 = 0

    public func onCall(request: Message, ctx: GrainContext): Message {
        if ((request as StringMessage).getOrThrow().getContent() == "inc") {
            count++
        }
        StringMessage("${count}")
    }

    public func encodeState(): Option<String> {
        Some<String>("${count}")
    }

    public func decodeState(state: String): Unit {
        count = Int64.parse(state)
    }
}

/** 提醒探针：记录 onReminder 的次数与最后一次 key */
class ReminderProbe {
    let fired = AtomicInt64(0)
    let lock = Mutex()
    var lastKey = ""
    let firedAt = AtomicInt64(0)

    func hit(key: String, at: Int64): Unit {
        fired.fetchAdd(1)
        firedAt.store(at)
        synchronized(lock) {
            lastKey = key
        }
    }

    func key(): String {
        synchronized(lock) {
            lastKey
        }
    }
}

class ReminderGrain <: Grain {
    let probe: ReminderProbe

    init(probe: ReminderProbe) {
        this.probe = probe
    }

    public func onCall(request: Message, ctx: GrainContext): Message {
        StringMessage("ok")
    }

    public func onReminder(key: String, payload: String): Unit {
        probe.hit("${key}:${payload}", DateTime.now().toUnixTimeStamp().toMilliseconds())
    }
}

func grainsOn(nodes: Array<CNode>, store: Option<DurableStateStore>, events: EventRecorder, idle: Duration): Array<Grains> {
    Array<Grains>(nodes.size, { i =>
        let n = nodes[i]
        Grains(n.cluster, n.kit.system, n.remote, "counter", { _ => CounterGrain(store, events) }, idle)
    })
}

func text(m: Message): String {
    (m as StringMessage).getOrThrow().getContent()
}

/**
 * 等所有分片区域都看到 `n` 个 Up 成员再发消息。
 *
 * 区域按 50ms 的 tick 刷新成员快照；`allUp` 只保证集群模块的视图收敛，不保证分片区域已经刷新。
 * 若在某个区域仍持 2 成员视图时发 200 个标识，它们会只落到 2 个节点——这是测试时序问题，
 * 不是路由/哈希缺陷（隔离单跑时该窗口基本不会出现）。
 */
func waitOwners(grains: Array<Grains>, n: Int64): Bool {
    awaitCondition(CLUSTER_WAIT, { =>
        var ok = true
        for (g in grains) {
            ok = ok && g.ownerCount() == n
        }
        ok
    })
}

@Test
public class GrainsTest {
    @TestCase
    public func testSingleActivationAndTurnBasedCallsFromAllNodes(): Unit {
        let nodes = startCluster(3, "grain-turn", FAST)
        @Expect(awaitCondition(CLUSTER_WAIT, { => allUp(nodes, 3) }), true)
        let events = EventRecorder()
        let grains = grainsOn(nodes, None<DurableStateStore>, events, Duration.second * 30)
        let lock = Mutex()
        let replies = ArrayList<Int64>()
        let workers = ArrayList<Future<Unit>>()
        for (i in 0..3) {
            let g = grains[i]
            workers.add(spawn {
                for (_ in 0..100) {
                    let v = Int64.parse(text(g.call("g1", StringMessage("inc"), Duration.second * 10)))
                    synchronized(lock) {
                        replies.add(v)
                    }
                }
            })
        }
        for (w in workers) {
            w.get()
        }
        // 三个节点并发 300 次调用：同一个激活逐个处理，应答恰好是 1..300 各一次
        let seen = HashSet<Int64>()
        for (v in replies) {
            seen.add(v)
        }
        @Expect(replies.size, 300)
        @Expect(seen.size, 300)
        @Expect(seen.contains(1) && seen.contains(300), true)
        var activations: Int64 = 0
        for (g in grains) {
            activations += g.stats()[0]
        }
        @Expect(activations, 1)
        for (g in grains) {
            g.stop()
        }
        closeAll(nodes)
    }

    @TestCase
    public func testGrainsSpreadAndStayPut(): Unit {
        let nodes = startCluster(3, "grain-spread", FAST)
        @Expect(awaitCondition(CLUSTER_WAIT, { => allUp(nodes, 3) }), true)
        let grains = grainsOn(nodes, None<DurableStateStore>, EventRecorder(), Duration.second * 30)
        // 先等三个分片区域都看到 3 个成员，再做分布断言（原因见 waitOwners 注释）
        @Expect(waitOwners(grains, 3), true)
        // 标识数从 30 提到 200：30 个标识时样本太小，一次运行里"三个节点都出现过"这件事
        // 会被分片视图的收敛时序放大成偶发失败（某个 region 尚未就绪，它的标识还没落地）。
        // 放大样本后每个节点都必然分到大量标识，断言（分布到全部节点 + 同一标识固定宿主）
        // 的语义不变，但对收敛时序的敏感度显著降低。
        let N: Int64 = 200
        let hosts = HashMap<String, String>()
        for (k in 0..N) {
            hosts["c${k}"] = text(grains[0].call("c${k}", StringMessage("where"), Duration.second * 10))
        }
        let distinct = HashSet<String>()
        for ((_, h) in hosts) {
            distinct.add(h)
        }
        if (distinct.size != 3) {
            // 仅失败时输出：用于区分"运行时路由/哈希错误"与"某节点在测试进行中被 down 掉"
            let counts = HashMap<String, Int64>()
            for ((_, h) in hosts) {
                counts[h] = (counts.get(h) ?? 0) + 1
            }
            println("DIAG hostCounts=${counts}")
            for (i in 0..3) {
                let s = nodes[i].cluster.state()
                let ups = ArrayList<String>()
                for (m in s.members) {
                    ups.add("${m.address}=${m.status}")
                }
                println("DIAG node${i} converged=${s.converged} up=${s.upCount()} members=${ups} localEntities=${grains[i].activeIds().size} ownerCount=${grains[i].ownerCount()}")
            }
        }
        @Expect(distinct.size, 3)
        // 从其他节点调用同一标识：仍在同一个激活上
        for (k in 0..N) {
            @Expect(text(grains[(k % 2) + 1].call("c${k}", StringMessage("where"), Duration.second * 10)), hosts["c${k}"])
        }
        var active: Int64 = 0
        for (g in grains) {
            active += g.activeIds().size
        }
        @Expect(active, N)
        for (g in grains) {
            g.stop()
        }
        closeAll(nodes)
    }

    @TestCase
    public func testExceptionsAndTimeoutsReachTheCaller(): Unit {
        let nodes = startCluster(2, "grain-err", FAST)
        @Expect(awaitCondition(CLUSTER_WAIT, { => allUp(nodes, 2) }), true)
        let grains = grainsOn(nodes, None<DurableStateStore>, EventRecorder(), Duration.second * 30)
        @Expect(text(grains[0].call("e", StringMessage("inc"), Duration.second * 10)), "1")
        var error = ""
        try {
            grains[1].call("e", StringMessage("boom"), Duration.second * 10)
        } catch (ex: GrainCallException) {
            error = ex.message
        }
        @Expect(error.contains("计数器拒绝了请求"), true)
        // Grain 继续可用，状态没有丢
        @Expect(text(grains[0].call("e", StringMessage("inc"), Duration.second * 10)), "2")
        var timedOut = false
        try {
            grains[0].call("e", StringMessage("slow"), Duration.millisecond * 100)
        } catch (_: GrainTimeoutException) {
            timedOut = true
        }
        @Expect(timedOut, true)
        // 超时后到达的应答被丢弃并计数；之后的调用照常
        @Expect(awaitCondition(Duration.second * 5, { => grains[0].stats()[3] == 1 }), true)
        @Expect(text(grains[0].call("e", StringMessage("inc"), Duration.second * 10)), "3")
        // 单向发送：同一节点随后的调用排在它之后（同一发送方经同一路径，保持顺序）
        grains[1].tell("e", StringMessage("inc"))
        @Expect(text(grains[1].call("e", StringMessage("inc"), Duration.second * 10)), "5")
        for (g in grains) {
            g.stop()
        }
        closeAll(nodes)
    }

    @TestCase
    public func testIdleDeactivationAndReactivationWithState(): Unit {
        let nodes = startCluster(1, "grain-idle", FAST)
        @Expect(awaitCondition(CLUSTER_WAIT, { => allUp(nodes, 1) }), true)
        let events = EventRecorder()
        let store = MemoryDurableStateStore()
        let n = nodes[0]
        let volatile = Grains(n.cluster, n.kit.system, n.remote, "volatile", { _ => CounterGrain(None<DurableStateStore>, events) },
            Duration.millisecond * 200)
        let durable = Grains(n.cluster, n.kit.system, n.remote, "durable", { _ => CounterGrain(Some<DurableStateStore>(store), events) },
            Duration.millisecond * 200)
        for (g in [volatile, durable]) {
            g.call("x", StringMessage("inc"), Duration.second * 5)
            g.call("x", StringMessage("inc"), Duration.second * 5)
        }
        @Expect(awaitCondition(CLUSTER_WAIT, { => volatile.stats()[1] == 1 && durable.stats()[1] == 1 }), true)
        @Expect(volatile.activeIds().size + durable.activeIds().size, 0)
        // 重新激活：没有持久化的从 0 开始，持久化的从存储恢复
        @Expect(text(volatile.call("x", StringMessage("inc"), Duration.second * 5)), "1")
        @Expect(text(durable.call("x", StringMessage("inc"), Duration.second * 5)), "3")
        @Expect(volatile.stats()[0], 2)
        @Expect(durable.stats()[0], 2)
        volatile.stop()
        durable.stop()
        closeAll(nodes)
    }

    @TestCase
    public func testGrainStoragePersistsAcrossDeactivation(): Unit {
        let nodes = startCluster(1, "grain-storage", FAST)
        @Expect(awaitCondition(CLUSTER_WAIT, { => allUp(nodes, 1) }), true)
        let storage = MapGrainStorage()
        let n = nodes[0]
        let grains = Grains(n.cluster, n.kit.system, n.remote, "stored", { _ => StoredGrain() },
            Duration.millisecond * 200, storage: Some<GrainStorage>(storage))
        @Expect(text(grains.call("x", StringMessage("inc"), Duration.second * 5)), "1")
        @Expect(text(grains.call("x", StringMessage("inc"), Duration.second * 5)), "2")
        // 空闲停用：框架调用 encodeState 写出，不需要业务自己 pass 存储
        @Expect(awaitCondition(CLUSTER_WAIT, { => grains.stats()[1] == 1 }), true)
        @Expect(storage.writes.load(), 1)
        @Expect(storage.read("stored", "x"), Some<String>("2"))
        // 重新激活：框架在 onActivate 前读回并 decodeState
        @Expect(text(grains.call("x", StringMessage("inc"), Duration.second * 5)), "3")
        @Expect(grains.stats()[0], 2)
        grains.stop()
        closeAll(nodes)
    }

    @TestCase
    public func testGrainReminderFiresOnceAndPersistsAck(): Unit {
        let nodes = startCluster(1, "grain-reminder", FAST)
        @Expect(awaitCondition(CLUSTER_WAIT, { => allUp(nodes, 1) }), true)
        let n = nodes[0]
        let store = MemoryDurableStateStore()
        let probe = ReminderProbe()
        let grains = Grains(n.cluster, n.kit.system, n.remote, "reminder", { _ => ReminderGrain(probe) },
            Duration.second * 5).withReminders(store, pollInterval: Duration.millisecond * 50)
        @Expect(awaitCondition(CLUSTER_WAIT, { => grains.ownerCount() == 1 }), true)
        @Expect(grains.registerReminder("r1", "tick", Duration.millisecond * 150, payload: "p1"), 1)
        @Expect(awaitCondition(Duration.second * 10, { => probe.key() == "tick:p1" }), true)
        // 一次性提醒确认后不再触发。
        @Expect(awaitCondition(Duration.millisecond * 500, { => probe.fired.load() != 1 }), false)
        // 观察窗口跨过已取消提醒的原到期时间。
        @Expect(grains.registerReminder("r1", "cancel-me", Duration.millisecond * 300), 2)
        @Expect(grains.cancelReminder("r1", "cancel-me"), true)
        @Expect(awaitCondition(Duration.millisecond * 600, { => probe.fired.load() != 1 }), false)
        grains.stop()
        closeAll(nodes)

        // 重开同一持久存储（新进程/新系统）：已确认的提醒不会再次投递
        let nodes2 = startCluster(1, "grain-reminder2", FAST)
        @Expect(awaitCondition(CLUSTER_WAIT, { => allUp(nodes2, 1) }), true)
        let n2 = nodes2[0]
        let probe2 = ReminderProbe()
        let reopened = Grains(n2.cluster, n2.kit.system, n2.remote, "reminder", { _ => ReminderGrain(probe2) },
            Duration.second * 5).withReminders(store, pollInterval: Duration.millisecond * 50)
        @Expect(awaitCondition(CLUSTER_WAIT, { => reopened.ownerCount() == 1 }), true)
        @Expect(awaitCondition(Duration.millisecond * 500, { => probe2.fired.load() != 0 }), false)
        reopened.stop()
        closeAll(nodes2)
    }

    @TestCase
    public func testGrainIsReactivatedElsewhereAfterCrash(): Unit {
        let nodes = startCluster(3, "grain-crash", FAST_AUTODOWN)
        @Expect(awaitCondition(CLUSTER_WAIT, { => allUp(nodes, 3) }), true)
        let store = MemoryDurableStateStore()
        let grains = grainsOn(nodes, Some<DurableStateStore>(store), EventRecorder(), Duration.second * 30)
        // 找一个不在调用节点（node0）上的标识
        var id = ""
        var host = ""
        for (k in 0..50) {
            let h = text(grains[0].call("acct-${k}", StringMessage("where"), Duration.second * 10))
            if (h != nodes[0].address()) {
                id = "acct-${k}"
                host = h
                break
            }
        }
        @Expect(id.size > 0, true)
        for (_ in 0..5) {
            grains[0].call(id, StringMessage("inc"), Duration.second * 10)
        }
        var victim = 1
        if (nodes[2].address() == host) {
            victim = 2
        }
        nodes[victim].crash()
        let survivors = [nodes[0], nodes[3 - victim]]
        @Expect(awaitCondition(CLUSTER_WAIT, { => allUp(survivors, 2) }), true)
        // 下一次调用在存活节点上重新激活，状态从存储恢复
        @Expect(text(grains[0].call(id, StringMessage("inc"), Duration.second * 10)), "6")
        @Expect(text(grains[0].call(id, StringMessage("where"), Duration.second * 10)) != host, true)
        grains[0].stop()
        grains[3 - victim].stop()
        nodes[0].close()
        nodes[3 - victim].close()
    }
}
