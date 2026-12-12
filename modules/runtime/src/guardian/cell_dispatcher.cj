/*
 * Copyright (c) 2024. All rights reserved.
 * CActor Runtime - Actor Cell（拆分文件）
 *
 * 原 actor_cell.cj（4490 行）按 P2-20 拆分为同包多个文件，公开 API 不变：
 * - actor_cell.cj          Actor Cell 本体（SimpleUserActorRef）
 * - cell_messages.cj       系统消息、schedState 位定义、停止竞态钩子
 * - cell_mailbox.cj        邮箱（SpinLock / BoundedSlots / PriorityCellMailbox）
 * - cell_context.cj        CellContext（ActorContext 实现）
 * - cell_timers.cj         Actor 级定时器与 receive-timeout
 * - cell_dispatcher.cj     调度器（亲和 / 阻塞 / ThreadPerActor）
 */
protected package cactor_runtime.guardian

import std.sync.*
import std.collection.*
import std.runtime.*
import std.env.*
import std.time.*
import std.convert.*
import std.fs.{File, exists}
import cactor_core.actor.*
import cactor_core.message.{Message, MessageResult, AutoReceivedMessage, TracedMessage}
import cactor_foundation.logging.{Logger, Logging, LogLevel, Mdc}
import cactor_foundation.monitoring.{TraceContext, continueTrace, withTraceMdc}

// ======================= 调度器 =======================

/** Cell 执行器：默认的亲和调度池，或供阻塞 Actor 使用的共享池 */
interface CellExecutor {
    /** 有新消息使 Cell 变为可运行 */
    func execute(cell: SimpleUserActorRef): Unit
    /** Cell 本次运行用完配额后仍有消息：排到队尾，让同线程的其他 Actor 先运行 */
    func executeAgain(cell: SimpleUserActorRef): Unit
    func nextAffinity(): Int64
    func throughput(): Int64
    /** 调度模式名（Prometheus 直方图的 mode 标签）：default / blocking / thread-per-actor */
    func mode(): String
    /**
     * Cell 已终止：调度器立即释放为它保留的资源（G1-10：ThreadPerActor 的专属线程槽）。
     * 默认/阻塞调度器不按 Cell 预留资源，实现为空操作。
     */
    func release(cell: SimpleUserActorRef): Unit
}

/**
 * 工作线程的就绪队列：与邮箱相同的 Vyukov MPSC 结构（任意线程提交，只有所属工作线程取出）。
 * std ConcurrentLinkedQueue 单次入队+出队约 190ns，这里约 30–40ns。
 */
/**
 * 就绪队列的侵入式链接：Cell 自身就是队列节点（同一时刻最多入队一次，由 scheduled 标志保证），
 * 调度时不再为每次入队分配节点
 */
public abstract class RunLink {
    let runNext: AtomicOptionReference<RunLink> = AtomicOptionReference<RunLink>()
}

class RunStub <: RunLink {}

/** 工作线程尚未运行过任何 Cell 时 currentRun 的占位 */
let NO_RUN: RunStub = RunStub()

/**
 * 侵入式 MPSC 队列（Vyukov）：多个生产者 add，只有所属工作线程 remove
 */
class RunQueue {
    private let head: AtomicReference<RunLink>
    private var tail: RunLink
    private let stub: RunStub

    init() {
        let s = RunStub()
        this.stub = s
        this.head = AtomicReference<RunLink>(s)
        this.tail = s
    }

    private func push(node: RunLink): Unit {
        node.runNext.store(None<RunLink>)
        let prev = head.swap(node)
        prev.runNext.store(Some(node))
    }

    func add(cell: SimpleUserActorRef): Unit {
        push(cell)
    }

    /** 只由所属工作线程调用；遇到尚未链接完成的节点时返回 None，由工作线程让出后重试 */
    func remove(): Option<SimpleUserActorRef> {
        var t = tail
        var next = t.runNext.load()
        if (refEq(t, stub)) {
            match (next) {
                case Some(n) =>
                    tail = n
                    t = n
                    next = n.runNext.load()
                case None => return None<SimpleUserActorRef>
            }
        }
        if (let Some(n) <- next) {
            tail = n
            return (t as SimpleUserActorRef)
        }
        // t 是最后一个节点：生产者正在入队时稍后重试
        if (!refEq(t, head.load())) {
            return None<SimpleUserActorRef>
        }
        // 放回哨兵，使 t 可以出队
        push(stub)
        if (let Some(n) <- t.runNext.load()) {
            tail = n
            return (t as SimpleUserActorRef)
        }
        None<SimpleUserActorRef>
    }

    /** 只有哨兵、且没有生产者正在入队时为空 */
    func isEmpty(): Bool {
        refEq(tail, stub) && refEq(head.load(), stub)
    }

    /** 近似长度（O(n)，仅诊断用） */
    prop size: Int64 {
        get() {
            var n: Int64 = 0
            var cur: Option<RunLink> = Some(tail)
            while (let Some(node) <- cur) {
                if (!refEq(node, stub)) {
                    n++
                }
                cur = node.runNext.load()
            }
            n
        }
    }
}

/**
 * 工作线程：独立的就绪队列 + runNext 槽位 + 自旋后休眠
 *
 * runNext（与 Go 调度器的 runnext 同理）：本线程上运行的 Actor 唤醒了一个空闲的 Actor 时，
 * 被唤醒的 Actor 不去它的亲和线程，而是在本线程上紧接着运行。
 * 一来一回的两个 Actor 因此留在同一线程，邮箱、调度标志和消息都在本核缓存里，不跨核同步，也不需要唤醒别的线程。
 * 槽位里原有的 Actor 被挤到它自己的亲和线程，所以一个 Actor 向多个 Actor 扇出时仍然分散到各线程并行。
 *
 * runNext 可被窃取（与 Go 调度器窃取 runnext 同理）：Actor 在 receive 里同步等待刚唤醒的 Actor 时
 * （例如 Replicator.update、阻塞的 ask），被等的 Actor 正排在等待者所在线程的 runNext 里，两者互相等待。
 * 空闲线程发现某个线程的执行计数长时间不变（卡在同一次运行里）且 runNext 非空，就把它取走运行。
 * 只放入由本线程完成，取出用原子交换，本线程与窃取方只有一方拿到。
 *
 * 负载均衡（工作捐赠）：就绪队列是单消费者的，空闲线程不能直接去别的队列里取（窃取需要多消费者队列）。
 * 改为空闲线程举手（hungry），忙的线程每运行一个 Cell 前看一眼有没有人举手，有就把自己队列里的下一个 Cell 交给它。
 * 被交出的 Actor 下次与伙伴往来时，伙伴会经 runNext 跟过来，整组 Actor 迁到空闲线程上。
 */
class DispatcherWorker {
    // 连续从 runNext 取 Cell 的上限：一对频繁往来的 Actor 不能一直插队，饿死队列里的其他 Actor
    static let RUN_NEXT_LIMIT: Int64 = 16
    // 别的线程的执行计数超过这个时长没有变化，才窃取它的 runNext：一次运行最多处理 throughput 条消息，
    // 正常情况下远短于此；Go 只等 3µs，这里取大一些，避免空闲线程拆散正在往来的一对 Actor
    static let RUN_NEXT_STEAL_AFTER_US: Int64 = 100
    // 空闲线程检查别的线程的间隔：检查要读别的线程每次运行都会写的执行计数，太频繁会拖慢忙线程。
    // 之前 10µs 一次 = 每个空闲线程每秒 10 万次跨核缓存行读，14 线程就是 140 万次/秒；
    // 卡死救援（卡住的 runNext 被别的线程取走）的等待从最多 110µs 变为最多约 1.25ms，
    // 分片已改为不阻塞的 addToSetAsync，真实场景不再依赖这条快速救援路径
    static let STEAL_CHECK_INTERVAL_US: Int64 = 250
    // 空闲等待退避：200µs 起步，×5 到 100ms 封顶
    static let IDLE_BACKOFF_START_US: Int64 = 200
    static let IDLE_BACKOFF_MAX_US: Int64 = 100_000

    let dispatcher: ActorCellDispatcher
    // A2：本线程在 dispatcher.workers 里的下标。捐赠时把 Cell 的 affinity 迁移到此值
    let index: Int64
    let queue: RunQueue = RunQueue()
    let sleeping: AtomicBool = AtomicBool(false)
    let lock: Mutex = Mutex()
    let cond: Condition
    let executed: AtomicInt64 = AtomicInt64(0)
    let runNextSlot: AtomicOptionReference<SimpleUserActorRef> = AtomicOptionReference<SimpleUserActorRef>()
    // 空闲、等待别的线程捐赠 Cell；由本线程置位，由本线程或捐赠方用 CAS 清除（各自负责把 hungryCount 减一）
    let hungry: AtomicBool = AtomicBool(false)
    // 正在（或最近一次）运行的 Cell：饥饿检测线程据此报告是哪个 Actor 占住了本线程（E39）。
    // 每次运行一次原子写，不按消息计；是否"正在运行"由 executed 是否推进、是否空闲判断
    let currentRun: AtomicReference<RunLink> = AtomicReference<RunLink>(NO_RUN)
    private var runNextStreak: Int64 = 0
    // 空闲时观察到的别的线程的执行计数与开始观察的时刻（下标同 dispatcher.allWorkers()，只由本线程读写）
    private var seenExecuted: Array<Int64> = Array<Int64>()
    private var seenSince: Array<MonoTime> = Array<MonoTime>()

    init(dispatcher: ActorCellDispatcher, index: Int64) {
        this.dispatcher = dispatcher
        this.index = index
        this.cond = synchronized(lock) { lock.condition() }
    }

    /** 只由本线程调用：放入 runNext，原有的 Cell 挤回它的亲和线程 */
    func pushRunNext(cell: SimpleUserActorRef): Unit {
        if (let Some(prev) <- runNextSlot.swap(Some(cell))) {
            // 槽位被顶替出来：待取计数不变（换了一个节点而已），转交亲和线程
            dispatcher.submitToAffinity(prev)
        } else {
            dispatcher.runNextPending.fetchAdd(1)
        }
    }

    /** 只由本线程调用：排到本线程队尾 */
    func pushLocal(cell: SimpleUserActorRef): Unit {
        queue.add(cell)
    }

    private func markHungry(): Unit {
        // 用 CAS 做状态转移：只有真正从 false 变 true 的那次才计数，
        // 否则"置位与计数"之间被捐赠线程抢先清位时，hungryCount 会永久偏大，
        // 忙线程每次运行前都会白跑一次捐赠扫描（取出一个 Cell 再放回队列，热路径上多两次原子操作）
        if (hungry.compareAndSwap(false, true)) {
            dispatcher.hungryCount.fetchAdd(1)
        }
    }

    private func clearHungry(): Unit {
        if (hungry.compareAndSwap(true, false)) {
            dispatcher.hungryCount.fetchAdd(-1)
        }
    }

    /** 被捐赠时接纳一个 Cell：迁移亲和到本线程，再入队（不唤醒，批量结束后统一 wakeUp） */
    func adopt(cell: SimpleUserActorRef): Unit {
        cell.affinity = index
        queue.add(cell)
    }

    /** 批量捐赠完成后唤醒一次；单个 Cell 捐赠也走这里，避免逐个 notifyAll */
    func wakeUp(): Unit {
        if (sleeping.load()) {
            synchronized(lock) {
                cond.notifyAll()
            }
        }
    }

    /**
     * 有空闲线程时，把本线程队列里的 Cell 交给它（不含 runNext）。
     *
     * A2：批量捐赠——一次最多取出 `CACTOR_DISPATCHER_STEAL_BATCH` 个作为一个批次交给同一个空闲线程，
     * 把"扫描举手线程 + CAS + 唤醒"的固定开销摊到整批上，降低扇出/负载不均时的调度开销。
     * batch ≤ 1 时退回逐 Cell 捐赠（灰度关闭路径，行为与旧实现一致）。
     * 取出的 Cell 都已置 SCHED_BIT、正躺在就绪队列里，跨队列搬移不改变"同一时刻只有一个调度者"的约束。
     */
    private func donateIfHungry(): Unit {
        if (dispatcher.hungryCount.load() <= 0) {
            return
        }
        let batch = dispatcher.stealBatch()
        if (batch <= 1) {
            if (let Some(cell) <- queue.remove()) {
                if (!dispatcher.donate(cell, this)) {
                    queue.add(cell)
                }
            }
            return
        }
        // 先取一个再找目标：队列为空时不必扫描所有 worker。
        // 找到目标后把已取出的那个连同后续最多 batch-1 个一起交给它。
        match (queue.remove()) {
            case None => return
            case Some(first) =>
                match (dispatcher.pickHungry(this)) {
                    case None => queue.add(first)
                    case Some(w) =>
                        w.adopt(first)
                        var moved: Int64 = 1
                        while (moved < batch) {
                            match (queue.remove()) {
                                case Some(cell) =>
                                    w.adopt(cell)
                                    moved++
                                case None => break
                            }
                        }
                        w.wakeUp()
                }
        }
    }

    private func takeNext(): Option<SimpleUserActorRef> {
        if (let Some(cell) <- runNextSlot.swap(None<SimpleUserActorRef>)) {
            dispatcher.runNextPending.fetchAdd(-1)
            if (runNextStreak < RUN_NEXT_LIMIT) {
                runNextStreak++
                return Some(cell)
            }
            // 插队次数用完：排到队尾，先轮到队列里的其他 Actor
            queue.add(cell)
        }
        runNextStreak = 0
        queue.remove()
    }

    func submit(cell: SimpleUserActorRef): Unit {
        queue.add(cell)
        if (sleeping.load()) {
            synchronized(lock) {
                cond.notifyAll()
            }
        }
    }

    /**
     * 空闲时调用：别的线程卡在同一次运行里（执行计数 RUN_NEXT_STEAL_AFTER_US 内没有变化）且 runNext 非空时，取走它的 runNext
     */
    private func stealStuckRunNext(now: MonoTime): Option<SimpleUserActorRef> {
        // 没有待取的 runNext 时直接返回：避免空闲线程全量扫描所有 worker 的
        // runNextSlot/executed（跨核读风暴，且会偷走忙线程正在热的 Cell）
        if (dispatcher.runNextPending.load() <= 0) {
            return None<SimpleUserActorRef>
        }
        let ws = dispatcher.allWorkers()
        if (seenExecuted.size != ws.size) {
            seenExecuted = Array<Int64>(ws.size, repeat: -1)
            seenSince = Array<MonoTime>(ws.size, repeat: now)
        }
        for (i in 0..ws.size) {
            let w = ws[i]
            if (refEq(w, this) || w.runNextSlot.load().isNone()) {
                seenExecuted[i] = -1
                continue
            }
            let count = w.executed.load()
            if (count != seenExecuted[i]) {
                seenExecuted[i] = count
                seenSince[i] = now
                continue
            }
            if (now - seenSince[i] >= Duration.microsecond * RUN_NEXT_STEAL_AFTER_US) {
                seenExecuted[i] = -1
                if (let Some(cell) <- w.runNextSlot.swap(None<SimpleUserActorRef>)) {
                    dispatcher.runNextPending.fetchAdd(-1)
                    return Some(cell)
                }
            }
        }
        None<SimpleUserActorRef>
    }

    private func runCell(cell: SimpleUserActorRef): Unit {
        donateIfHungry()
        currentRun.store(cell)
        try {
            cell.run()
        } catch (e: Exception) {
            cellLog.error("Actor Cell 执行异常: ${e}")
        } catch (e: Error) {
            // 工作线程绑定着一条运行队列，线程退出等于让亲和到它的所有 Actor 失联：Error 也必须兜住
            cellLog.error("Actor Cell 执行发生 Error: ${e}")
        }
        executed.fetchAdd(1)
    }

    func loop(spinTime: Duration): Unit {
        var idle: Int64 = 0
        var idleSince = MonoTime.now()
        var lastStealCheck = idleSince
        let stealInterval = Duration.microsecond * STEAL_CHECK_INTERVAL_US
        // 空闲等待的指数退避：自旋到期后从 200µs 起，逐级 ×5 到 100ms 封顶。
        // submit 在 sleeping 为真时必然 notifyAll，cond.wait 的超时只是丢失唤醒的安全网，
        // 之前固定 10ms 让空闲线程每秒无条件醒来 100 次；14 个线程的空转自旋+唤醒
        // 曾把空闲系统推到约 800% CPU（同吞吐是 protoactor-go 的 10 倍能耗）
        var backoffUs: Int64 = IDLE_BACKOFF_START_US
        while (true) {
            match (takeNext()) {
                case Some(cell) =>
                    if (idle > 0) {
                        idle = 0
                        clearHungry()
                        backoffUs = IDLE_BACKOFF_START_US
                    }
                    runCell(cell)
                case None =>
                    let now = MonoTime.now()
                    if (idle == 0) {
                        idleSince = now
                        markHungry()
                    }
                    idle++
                    if (now - lastStealCheck >= stealInterval) {
                        lastStealCheck = now
                        if (let Some(cell) <- stealStuckRunNext(now)) {
                            idle = 0
                            clearHungry()
                            backoffUs = IDLE_BACKOFF_START_US
                            runCell(cell)
                            continue
                        }
                    }
                    if (now - idleSince < spinTime) {
                        // 按时间自旋（而不是按次数），并让出处理器：
                        // 被本线程唤醒的仓颉线程（例如 ask 的等待方）可能排在当前处理器上
                        sleep(Duration.Zero)
                        continue
                    }
                    // 休眠期间仍然举手；idle 保持大于 0，醒来拿到 Cell 时再清除
                    idleSince = MonoTime.now() - spinTime
                    let waitUs = backoffUs
                    if (backoffUs < IDLE_BACKOFF_MAX_US) {
                        backoffUs = backoffUs * 5
                        if (backoffUs > IDLE_BACKOFF_MAX_US) {
                            backoffUs = IDLE_BACKOFF_MAX_US
                        }
                    }
                    synchronized(lock) {
                        sleeping.store(true)
                        // 设置 sleeping 之后再检查一次，避免与 submit 之间丢失唤醒
                        if (queue.isEmpty()) {
                            cond.wait(timeout: Duration.microsecond * waitUs)
                        }
                        sleeping.store(false)
                    }
            }
        }
    }
}

/**
 * 容器的 CPU 限额（向上取整的核数）；没有限额或读不到时为 None。
 * cgroup v2 读 cpu.max（"400000 100000" 或 "max 100000"），v1 读 cpu.cfs_quota_us / cpu.cfs_period_us。
 */
func cgroupCpuQuota(): Option<Int64> {
    func readText(path: String): Option<String> {
        try {
            if (!exists(path)) {
                return None<String>
            }
            Some(String.fromUtf8(File.readFrom(path)).trimAscii())
        } catch (_: Exception) {
            None<String>
        }
    }
    func toCpus(quota: Int64, period: Int64): Option<Int64> {
        if (quota <= 0 || period <= 0) {
            return None<Int64>
        }
        Some((quota + period - 1) / period)
    }
    if (let Some(text) <- readText("/sys/fs/cgroup/cpu.max")) {
        let parts = text.split(" ", removeEmpty: true)
        if (parts.size == 2) {
            if (let (Some(q), Some(p)) <- (Int64.tryParse(parts[0]), Int64.tryParse(parts[1]))) {
                return toCpus(q, p)
            }
        }
        return None<Int64>
    }
    if (let Some(q) <- readText("/sys/fs/cgroup/cpu/cpu.cfs_quota_us")) {
        if (let Some(p) <- readText("/sys/fs/cgroup/cpu/cpu.cfs_period_us")) {
            if (let (Some(qv), Some(pv)) <- (Int64.tryParse(q), Int64.tryParse(p))) {
                return toCpus(qv, pv)
            }
        }
    }
    None<Int64>
}

func envInt(name: String, defaultValue: Int64, minValue: Int64): Int64 {
    if (let Some(v) <- getVariable(name)) {
        if (let Some(n) <- Int64.tryParse(v)) {
            if (n >= minValue) {
                return n
            }
        }
    }
    defaultValue
}

/**
 * 默认调度器：亲和调度（与 Akka AffinityPool 同类）
 *
 * 每个 Actor 固定分配给一个工作线程，每个工作线程有自己的就绪队列，调度时不争用全局锁。
 * 工作线程空闲时先自旋（默认 50µs，CACTOR_DISPATCHER_SPIN_US）再休眠，降低唤醒延迟。
 * 线程数默认取 CPU 核数的 1/4（4–64），可用 CACTOR_DISPATCHER_THREADS 覆盖。
 * 每次调度最多处理的消息数默认 64，可用 CACTOR_DISPATCHER_THROUGHPUT 调整（对应 Akka 的 throughput）。
 * 会阻塞的 Actor 应使用 Props.withDispatcher("blocking")。
 */
public class ActorCellDispatcher <: CellExecutor {
    static let defaultInstance: ActorCellDispatcher = ActorCellDispatcher()
    private static let blockingInstance: BlockingCellExecutor = BlockingCellExecutor()
    // A1：ThreadPerActor 调度器（每 Actor 一根专属轻量线程）；按需启动
    private static let threadPerActorInstance: ThreadPerActorExecutor = ThreadPerActorExecutor()

    private let started: AtomicBool = AtomicBool(false)
    private let ready: AtomicBool = AtomicBool(false)
    private var workers: Array<DispatcherWorker> = Array<DispatcherWorker>()
    private let affinitySeq: AtomicInt64 = AtomicInt64(0)
    private let throughputValue: Int64
    // A2：一次捐赠最多转移的 Cell 数（0/1 = 退回逐个捐赠）。默认 16 把小批量扇出的
    // "找空闲线程 + 唤醒" 开销摊薄；可用 CACTOR_DISPATCHER_STEAL_BATCH 灰度调整或关闭。
    private let stealBatchValue: Int64
    // 举手等待捐赠的空闲线程数（忙线程每次运行前读一次，大于 0 才去找）
    let hungryCount: AtomicInt64 = AtomicInt64(0)
    // 捐赠扫描起点轮转序列
    let donateSeq: AtomicInt64 = AtomicInt64(0)
    // 全局"有 runNext 待取"计数：push 时 +1、被取走时 -1。
    // 空闲线程仅在其 > 0 时才去扫描各线程的 runNextSlot/executed——
    // 否则 14 个空闲线程每 250µs 全量扫一遍所有 worker，是跨核读风暴，
    // 还会偷走忙线程正在热的 Cell（实测扇出 T14 3.0M vs T4 11.7M 的主因）
    let runNextPending: AtomicInt64 = AtomicInt64(0)
    // 饥饿检测（E39）：某个工作线程卡在同一次 Cell 运行里超过阈值的次数，与最近一次的报告
    let starvationCount: AtomicInt64 = AtomicInt64(0)
    private let starvationLock: Mutex = Mutex()
    private var lastStarvationValue: Option<String> = None<String>
    // 仓颉线程 id → 工作线程下标（见 currentWorker）；启动时写一次，在 ready 置位前发布
    private var workerIds: Array<Int64> = Array<Int64>()
    private var workerSlots: Array<Int64> = Array<Int64>()

    init() {
        this.throughputValue = envInt("CACTOR_DISPATCHER_THROUGHPUT", 64, 1)
        this.stealBatchValue = envInt("CACTOR_DISPATCHER_STEAL_BATCH", 16, 0)
    }

    static func forName(name: String): CellExecutor {
        match (name) {
            case "blocking" | "blocking-io" => blockingInstance
            case "thread-per-actor" | "threadPerActor" | "thread-per-actor-io" => threadPerActorInstance
            case _ => defaultInstance
        }
    }

    public func nextAffinity(): Int64 {
        affinitySeq.fetchAdd(1)
    }

    public func throughput(): Int64 {
        throughputValue
    }

    public func mode(): String {
        "default"
    }

    public func execute(cell: SimpleUserActorRef): Unit {
        if (!ready.load()) {
            ensureStarted()
        }
        if (let Some(w) <- currentWorker()) {
            w.pushRunNext(cell)
            return
        }
        submitToAffinity(cell)
    }

    public func executeAgain(cell: SimpleUserActorRef): Unit {
        // 运行结束时一定在某个工作线程上：留在本线程，排到队尾
        if (let Some(w) <- currentWorker()) {
            w.pushLocal(cell)
            return
        }
        submitToAffinity(cell)
    }

    /** 默认调度器不按 Cell 预留资源，终止时无需回收 */
    public func release(cell: SimpleUserActorRef): Unit {}

    /**
     * 当前线程是本调度器的哪个工作线程（不是工作线程时为 None）。
     * 不用 ThreadLocal：仓颉的 ThreadLocal.get 实测单线程约 130–330ns，多线程并发时会互相阻塞（每次数微秒），
     * 每次调度都查一次会让多线程吞吐跌到单线程以下；Thread.currentThread.id 约 25ns 且不争用。
     * 线程 id 到工作线程的表在启动时建好，之后只读。
     */
    private func currentWorker(): Option<DispatcherWorker> {
        let ids = workerIds
        if (ids.size == 0) {
            return None<DispatcherWorker>
        }
        let id = Thread.currentThread.id
        let mask = ids.size - 1
        var i = id & mask
        while (true) {
            let key = ids[i]
            if (key == id) {
                return Some(workers[workerSlots[i]])
            }
            if (key < 0) {
                return None<DispatcherWorker>
            }
            i = (i + 1) & mask
        }
        None<DispatcherWorker>
    }

    func allWorkers(): Array<DispatcherWorker> {
        workers
    }

    func submitToAffinity(cell: SimpleUserActorRef): Unit {
        workers[cell.affinity % workers.size].submit(cell)
    }

    func stealBatch(): Int64 {
        stealBatchValue
    }

    /**
     * 选一个举手的空闲线程并把它的 hungry 置为 false（饿汉数同步减一）；没有则返回 None。
     * 起点轮转：固定从 0 号开始会让低编号线程成为捐赠热点。
     */
    func pickHungry(from: DispatcherWorker): Option<DispatcherWorker> {
        let n = workers.size
        let start = donateSeq.fetchAdd(1)
        for (k in 0..n) {
            let w = workers[(start + k) % n]
            if (!refEq(w, from) && w.hungry.load() && w.hungry.compareAndSwap(true, false)) {
                hungryCount.fetchAdd(-1)
                return Some(w)
            }
        }
        None<DispatcherWorker>
    }

    /** 把 Cell 交给一个举手的空闲线程；没有抢到返回 false */
    func donate(cell: SimpleUserActorRef, from: DispatcherWorker): Bool {
        match (pickHungry(from)) {
            case None => false
            case Some(w) =>
                w.adopt(cell)
                w.wakeUp()
                true
        }
    }

    private func ensureStarted(): Unit {
        if (started.compareAndSwap(false, true)) {
            var n = Int64(getProcessorCount()) / 4
            if (n < 4) {
                n = 4
            }
            if (n > 64) {
                n = 64
            }
            // 容器限额（cgroup CPU quota）小于核数时，线程数不超过限额：
            // 超出限额的线程只会互相抢时间片、被整组限流（与 Go 1.25 起按 cgroup 设置 GOMAXPROCS 同理）
            if (let Some(quota) <- cgroupCpuQuota()) {
                if (n > quota) {
                    n = quota
                }
            }
            n = envInt("CACTOR_DISPATCHER_THREADS", n, 1)
            let spin = Duration.microsecond * envInt("CACTOR_DISPATCHER_SPIN_US", 50, 0)
            let ws = Array<DispatcherWorker>(n, { i => DispatcherWorker(this, i) })
            workers = ws
            // 开放寻址表（容量为 2 的幂且至少是线程数的 4 倍），键为仓颉线程 id，值为工作线程下标
            var capacity: Int64 = 8
            while (capacity < n * 4) {
                capacity *= 2
            }
            let ids = Array<Int64>(capacity, repeat: -1)
            let slots = Array<Int64>(capacity, repeat: 0)
            for (index in 0..n) {
                let w = ws[index]
                let future = spawn {
                    markActorThread()
                    markAffinityWorkerThread()
                    // 等线程 id 表发布后再开始运行 Cell，保证本线程上的调度都能找到自己
                    while (!ready.load()) {
                        sleep(Duration.Zero)
                    }
                    w.loop(spin)
                }
                let id = future.thread.id
                var i = id & (capacity - 1)
                while (ids[i] >= 0) {
                    i = (i + 1) & (capacity - 1)
                }
                ids[i] = id
                slots[i] = index
            }
            workerSlots = slots
            workerIds = ids
            ready.store(true)
            let warnMs = envInt("CACTOR_STARVATION_WARN_MS", 1000, 0)
            if (warnMs > 0) {
                let me = this
                spawn {
                    me.watchStarvation(Duration.millisecond * warnMs)
                }
            }
        } else {
            while (!ready.load()) {
                sleep(Duration.Zero)
            }
        }
    }

    /**
     * 饥饿检测线程（E39，同 Akka 的 starvation detector）：周期性查看每个工作线程的执行计数，
     * 不空闲、计数却超过 threshold 没有推进 = 卡在同一次 Cell 运行里（处理方法在阻塞或长时间计算）。
     * 亲和到该线程的其他 Actor 这段时间都得不到运行，所以每次卡住告警一次并点名占住线程的 Actor。
     * 热路径上只有 runCell 的一次原子写；检测线程每 threshold/4（10–250ms）醒一次
     */
    private func watchStarvation(threshold: Duration): Unit {
        let ws = workers
        var interval = threshold / 4
        if (interval < Duration.millisecond * 10) {
            interval = Duration.millisecond * 10
        }
        if (interval > Duration.millisecond * 250) {
            interval = Duration.millisecond * 250
        }
        let seen = Array<Int64>(ws.size, repeat: -1)
        let since = Array<MonoTime>(ws.size, repeat: MonoTime.now())
        let warned = Array<Int64>(ws.size, repeat: -1)
        while (true) {
            sleep(interval)
            let now = MonoTime.now()
            for (i in 0..ws.size) {
                let w = ws[i]
                let executed = w.executed.load()
                // 空闲（举手等捐赠、或已休眠）不算卡住；计数推进说明运行正常
                if (executed != seen[i] || w.hungry.load() || w.sleeping.load()) {
                    seen[i] = executed
                    since[i] = now
                    continue
                }
                let stuck = now - since[i]
                if (stuck >= threshold && warned[i] != executed) {
                    warned[i] = executed
                    reportStarvation(i, w, stuck)
                }
            }
        }
    }

    private func reportStarvation(index: Int64, w: DispatcherWorker, stuck: Duration): Unit {
        let path = match (w.currentRun.load() as SimpleUserActorRef) {
            case Some(c) => c.fullPath()
            case None => "(未知)"
        }
        synchronized(starvationLock) {
            lastStarvationValue = Some(path)
        }
        starvationCount.fetchAdd(1)
        cellLog.warn("工作线程 #${index} 卡在 Actor ${path} 的一次运行里已 ${stuck.toMilliseconds()} ms，" +
            "亲和到该线程的其他 Actor 都在等待。阻塞调用（IO、sleep、同步等待 ask / Future）请放到 blocking 调度器" +
            "（Props.withDispatcher(\"blocking\") / TypedProps 的 dispatcher），或改用 pipeToSelf 异步接收结果；" +
            "阈值由 CACTOR_STARVATION_WARN_MS 设置（0 关闭）")
    }

    /** 饥饿告警次数（默认调度器；E39） */
    public static func starvationWarningCount(): Int64 {
        defaultInstance.starvationCount.load()
    }

    /** 最近一次饥饿告警点名的 Actor 路径 */
    public static func lastStarvationPath(): Option<String> {
        synchronized(defaultInstance.starvationLock) {
            defaultInstance.lastStarvationValue
        }
    }

    /** 默认调度器的工作线程数（未启动时为 0） */
    public static func getWorkerCount(): Int64 {
        defaultInstance.workerCount()
    }

    func workerCount(): Int64 {
        if (ready.load()) { workers.size } else { 0 }
    }

    /** 已执行的调度次数 */
    public static func getExecutedCount(): Int64 {
        var total: Int64 = 0
        let d = defaultInstance
        if (d.ready.load()) {
            for (w in d.workers) {
                total += w.executed.load()
            }
        }
        total
    }

    /** 等待执行的 Cell 数 */
    public static func getQueuedCount(): Int64 {
        var total: Int64 = 0
        let d = defaultInstance
        if (d.ready.load()) {
            for (w in d.workers) {
                total += w.queue.size
            }
        }
        total
    }

    /** 阻塞调度器的工作线程数（未启动时为 0） */
    public static func getBlockingWorkerCount(): Int64 {
        blockingInstance.workerCount()
    }

    /** ThreadPerActor 调度器当前存活的专属线程数（A1） */
    public static func getThreadPerActorThreadCount(): Int64 {
        threadPerActorInstance.liveCount()
    }

    /** ThreadPerActor 调度器累计创建 / 回收的线程数（A1，用于验证空闲回收） */
    public static func getThreadPerActorCreatedCount(): Int64 {
        threadPerActorInstance.createdCount()
    }

    public static func getThreadPerActorReapedCount(): Int64 {
        threadPerActorInstance.reapedCount()
    }

    /** Cell 终止时立即归还的专属线程槽次数（G1-10） */
    public static func getThreadPerActorReleasedCount(): Int64 {
        threadPerActorInstance.releasedCount()
    }

    /** 达到线程上限、回退到共享亲和池的次数（G1-10） */
    public static func getThreadPerActorFallbackCount(): Int64 {
        threadPerActorInstance.fallbackCount()
    }

    /** 运行期调整 ThreadPerActor 的空闲回收阈值（毫秒，0 = 不回收）；测试与调优用 */
    public static func setThreadPerActorIdleMillis(ms: Int64): Unit {
        threadPerActorInstance.setIdleMillis(ms)
    }

    /** 运行期调整 ThreadPerActor 线程总数上限；测试与调优用 */
    public static func setThreadPerActorMax(n: Int64): Unit {
        threadPerActorInstance.setMaxThreads(n)
    }

    /** 安装/清除停止竞态注入钩子（G2-7，仅测试使用） */
    public static func setStopRaceHook(hook: Option<() -> Unit>): Unit {
        setStopRaceHookInternal(hook)
    }
}

/**
 * 阻塞调度器：所有工作线程共享一个就绪队列（谁空闲谁取），
 * 某个 Actor 在 receive 中阻塞时，只占用一个线程，不影响默认调度器上的 Actor。
 * 初始线程数默认 16（CACTOR_BLOCKING_THREADS）；没有空闲线程可接手新任务时按需扩容，
 * 上限 CACTOR_BLOCKING_THREADS_MAX（默认 64），避免后来的 Actor 无限期排队。
 *
 * 扩容依据是"空闲线程数"而不是"线程总数"（E39，R16）：此前条件是排队数 > 线程总数，
 * 16 个线程全被阻塞的 Actor 占住时第 17 个任务的排队数只有 1，永远不扩容，只能无限期等待。
 */
class BlockingCellExecutor <: CellExecutor {
    private let lock = Mutex()
    private let cond: Condition
    private let queue = ArrayList<SimpleUserActorRef>()
    private var head: Int64 = 0
    private let started = AtomicBool(false)
    // 已启动的工作线程数（按需扩容时用 CAS 递增，避免多个线程同时扩容）
    private let workers = AtomicInt64(0)
    private let maxWorkers: Int64
    // 正在 take() 中等待任务的空闲线程数（只在 lock 内读写）
    private var idle: Int64 = 0

    init() {
        this.cond = synchronized(lock) { lock.condition() }
        this.maxWorkers = envInt("CACTOR_BLOCKING_THREADS_MAX", 64, 1)
    }

    public func nextAffinity(): Int64 {
        0
    }

    public func throughput(): Int64 {
        // 阻塞型 Actor 每次只处理少量消息就让出，避免长时间独占线程
        8
    }

    public func mode(): String {
        "blocking"
    }

    public func execute(cell: SimpleUserActorRef): Unit {
        if (!started.load()) {
            ensureStarted()
        }
        let starved = synchronized(lock) {
            queue.add(cell)
            cond.notify()
            // 排队任务多于空闲线程：其余线程都在执行（可能正被阻塞），新任务没人接
            queue.size - head > idle
        }
        if (starved) {
            let w = workers.load()
            if (w < maxWorkers && workers.compareAndSwap(w, w + 1)) {
                spawn {
                    markActorThread()
                    workerLoop()
                }
            }
        }
    }

    public func executeAgain(cell: SimpleUserActorRef): Unit {
        execute(cell)
    }

    /** 阻塞调度器不按 Cell 预留线程，终止时无需回收 */
    public func release(cell: SimpleUserActorRef): Unit {}

    private func ensureStarted(): Unit {
        if (started.compareAndSwap(false, true)) {
            let n = envInt("CACTOR_BLOCKING_THREADS", 16, 1)
            workers.store(n)
            for (_ in 0..n) {
                spawn {
                    markActorThread()
                    workerLoop()
                }
            }
        }
    }

    private func take(): SimpleUserActorRef {
        synchronized(lock) {
            while (head >= queue.size) {
                if (queue.size > 0) {
                    queue.clear()
                    head = 0
                }
                idle++
                cond.wait()
                idle--
            }
            let c = queue[head]
            head++
            if (head > 1024 && head * 2 > queue.size) {
                // 定期压缩已消费的前缀
                let rest = ArrayList<SimpleUserActorRef>()
                var i = head
                while (i < queue.size) {
                    rest.add(queue[i])
                    i++
                }
                queue.clear()
                queue.add(all: rest)
                head = 0
            }
            c
        }
    }

    private func workerLoop(): Unit {
        while (true) {
            let cell = take()
            try {
                cell.run()
            } catch (e: Exception) {
                cellLog.error("阻塞调度器执行异常: ${e}")
            } catch (e: Error) {
                cellLog.error("阻塞调度器执行发生 Error: ${e}")
            }
        }
    }

    /** 当前工作线程数（含按需扩容的线程） */
    func workerCount(): Int64 {
        workers.load()
    }
}

/**
 * ThreadPerActor 调度器（A1）：每个 Cell 一根专属的仓颉轻量线程。
 *
 * 为什么可行：仓颉线程是用户态轻量线程（M:N，可抢占），阻塞时 native 线程会切去执行其他就绪线程
 * （阻塞式 foreign 例外，见 docs/plan/20261117-actor.md §2.6）。因此 receive 里的 sleep / 同步 IO /
 * LLM 等待只让该 Actor 自己的线程停下，不会像亲和池那样拖慢同一 worker 上的其他 Actor。
 *
 * 线程池语义：线程按 Cell 懒创建、在两次调度之间挂起等待，空闲超过
 * CACTOR_THREAD_PER_ACTOR_IDLE_MS（默认 10s，0 = 不回收）后线程退出并从注册表移除；
 * 下一条消息到达时重新创建。线程总数上限 CACTOR_THREAD_PER_ACTOR_MAX（默认 1024），
 * 超过上限时回退到默认亲和池，保证任务不会被无声丢弃。
 *
 * 注册表用"开放寻址 + refEq"，键是 Cell 引用本身：不拼路径字符串，也不要求 ActorRef 实现 Equatable。
 * 注册表只在调度切换点（每批消息一次）加锁，目标负载（阻塞调用）下这点开销可以忽略。
 */
class ThreadPerActorExecutor <: CellExecutor {
    private let lock = Mutex()
    private var keys: Array<Option<SimpleUserActorRef>> = Array<Option<SimpleUserActorRef>>(64, repeat: None<SimpleUserActorRef>)
    private var slots: Array<Option<ThreadPerActorSlot>> = Array<Option<ThreadPerActorSlot>>(64, repeat: None<ThreadPerActorSlot>)
    private var used: Int64 = 0
    private let idleMillisValue: AtomicInt64 = AtomicInt64(envInt("CACTOR_THREAD_PER_ACTOR_IDLE_MS", 10000, 0))
    // G1-10：上限可在运行期调小以便测试回退计数（默认 CACTOR_THREAD_PER_ACTOR_MAX）。
    // 只在 slotFor / setMaxThreads 持锁时读写。
    private var maxThreads: Int64 = envInt("CACTOR_THREAD_PER_ACTOR_MAX", 1024, 1)
    private let throughputValue: Int64 = envInt("CACTOR_THREAD_PER_ACTOR_THROUGHPUT", 64, 1)
    private let live = AtomicInt64(0)
    private let created = AtomicInt64(0)
    private let reaped = AtomicInt64(0)
    // G1-10：Cell 终止时立即归还槽位的次数（与空闲回收分开计数）
    private let released = AtomicInt64(0)
    // G1-10：达到线程上限、回退到共享亲和池的次数；此前是静默降级
    private let fallbacks = AtomicInt64(0)
    private let lastFallbackWarnNanos = AtomicInt64(0)
    private let fallbackWarnIntervalNanos: Int64 =
        envInt("CACTOR_THREAD_PER_ACTOR_FALLBACK_WARN_MS", 5000, 0) * 1000000

    public func nextAffinity(): Int64 {
        0
    }

    public func throughput(): Int64 {
        throughputValue
    }

    public func mode(): String {
        "thread-per-actor"
    }

    public func execute(cell: SimpleUserActorRef): Unit {
        // 极少数情况下会在 slot 创建与 signal 之间被回收线程摘下：重试一次即可
        var attempts = 0
        while (attempts < 4) {
            attempts++
            match (slotFor(cell)) {
                case Some(s) =>
                    if (s.signal()) {
                        return
                    }
                case None =>
                    // 达到线程上限：回退到默认亲和池，任务仍然会被执行（计数并限速告警，不再静默）
                    fallbackToSharedPool(cell)
                    return
            }
        }
        fallbackToSharedPool(cell)
    }

    public func executeAgain(cell: SimpleUserActorRef): Unit {
        execute(cell)
    }

    /**
     * G1-10：Cell 已终止，立即归还专属线程槽（不等空闲超时）。
     * 计数立刻可用；被归还的槽线程在下一次循环顶部看到 stopped 即退出。
     */
    public func release(cell: SimpleUserActorRef): Unit {
        synchronized(lock) {
            if (let Some(s) <- lookupLocked(cell)) {
                s.release()
                removeLocked(cell)
                live.fetchAdd(-1)
                released.fetchAdd(1)
            }
        }
    }

    /** 回退到共享亲和池：计数 + 限速 WARN（每 CACTOR_THREAD_PER_ACTOR_FALLBACK_WARN_MS 最多一次） */
    private func fallbackToSharedPool(cell: SimpleUserActorRef): Unit {
        let total = fallbacks.fetchAdd(1) + 1
        warnFallback(total)
        ActorCellDispatcher.defaultInstance.execute(cell)
    }

    private func warnFallback(total: Int64): Unit {
        let now = monoNanos()
        let prev = lastFallbackWarnNanos.load()
        if (prev != 0 && now - prev < fallbackWarnIntervalNanos) {
            return
        }
        if (lastFallbackWarnNanos.compareAndSwap(prev, now)) {
            cellLog.warn("ThreadPerActor 专属线程槽已达上限 ${maxThreads}，回退到共享亲和池执行（累计回退 ${total} 次）。" +
                "持续负载下隔离会退化：调大 CACTOR_THREAD_PER_ACTOR_MAX，或检查是否存在大量长时间阻塞的 Actor")
        }
    }

    func idleMillis(): Int64 {
        idleMillisValue.load()
    }

    /** 运行期调整空闲回收阈值（0 = 不回收）；用于调优与测试，默认取 CACTOR_THREAD_PER_ACTOR_IDLE_MS */
    func setIdleMillis(ms: Int64): Unit {
        idleMillisValue.store(if (ms < 0) { 0 } else { ms })
    }

    /** 运行期调整线程总数上限；用于调优与测试，默认取 CACTOR_THREAD_PER_ACTOR_MAX */
    func setMaxThreads(n: Int64): Unit {
        synchronized(lock) {
            maxThreads = if (n < 1) { 1 } else { n }
        }
    }

    func liveCount(): Int64 {
        live.load()
    }

    func createdCount(): Int64 {
        created.load()
    }

    func reapedCount(): Int64 {
        reaped.load()
    }

    /** Cell 终止时立即归还的槽位次数（G1-10） */
    func releasedCount(): Int64 {
        released.load()
    }

    /** 达到线程上限、回退到共享亲和池的次数（G1-10） */
    func fallbackCount(): Int64 {
        fallbacks.load()
    }

    /** 当前 Cell 的专属线程槽；没有则创建线程并登记。达到上限时返回 None */
    private func slotFor(cell: SimpleUserActorRef): Option<ThreadPerActorSlot> {
        synchronized(lock) {
            if (let Some(s) <- lookupLocked(cell)) {
                return Some(s)
            }
            if (live.load() >= maxThreads) {
                return None<ThreadPerActorSlot>
            }
            let s = ThreadPerActorSlot(this, cell)
            insertLocked(cell, s)
            live.fetchAdd(1)
            created.fetchAdd(1)
            // 子线程启动后先等 signal：slotFor 返回后再由调用方置 pending，
            // 因此这里不需要把"已登记"与"已唤醒"做成一个原子步骤
            spawn {
                markActorThread()
                s.loop()
            }
            Some(s)
        }
    }

    /** 线程空闲到期后调用：确认确实没有待处理工作，再从注册表移除并允许线程退出 */
    func tryReap(slot: ThreadPerActorSlot): Bool {
        synchronized(lock) {
            if (!slot.tryStop()) {
                return false
            }
            removeLocked(slot.cell)
        }
        live.fetchAdd(-1)
        reaped.fetchAdd(1)
        true
    }

    private func indexOfLocked(cell: SimpleUserActorRef): Int64 {
        let mask = keys.size - 1
        var i = Int64(cell.hashCode()) & mask
        while (true) {
            match (keys[i]) {
                case Some(k) =>
                    if (refEq(k, cell)) {
                        return i
                    }
                    i = (i + 1) & mask
                case None => return -1
            }
        }
        -1
    }

    private func lookupLocked(cell: SimpleUserActorRef): Option<ThreadPerActorSlot> {
        let i = indexOfLocked(cell)
        if (i < 0) {
            None<ThreadPerActorSlot>
        } else {
            slots[i]
        }
    }

    private func insertLocked(cell: SimpleUserActorRef, slot: ThreadPerActorSlot): Unit {
        if ((used + 1) * 4 > keys.size) {
            rehashLocked(keys.size * 2)
        }
        var i = Int64(cell.hashCode()) & (keys.size - 1)
        while (keys[i].isSome()) {
            i = (i + 1) & (keys.size - 1)
        }
        keys[i] = Some(cell)
        slots[i] = Some(slot)
        used++
    }

    private func removeLocked(cell: SimpleUserActorRef): Unit {
        let i = indexOfLocked(cell)
        if (i < 0) {
            return
        }
        keys[i] = None<SimpleUserActorRef>
        slots[i] = None<ThreadPerActorSlot>
        used--
        // 开放寻址不能留空洞：直接重建（回收很少发生，且表规模与活跃线程数同阶）
        rehashLocked(keys.size)
    }

    private func rehashLocked(capacityHint: Int64): Unit {
        let oldKeys = keys
        let oldSlots = slots
        var capacity: Int64 = 64
        while (capacity < (used + 1) * 4) {
            capacity *= 2
        }
        if (capacityHint > capacity) {
            capacity = capacityHint
        }
        let newKeys = Array<Option<SimpleUserActorRef>>(capacity, repeat: None<SimpleUserActorRef>)
        let newSlots = Array<Option<ThreadPerActorSlot>>(capacity, repeat: None<ThreadPerActorSlot>)
        for (i in 0..oldKeys.size) {
            match (oldKeys[i]) {
                case Some(k) =>
                    var j = Int64(k.hashCode()) & (capacity - 1)
                    while (newKeys[j].isSome()) {
                        j = (j + 1) & (capacity - 1)
                    }
                    newKeys[j] = Some(k)
                    newSlots[j] = oldSlots[i]
                case None => ()
            }
        }
        keys = newKeys
        slots = newSlots
    }
}

/** ThreadPerActor 模式下每个 Cell 的运行槽：待运行标志 + 空闲等待 */
class ThreadPerActorSlot {
    let cell: SimpleUserActorRef
    private let owner: ThreadPerActorExecutor
    private let lock = Mutex()
    private let cond: Condition
    private var pending = false
    private var stopped = false

    init(owner: ThreadPerActorExecutor, cell: SimpleUserActorRef) {
        this.owner = owner
        this.cell = cell
        this.cond = synchronized(lock) { lock.condition() }
    }

    /** 唤醒专属线程处理该 Cell；已被回收时返回 false，由调用方重建槽位 */
    func signal(): Bool {
        synchronized(lock) {
            if (stopped) {
                return false
            }
            pending = true
            cond.notify()
        }
        true
    }

    /**
     * Cell 终止时由 owner 调用（G1-10）：立即把槽标记为停止并唤醒等待中的线程，
     * 线程随后在 loop 顶部看到 stopped 退出。可重复调用。
     */
    func release(): Unit {
        synchronized(lock) {
            stopped = true
            cond.notify()
        }
    }

    /**
     * 空闲到期时的退出检查：有待处理工作（pending）或已被 release（stopped）就拒绝退出。
     * 与 signal 共用锁，保证"检查 pending + 置 stopped"是原子的。
     * 已 stopped 时返回 false，避免与 release() 竞争时 owner 重复扣减 live 计数。
     */
    func tryStop(): Bool {
        synchronized(lock) {
            if (stopped || pending) {
                return false
            }
            stopped = true
        }
        true
    }

    func loop(): Unit {
        while (true) {
            var run = false
            synchronized(lock) {
                // G1-10：被 release（Cell 已终止）后直接退出，不再等空闲超时
                if (stopped) {
                    return
                }
                if (!pending) {
                    let idleMs = owner.idleMillis()
                    if (idleMs > 0) {
                        let deadline = MonoTime.now() + Duration.millisecond * idleMs
                        // 同时等待 pending 与 stopped：release 唤醒后立即退出
                        while (!pending && !stopped) {
                            let now = MonoTime.now()
                            if (now >= deadline) {
                                break
                            }
                            cond.wait(timeout: deadline - now)
                        }
                    } else {
                        while (!pending && !stopped) {
                            cond.wait()
                        }
                    }
                }
                if (stopped) {
                    return
                }
                if (pending) {
                    pending = false
                    run = true
                }
            }
            if (!run) {
                // 空闲超时：从注册表移除后线程退出；若期间又来了消息（tryStop=false），继续循环
                if (owner.tryReap(this)) {
                    return
                }
                continue
            }
            try {
                cell.run()
            } catch (e: Exception) {
                cellLog.error("ThreadPerActor 执行异常: ${e}")
            } catch (e: Error) {
                cellLog.error("ThreadPerActor 执行发生 Error: ${e}")
            }
        }
    }
}
