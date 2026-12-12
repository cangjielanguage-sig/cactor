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
import cactor_core.actor.*
import cactor_core.message.{Message, MessageResult, AutoReceivedMessage, TracedMessage}
import cactor_foundation.logging.{Logger, Logging, LogLevel, Mdc}
import cactor_foundation.monitoring.{TraceContext, continueTrace, withTraceMdc}

// ======================= 邮箱 =======================

/**
 * 自适应自旋锁：先用少量纯自旋，超过阈值后让出处理器（sleep(0)）。
 *
 * 用于邮箱：每 Cell 一把、临界区极短（写一个数组槽 + 一次普通自增）。
 * 实测（8 发送方 × 100 Cell，即扇出的真实访问模式）比 std Mutex 快约 2.3 倍
 * （16ms vs 35ms / 160 万次），因为 Mutex 每次加解锁都要进运行时的重量级路径，
 * 而这里通常一次 CAS 就拿到锁。
 *
 * 2026-11-04 复核：本锁的等待路径曾改为 TTAS（先 load 再 CAS），用独立微基准
 * （8 线程 × 100 锁 × 20 万次/线程）和整机交替 A/B 实测均**无收益或略慢**
 * （CAS 177–181ms vs TTAS 180–186ms），说明本场景争用主要来自临界区本身而非
 * 等待者的 RMW；已保留原实现，避免未经验证的复杂度。
 *
 * 为什么不直接用纯自旋：扇入（多个发送方同时打同一个 Cell）时纯自旋会让持锁方被抢占后
 * 其余线程空转；32 次自旋后 sleep(0) 让出处理器，避免活锁。这是原注释"自旋锁慢 3 倍"的
 * 场景——那是纯自旋测得的，加上让出后不成立。
 *
 * 实现 Lock 接口，因此仍可继续用 synchronized(lock) { } 语法。
 */
class SpinLock <: Lock {
    private let held = AtomicBool(false)

    public func lock(): Unit {
        var spins: Int64 = 0
        while (!held.compareAndSwap(false, true)) {
            spins++
            // 前 32 次纯自旋（临界区短，通常很快释放）；之后让出处理器避免空转
            if (spins > 32) {
                sleep(Duration.Zero)
            }
        }
    }

    public func tryLock(): Bool {
        held.compareAndSwap(false, true)
    }

    public func unlock(): Unit {
        held.store(false)
    }
}

// 邮箱缓冲区参数与共享空数组哨兵（P1-13/P1-14）。放在包级：struct 不支持静态字段，
// 且哨兵只读、全进程一份。
let MAILBOX_INITIAL_CAPACITY: Int64 = 1
let MAILBOX_RETAIN_CAPACITY: Int64 = 256
let EMPTY_MESSAGES: Array<Option<Message>> = Array<Option<Message>>()
let EMPTY_SENDERS: Array<Option<String>> = Array<Option<String>>()
let EMPTY_SENDER_REFS: Array<Option<ActorRef>> = Array<Option<ActorRef>>()

/**
 * 无界邮箱（A4 起内联在 SimpleUserActorRef 上）：双缓冲数组，稳态下不分配内存。
 * - 发送方持锁追加到 incoming；消费方读空 draining 后持锁与 incoming 整体交换，之后无锁处理整批；
 * - 不用链表：仓颉原子变量是堆对象，链表每条消息至少两次分配，多线程下分配/GC 不能随线程扩展；
 * - 不用 std Mutex：扇入时走运行时重量级路径，这里用内联自适应自旋锁（32 次自旋后 sleep(0)）；
 * - 缓冲区首条消息才分配，突发后超大缓冲在交换时丢弃。
 *
 * P1-18（留档）：曾把邮箱改为 struct 内联进 Cell，值类型省对象头但 mut 方法每次按值复制整个
 * struct，吞吐损失过半，已回退。A4 改为"把字段与方法直接并入 Cell"：不复制、不加间接层，
 * 只省掉独立对象的头与指针（实测对象约 38 B）。
 */
/** 父 Actor 的子表与它的锁（R8）：只为有子 Actor 的 Cell 分配 */
class ChildTable {
    let map = HashMap<String, SimpleUserActorRef>(4)
    // 子 Actor 的创建顺序（RestForOne 语义需要：失败的子 Actor 及其之后创建的兄弟一起重启）
    let creationOrder = ArrayList<String>()
    let lock = Mutex()
    // 重启等待旧子 Actor 终止期间保存重启原因（只在父线程访问）。放在这里而不是 Cell 上：
    // 只有有子 Actor 的 Actor 才会进入等待，叶 Actor 不为它多付一个字段
    var recreateCause: Option<Exception> = None<Exception>
    // 匿名子 Actor 的序号：只由父线程写。放在子表里，叶 Actor 不再为它多占 8 字节
    var anonymousSeq: Int64 = 0
}

/**
 * Cell 的冷字段（P2/A4）：stash、become、watch、定时器、接收超时、停止合批计数
 * 只在少数 Actor 上出现，却各有 32 字节的 `Option` 槽位常驻在 Cell 里。把它们收进一个按需分配的
 * 小对象后，叶 Actor 只多付一个指针（32 B），而不是 8 个槽位（256 B）。
 *
 * 线程域：除 `stoppingChildCount` 外都只在 Cell 线程内访问；`stoppingChildCount` 由父在置
 * BATCH_BIT 前写入（seq_cst），子看到该位后才读，与原字段的发布方式一致。
 */
class CellExtras {
    var watchersValue: Option<ArrayList<SimpleUserActorRef>> = None<ArrayList<SimpleUserActorRef>>
    var watchingValue: Option<WatchingState> = None<WatchingState>
    var behaviorsValue: Option<ArrayList<Receive>> = None<ArrayList<Receive>>
    var stashBufferValue: Option<ArrayList<Envelope>> = None<ArrayList<Envelope>>
    var unstashedValue: Option<ArrayList<Envelope>> = None<ArrayList<Envelope>>
    var timeoutStateValue: Option<ReceiveTimeoutState> = None<ReceiveTimeoutState>
    var cellTimersValue: Option<CellTimers> = None<CellTimers>
    var stoppingChildCount: Option<AtomicInt64> = None<AtomicInt64>
    var loggerValue: Option<Logger> = None<Logger>
    var unstashIndex: Int64 = 0
    // C5：最近一次积压告警的单调时刻（纳秒，0 = 从未告警），用于按阈值窗口限流
    var lastBacklogWarnNanos: Int64 = 0
}

/**
 * 有界/优先级邮箱的附加对象（P2/A4）：此前是 Cell 上两个 `Option` 槽位，
 * 无界邮箱（绝大多数 Actor）永远为 None。合并成一个 Option 后，每个无界 Actor 少一个槽位。
 * 只在构造时写入一次，之后不再变，任意线程读都安全。
 */
class MailboxAux {
    var bounded: Option<BoundedSlots> = None<BoundedSlots>
    var priority: Option<PriorityCellMailbox> = None<PriorityCellMailbox>
}

/**
 * 异常计数（R19）：此前与已处理数共用一个 64 位字、各占 16 位，在 65535 饱和后却仍按 counter 导出
 * （rate() 变成 0）；死信由多个发送方并发自增，"先读后加"的饱和判断有竞态，会进位污染相邻的重启计数。
 * 现在各自 64 位、只对出过异常的 Actor 分配
 */
class CellAnomalies {
    let deadLetters = AtomicInt64(0)
    let restarts = AtomicInt64(0)
    let unhandled = AtomicInt64(0)
    // 最近一次**实际**完成重启（新实例创建好）的单调时刻，相对 MONO_EPOCH 的纳秒；0 = 从未重启。
    // 退避监督据此计算"重启后稳定运行了多久"：此前用"失败时刻 + 退避延迟"估算，定时器或调度一晚到，
    // 估算的运行时长就虚增，计数被误清零，maxRestarts 永远到不了（负载下无限重启）。
    // 父 Actor 在自己的线程读它（子的失败决策），所以用原子量
    let lastRestartNanos = AtomicInt64(0)
}

// Block 等待的分段长度：目标停止时没有人归还占位，等待者靠分段超时发现并放弃
let BLOCK_RECHECK: Duration = Duration.millisecond * 50

/**
 * 有界邮箱的占位（只有 MAILBOX_BOUNDED 的 Actor 分配）：计数 + Block 策略的等待者。
 * 唤醒协议：等待者先 waiters+1 再尝试占位，接收方先归还占位再读 waiters（都是 seq_cst 原子量）——
 * 两者至少有一方看到对方：要么等待者占位成功，要么接收方看到 waiters>0 去唤醒；
 * 唤醒在锁内，等待者从"占位失败"到 wait 也一直持锁，所以不会漏掉
 */
class BoundedSlots {
    // 容量与溢出策略只有有界邮箱用：放在这里，无界/优先级 Actor 不再各付 16 字节
    let capacity: Int64
    let overflow: MailboxOverflow
    let count = AtomicInt64(0)
    let waiters = AtomicInt64(0)
    private let lock = Mutex()
    private let cond: Condition
    private let warnedOnWorker = AtomicBool(false)

    init(capacity: Int64, overflow: MailboxOverflow) {
        this.capacity = capacity
        this.overflow = overflow
        this.cond = synchronized(lock) { lock.condition() }
    }

    func signal(): Unit {
        synchronized(lock) {
            cond.notify()
        }
    }

    /**
     * Actor 停止时唤醒全部等待者（G1-4 / P1-5）：调用方已置 TERM_BIT。
     * 等待者从检查 stopped() 到 wait 一直持锁，这里拿锁后再 notifyAll，不会漏掉正要进入等待的人；
     * 被唤醒者重查 stopped() 为真即放弃（计死信），不必再等 BLOCK_RECHECK 的分段超时
     */
    func signalAllStopped(): Unit {
        synchronized(lock) {
            cond.notifyAll()
        }
    }

    /** 等到占到一个位置（true）、超时或 Actor 停止（false） */
    func awaitSlot(capacity: Int64, timeout: Duration, stopped: () -> Bool): Bool {
        let deadline = MonoTime.now() + timeout
        waiters.fetchAdd(1)
        try {
            synchronized(lock) {
                while (!stopped()) {
                    if (count.fetchAdd(1) < capacity) {
                        return true
                    }
                    count.fetchAdd(-1)
                    let remaining = deadline - MonoTime.now()
                    if (remaining <= Duration.Zero) {
                        return false
                    }
                    // 分段等待：Actor 停止时没有人归还占位，靠这一段超时重新检查
                    cond.wait(timeout: if (remaining < BLOCK_RECHECK) { remaining } else { BLOCK_RECHECK })
                }
                false
            }
        } finally {
            waiters.fetchAdd(-1)
        }
    }

    /** 每个邮箱只告警一次：说明为什么没有等待 */
    func warnBlockedOnWorker(path: String): Unit {
        if (warnedOnWorker.compareAndSwap(false, true)) {
            cellLog.warn("Actor ${path} 的有界邮箱已满（Block 策略），发送方在 Actor 处理方法内：不等待，按超时计死信。" +
                "Actor 之间的背压请用 ask / 确认消息实现，Block 只适用于 Actor 之外的生产者（main、外部线程、blocking 调度器）")
        }
    }
}

/** 单调时钟的固定基点：把 MonoTime 存成原子 Int64 用 */
let MONO_EPOCH: MonoTime = MonoTime.now()

func monoNanos(): Int64 {
    let n = (MonoTime.now() - MONO_EPOCH).toNanoseconds()
    if (n <= 0) { 1 } else { n }
}

/**
 * 优先级邮箱：按 Message.priority() 从高到低处理，同优先级先进先出。
 * 列表按优先级升序保存，新消息插在同优先级元素之前，因此 removeLast 取到的是最高优先级里最早的消息。
 */
class PriorityCellMailbox {
    private let lock = SpinLock()
    private let items = ArrayList<Envelope>()
    private let size = AtomicInt64(0)
    // 已关闭：与入队在同一把锁内判定，避免停止与并发发送之间出现滞留消息
    private var closed: Bool = false

    /** 入队；邮箱已关闭时返回 false（消息应计为死信） */
    func add(message: Message, sender: Option<String>, senderRef: Option<ActorRef>): Bool {
        let env = Envelope(message, sender, senderRef)
        let p = message.priority()
        synchronized(lock) {
            if (closed) {
                return false
            }
            // 第一个 priority >= p 的位置
            var lo: Int64 = 0
            var hi: Int64 = items.size
            while (lo < hi) {
                let mid = (lo + hi) / 2
                if (items[mid].message.priority() < p) {
                    lo = mid + 1
                } else {
                    hi = mid
                }
            }
            items.add(env, at: lo)
            size.fetchAdd(1)
            true
        }
    }

    func close(): Unit {
        synchronized(lock) {
            closed = true
        }
    }

    func poll(): Option<Envelope> {
        synchronized(lock) {
            if (items.size == 0) {
                return None<Envelope>
            }
            size.fetchAdd(-1)
            items.remove(at: items.size - 1)
        }
    }

    func nonEmpty(): Bool {
        size.load() > 0
    }

    func count(): Int64 {
        size.load()
    }
}

