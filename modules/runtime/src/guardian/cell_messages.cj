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

// ======================= 系统消息 =======================

abstract class SysMsg {}

/**
 * 系统消息队列的节点：无锁栈（Treiber stack），出队时整体取下并反转为先进先出。
 * 系统消息很少，用无锁栈代替“互斥锁 + ArrayList”，每个 Cell 省下约 200 字节。
 */
class SysNode {
    let msg: SysMsg
    let next: Option<SysNode>

    init(msg: SysMsg, next: Option<SysNode>) {
        this.msg = msg
        this.next = next
    }
}

class SysClosed <: SysMsg {}

/** Cell 终止后栈顶被换成这个哨兵，之后发来的系统消息按“死亡后”规则处理 */
let SYS_CLOSED: SysNode = SysNode(SysClosed(), None<SysNode>)

// schedState 状态字位定义（见 SimpleUserActorRef.schedState 说明）
let SCHED_BIT: Int64 = 1
let TERM_BIT: Int64 = 2
// P2-4：incoming 是否有新消息的乐观提示位。权威判定仍是邮箱锁内的 inCount，
// 这个位只让消费方在锁外走"邮箱为空"的快速路径。只在"一批的第一条消息"时置位、
// 在消费方换批/确认空批时清除，因此不再有每条 tell 一次的原子 RMW。
let INCOMING_BIT: Int64 = 4
// 清除 INCOMING_BIT 的掩码（仓颉整数没有按位取反运算符，用补码常量：~4 == -5）
let INCOMING_CLEAR_MASK: Int64 = -5
// SYS_BIT（P1-17）：系统消息队列"已分配"标记。系统消息队列按需分配：
// 从未收到系统消息的 Actor 不占那个 AtomicOptionReference（约 55 B）。
// 置位前队列对象已在邮箱锁内发布，消费方看到 SYS_BIT 后即可无锁读取该引用。
let SYS_BIT: Int64 = 8
// START_BIT（P1-17）：启动待处理标记，替代每个 Actor 创建时的 SysStarted 系统消息。
let START_BIT: Int64 = 16
// 清除 START_BIT 的掩码（~16 == -17）
let START_CLEAR_MASK: Int64 = -17
// 清除调度位（bit0）的掩码：除 bit0 外全 1（仓颉整数没有按位取反运算符，用补码常量）
let SCHED_CLEAR_MASK: Int64 = -2
// 停止子树时"父线程内联领养"的子数上限：超过则改为并行分发到各子自己的 worker。
// 可用 CACTOR_INLINE_STOP_LIMIT 覆盖（设为 0 则总是并行，设为很大则总是内联），便于对照实测。
let INLINE_STOP_LIMIT: Int64 = envInt("CACTOR_INLINE_STOP_LIMIT", 4096, 0)

// BATCH_BIT（R15）：父 Actor 正在"合批停止"子树。此前是父的懒分配 Option<AtomicInt64> 字段，
// 子 Actor 在自己的线程里读它，与父的首次写入并发——多字 Option 可能读到撕裂值。
// 先由父在 CellExtras 里写好计数，再 fetchOr 置位发布；子看到该位后才读计数。
let BATCH_BIT: Int64 = 32
let BATCH_CLEAR_MASK: Int64 = -33
// CHILDREN_BIT（R8）：子 Actor 表已分配。lookup / liveCells 在别的线程读子表，先看到该位再读字段（同 SYS_BIT 的发布方式）
let CHILDREN_BIT: Int64 = 64
// STATS_BIT（R19）：异常计数（死信 / 重启 / 未处理）已分配，见 CellMailbox.anomalies
let STATS_BIT: Int64 = 128
// PAUSE_BIT（E33）：上层 Actor 失败待决，本 Actor 随之暂停处理用户消息（Akka faultSuspend 的 suspendChildren）。
// 与自身失败的 STATE_SUSPENDED 分开记：自身失败由父的决定解除，随父暂停由父恢复解除，两者互不覆盖——
// 否则父恢复时会把一个尚未得到决定的失败子 Actor 提前放行。
// 只在本 Cell 线程处理系统消息时改写；与其他线程的调度位共用一个原子字，所以用 fetchOr / fetchAnd
let PAUSE_BIT: Int64 = 256
let PAUSE_CLEAR_MASK: Int64 = -257

/** 标记 Actor 调度线程：系统终止时据此判断调用方是否就在某个 Actor 中 */
let actorThreadFlag: ThreadLocal<Bool> = ThreadLocal<Bool>()

func markActorThread(): Unit {
    actorThreadFlag.set(true)
}

/** 当前线程是否是 Actor 调度线程（在 Actor 的消息处理中） */
public func isActorThread(): Bool {
    actorThreadFlag.get() ?? false
}

class SysTerminate <: SysMsg {}

/** 创建后的第一条系统消息：在 Cell 线程中调用 Actor.onStarted */
class SysStarted <: SysMsg {}

/** 父 Actor 对本 Actor 失败的决定：恢复 */
class SysResume <: SysMsg {}

/** 父 Actor 进入 / 离开"失败待决"：整棵子树随之暂停 / 继续处理用户消息（E33） */
class SysParentSuspend <: SysMsg {}

class SysParentResume <: SysMsg {}

class SysRecreate <: SysMsg {
    let cause: Exception
    init(cause: Exception) { this.cause = cause }
}

class SysWatch <: SysMsg {
    let watcher: SimpleUserActorRef
    init(watcher: SimpleUserActorRef) { this.watcher = watcher }
}

class SysUnwatch <: SysMsg {
    let watcher: SimpleUserActorRef
    init(watcher: SimpleUserActorRef) { this.watcher = watcher }
}

class SysDeathNotification <: SysMsg {
    let actor: SimpleUserActorRef
    init(actor: SimpleUserActorRef) { this.actor = actor }
}

class SysChildFailed <: SysMsg {
    let child: SimpleUserActorRef
    let cause: Exception
    init(child: SimpleUserActorRef, cause: Exception) {
        this.child = child
        this.cause = cause
    }
}

class SysChildTerminated <: SysMsg {
    let child: SimpleUserActorRef
    init(child: SimpleUserActorRef) { this.child = child }
}

/** 停止合批（P5-2）：一批子 Actor 全部终止的汇总信号（替代每子一条 SysChildTerminated） */
class SysChildrenTerminated <: SysMsg {}

/**
 * 本 Actor 发起的死亡监视（冷数据，首次 watch 时才分配；多数 Actor 用不到，不占 Cell 字段）。
 *
 * 与 Akka 的 DeathWatch 相同（E32）：
 * - 目标死亡时 Terminated 入**用户邮箱**队尾，而不是在系统消息处理中直接调用 receive——
 *   目标死前发来的消息已经在邮箱里，必然先于 Terminated 被处理（R6）；
 * - 入队后尚未处理时 unwatch，该 Terminated 被丢弃（queued）；
 * - watchWith 的自定义消息保存在 Cell 上，重启后的新实例收到的仍是它（T3）。
 */
class WatchingState {
    let targets = HashMap<String, SimpleUserActorRef>(4)
    // watchWith 登记的自定义消息（按目标路径）
    let messages = HashMap<String, Message>()
    // 已入队、尚未处理的 Terminated：目标与（取出时替换成的）自定义消息
    let queued = ArrayList<(SimpleUserActorRef, Option<Message>)>()

    /** 取出并移除 target 的待处理记录；没有（已 unwatch 或不是 DeathWatch 产生的）返回 None */
    func takeQueued(target: SimpleUserActorRef): Option<Option<Message>> {
        var i: Int64 = 0
        while (i < queued.size) {
            let (t, m) = queued[i]
            if (refEq(t, target)) {
                queued.remove(at: i)
                return Some(m)
            }
            i++
        }
        None
    }
}

class SysReceiveTimeout <: SysMsg {
    let generation: Int64
    init(generation: Int64) { this.generation = generation }
}

/** 定时器投递的包装消息：投递时校验代次，已取消或已被替换的定时器消息会被丢弃 */
class TimerEnvelope <: AutoReceivedMessage & NotInfluenceReceiveTimeout {
    let key: String
    let generation: Int64
    let payload: Message
    init(key: String, generation: Int64, payload: Message) {
        this.key = key
        this.generation = generation
        this.payload = payload
    }
    public func messageType(): String { "TimerEnvelope" }
    public func priority(): Int32 { payload.priority() }
    public func messageId(): String { payload.messageId() }
    public func timestamp(): Int64 { payload.timestamp() }
}

/** Stash / 优先级邮箱中保存的一条消息 */
class Envelope {
    let message: Message
    let sender: Option<String>
    let senderRef: Option<ActorRef>
    init(message: Message, sender: Option<String>, senderRef: Option<ActorRef>) {
        this.message = message
        this.sender = sender
        this.senderRef = senderRef
    }
}

/** Actor 请求重启（receive 返回 MessageResult.Restart） */
class RestartRequestedException <: Exception {
    init() { super("receive 返回 MessageResult.Restart") }
}

/** Actor 请求上报（receive 返回 MessageResult.Escalate） */
class EscalateRequestedException <: Exception {
    init() { super("receive 返回 MessageResult.Escalate") }
}

