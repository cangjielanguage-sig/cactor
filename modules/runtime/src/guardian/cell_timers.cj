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

// ======================= 定时器 =======================

func discardTask(_: ScheduledTask): Unit {}

class TimerEntry {
    let generation: Int64
    let timer: ScheduledTask
    let single: Bool
    init(generation: Int64, timer: ScheduledTask, single: Bool) {
        this.generation = generation
        this.timer = timer
        this.single = single
    }
}

/**
 * Actor 级定时器：经系统调度器（ActorScheduler，默认 std.sync.Timer）安排（E52）。
 * 定时器线程只负责把带代次的 TimerEnvelope 放进邮箱；投递时在 Cell 内校验代次，
 * 因此 cancel 或同 key 重新 start 之后，已在途的旧消息不会被处理。
 */
/**
 * receive-timeout 状态（P1-16）：只有调用过 setReceiveTimeout 的 Actor 才分配。
 * 之前 4 个字段（value/lastActivity/generation/timer，约 32 B）内联在 Cell 里，
 * 而绝大多数 Actor 从不使用 receive timeout；改为 Option<ReceiveTimeoutState>（内联 8 B）。
 */
class ReceiveTimeoutState {
    var value: Duration = Duration.Zero
    var lastActivity: MonoTime = MonoTime.now()
    var generation: Int64 = 0
    var timer: Option<ScheduledTask> = None<ScheduledTask>
}

class CellTimers <: TimerScheduler {
    private let cell: SimpleUserActorRef
    private let entries = HashMap<String, TimerEntry>()
    private var generationSeq: Int64 = 0

    init(cell: SimpleUserActorRef) {
        this.cell = cell
    }

    private func nextGeneration(): Int64 {
        generationSeq++
        generationSeq
    }

    public func startSingleTimer(key: String, message: Message, delay: Duration): Unit {
        cancel(key)
        let gen = nextGeneration()
        let target = cell
        let t = target.guardian.scheduler().scheduleOnce(delay, { => target.deliverTimer(TimerEnvelope(key, gen, message)) })
        entries.add(key, TimerEntry(gen, t, true))
    }

    public func startTimerWithFixedDelay(key: String, message: Message, delay: Duration): Unit {
        cancel(key)
        let gen = nextGeneration()
        let target = cell
        let t = target.guardian.scheduler().scheduleWithFixedDelay(delay, delay,
            { => target.deliverTimer(TimerEnvelope(key, gen, message)) })
        entries.add(key, TimerEntry(gen, t, false))
    }

    public func startTimerAtFixedRate(key: String, message: Message, interval: Duration): Unit {
        cancel(key)
        let gen = nextGeneration()
        let target = cell
        let t = target.guardian.scheduler().scheduleAtFixedRate(interval, interval,
            { => target.deliverTimer(TimerEnvelope(key, gen, message)) })
        entries.add(key, TimerEntry(gen, t, false))
    }

    public func isTimerActive(key: String): Bool {
        entries.contains(key)
    }

    public func cancel(key: String): Unit {
        if (let Some(e) <- entries.remove(key)) {
            e.timer.cancel()
        }
    }

    public func cancelAll(): Unit {
        for ((_, e) in entries) {
            e.timer.cancel()
        }
        entries.clear()
    }

    /** 投递时校验：返回 true 表示应交给 receive 处理 */
    func accept(envelope: TimerEnvelope): Bool {
        match (entries.get(envelope.key)) {
            case Some(e) where e.generation == envelope.generation =>
                if (e.single) {
                    entries.remove(envelope.key)
                }
                true
            case _ => false
        }
    }
}

