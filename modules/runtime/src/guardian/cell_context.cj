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

// ======================= 上下文 =======================

/**
 * Actor Cell 的上下文：每个 Cell 一个实例（不再为每条消息分配），只在 Cell 线程内使用
 */
public class CellContext <: ActorContext {
    private let cell: SimpleUserActorRef
    private var loggerValue: Option<Logger> = None<Logger>

    init(cell: SimpleUserActorRef) {
        this.cell = cell
    }

    public func sender(): Option<String> {
        cell.senderPathInternal()
    }

    public prop self: ActorRef {
        get() { cell }
    }

    public func senderRef(): Option<ActorRef> {
        cell.senderRefInternal()
    }

    public func parent(): Option<ActorRef> {
        match (cell.parentCell) {
            case Some(p) => Some<ActorRef>(p)
            case None => None<ActorRef>
        }
    }

    public func reply(message: Message): Unit {
        cell.replyInternal(message)
    }

    public func send(target: ActorRef, message: Message): Unit {
        target.tell(message, cell)
    }

    public func actorOf(props: Props<Actor>, name: String): ActorRef {
        cell.spawnChild(props, name)
    }

    public func actorOf(creator: () -> Actor): ActorRef {
        cell.spawnAnonymousChild(creator)
    }

    public func children(): Array<ActorRef> {
        cell.childrenInternal()
    }

    public func child(name: String): Option<ActorRef> {
        cell.childInternal(name)
    }

    public func stop(ref: ActorRef): Unit {
        cell.stopInternal(ref)
    }

    public func watch(ref: ActorRef): Unit {
        cell.watchInternal(ref)
    }

    public func unwatch(ref: ActorRef): Unit {
        cell.unwatchInternal(ref)
    }

    public func watchWith(ref: ActorRef, message: Message): Unit {
        cell.watchWithInternal(ref, message)
    }

    public func become(behavior: Receive, discardOld: Bool): Unit {
        cell.becomeInternal(behavior, discardOld)
    }

    public func unbecome(): Unit {
        cell.unbecomeInternal()
    }

    public func setReceiveTimeout(timeout: Duration): Unit {
        cell.setReceiveTimeoutInternal(timeout)
    }

    public func cancelReceiveTimeout(): Unit {
        cell.cancelReceiveTimeoutInternal()
    }

    public prop timers: TimerScheduler {
        get() { cell.timersImpl() }
    }

    public func scheduler(): ActorScheduler {
        cell.guardian.scheduler()
    }

    public func stash(): Unit {
        cell.stashInternal()
    }

    public func unstashAll(): Unit {
        cell.unstashAllInternal()
    }

    public func system(): ActorSystemView {
        match (cell.guardian.systemView()) {
            case Some(v) => v
            case None => throw UnsupportedContextException("system")
        }
    }

    public func log(): Logger {
        match (loggerValue) {
            case Some(l) => l
            case None =>
                let l = Logging.logger(cell.fullPath())
                loggerValue = Some(l)
                l
        }
    }

    public func lookup(path: String): Option<ActorRef> {
        cell.guardian.lookup(path)
    }
}

