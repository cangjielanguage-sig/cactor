/*
 * Copyright (c) 2024. All rights reserved.
 * CActor Persistence - 持久化查询（对标 Akka Persistence Query 的 ReadJournal）
 *
 * 读侧（CQRS 的查询端、投影、审计）按持久化标识读取事件流，不经过写侧的 Actor：
 * - currentEventsByPersistenceId：当前已有的事件（有限流），序号从 1 开始，[fromSeq, toSeq] 闭区间；
 * - eventsByPersistenceId：实时流，先交付已有事件，之后按 pollInterval 轮询新事件（与 Akka 多数日志插件相同），
 *   每条事件恰好交付一次、按序号递增，返回的订阅可随时取消；
 * - currentPersistenceIds / currentEventsByType：全部持久化标识；按事件类型跨标识查询（按时间戳、标识、序号排序）。
 * - currentEventsByTag：带某个标签的事件（跨标识，按时间戳、标识、序号排序；对标 Akka eventsByTag 的有限流版本）。
 * 序号取日志记录里的序号（E8′ 起写入记录；deleteTo 之后不再等于位置），与 EventSourcedActor 的 lastSequenceNr 一致。
 */
package cactor_persistence

import std.sync.*
import std.time.*
import std.sort.*
import std.collection.*

/** 带序号的事件 */
public class EventEnvelope {
    public let persistenceId: String
    public let sequenceNr: Int64
    public let event: Event

    public init(persistenceId: String, sequenceNr: Int64, event: Event) {
        this.persistenceId = persistenceId
        this.sequenceNr = sequenceNr
        this.event = event
    }
}

/** 实时查询的订阅：cancel 后不再回调（正在进行的回调执行完为止） */
public class QuerySubscription {
    private let cancelled = AtomicBool(false)
    private let deliveredCount = AtomicInt64(0)
    private let lastSeq = AtomicInt64(0)

    init(fromSeq: Int64) {
        lastSeq.store(fromSeq - 1)
    }

    public func cancel(): Unit {
        cancelled.store(true)
    }

    public func isCancelled(): Bool {
        cancelled.load()
    }

    /** 已交付的事件数 */
    public func delivered(): Int64 {
        deliveredCount.load()
    }

    /** 最后交付的序号（可作为偏移量保存，重启后从 lastSequenceNr + 1 继续） */
    public func lastSequenceNr(): Int64 {
        lastSeq.load()
    }

    func advance(seq: Int64): Unit {
        lastSeq.store(seq)
        deliveredCount.fetchAdd(1)
    }
}

public class ReadJournal {
    private let store: EventStore
    private let pollInterval: Duration

    public init(store: EventStore) {
        this(store, Duration.millisecond * 100)
    }

    public init(store: EventStore, pollInterval: Duration) {
        if (pollInterval <= Duration.Zero) {
            throw IllegalArgumentException("轮询间隔必须为正: ${pollInterval}")
        }
        this.store = store
        this.pollInterval = pollInterval
    }

    public func currentEventsByPersistenceId(persistenceId: String, fromSeq: Int64, toSeq: Int64): Array<EventEnvelope> {
        store.replay(persistenceId, max(1, fromSeq), toSeq)
    }

    public func currentEventsByPersistenceId(persistenceId: String): Array<EventEnvelope> {
        currentEventsByPersistenceId(persistenceId, 1, Int64.Max)
    }

    /**
     * 实时事件流：在后台线程中按序回调 onEvent（同一订阅的回调不会并发），回调抛出的异常会结束订阅并交给 onError。
     */
    public func eventsByPersistenceId(persistenceId: String, fromSeq: Int64, onEvent: (EventEnvelope) -> Unit,
        onError: (Exception) -> Unit): QuerySubscription {
        let sub = QuerySubscription(max(1, fromSeq))
        let st = store
        let interval = pollInterval
        spawn {
            while (!sub.isCancelled()) {
                try {
                    for (env in st.replay(persistenceId, sub.lastSequenceNr() + 1, Int64.Max)) {
                        if (sub.isCancelled()) {
                            break
                        }
                        onEvent(env)
                        sub.advance(env.sequenceNr)
                    }
                } catch (e: Exception) {
                    sub.cancel()
                    onError(e)
                    return
                }
                sleep(interval)
            }
        }
        sub
    }

    public func eventsByPersistenceId(persistenceId: String, fromSeq: Int64, onEvent: (EventEnvelope) -> Unit): QuerySubscription {
        eventsByPersistenceId(persistenceId, fromSeq, onEvent, { _ => () })
    }

    public func currentPersistenceIds(): Array<String> {
        let ids = store.persistenceIds()
        sort(ids)
        ids
    }

    /** 全部标识中类型为 eventType 的事件，按（时间戳，标识，序号）排序 */
    public func currentEventsByType(eventType: String): Array<EventEnvelope> {
        currentEventsWhere({ e => e.getEventType() == eventType })
    }

    /** 全部标识中带标签 tag 的事件，按（时间戳，标识，序号）排序 */
    public func currentEventsByTag(tag: String): Array<EventEnvelope> {
        // P2-5：存储提供标签索引（idsForTag）时先剪枝，避免为找几个标签事件把全部标识全部日志读一遍；
        // 无索引的自定义存储仍回退为遍历全部标识，语义不变。
        let out = ArrayList<EventEnvelope>()
        match (store.idsForTag(tag)) {
            case Some(ids) =>
                for (id in ids) {
                    for (env in store.replay(id, 1, Int64.Max)) {
                        if (env.event.getTags().contains(tag)) {
                            out.add(env)
                        }
                    }
                }
            case None =>
                // 无索引：回退为遍历全部标识（语义不变，只是慢）
                for (id in store.persistenceIds()) {
                    for (env in store.replay(id, 1, Int64.Max)) {
                        if (env.event.getTags().contains(tag)) {
                            out.add(env)
                        }
                    }
                }
        }
        let arr = out.toArray()
        sort(arr, lessThan: { a: EventEnvelope, b: EventEnvelope =>
            if (a.event.getTimestamp() != b.event.getTimestamp()) {
                a.event.getTimestamp() < b.event.getTimestamp()
            } else if (a.persistenceId != b.persistenceId) {
                a.persistenceId < b.persistenceId
            } else {
                a.sequenceNr < b.sequenceNr
            }
        })
        arr
    }

    private func currentEventsWhere(pred: (Event) -> Bool): Array<EventEnvelope> {
        let out = ArrayList<EventEnvelope>()
        for (id in store.persistenceIds()) {
            for (env in store.replay(id, 1, Int64.Max)) {
                if (pred(env.event)) {
                    out.add(env)
                }
            }
        }
        let arr = out.toArray()
        sort(arr, lessThan: { a: EventEnvelope, b: EventEnvelope =>
            if (a.event.getTimestamp() != b.event.getTimestamp()) {
                a.event.getTimestamp() < b.event.getTimestamp()
            } else if (a.persistenceId != b.persistenceId) {
                a.persistenceId < b.persistenceId
            } else {
                a.sequenceNr < b.sequenceNr
            }
        })
        arr
    }
}
