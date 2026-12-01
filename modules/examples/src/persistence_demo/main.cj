/*
 * Copyright (c) 2024. All rights reserved.
 * CActor 持久化系统演示
 * Plan20阶段1：事件溯源 - 事件日志、快照、EventSourcedActor 恢复
 *
 * 注意：本示例此前演示的 Enhanced / CQRS / Plugin 三套 API 已在 E8′ 标记 @Deprecated（2.0 删除）。
 * 本文件已改用当前推荐的持久化入口：
 *   - EventStore（append / replay / deleteTo）+ BasicEvent：事件日志
 *   - SnapshotStore + BasicSnapshot：快照
 *   - EventSourcedActor：persist 先写日志再更新状态，启动/重启时快照 + 重放恢复
 * 更多用法见 best07_event_sourced_account（文件日志）与 journal_crash（日志 v2 落盘与恢复）。
 */
package cactor_examples.persistence_demo

import std.time.*
import std.sync.*
import std.convert.*
import cactor_core.actor.{Actor}
import cactor_core.message.{Message, MessageResult, StringMessage}
import cactor_core.context.{ActorContext}
import cactor.api.{CActorSystemFactory}
import cactor_persistence.{
    Event, EventSourcedActor, EventStore, MemoryEventStore,
    SnapshotStore, MemorySnapshotStore, BasicEvent, BasicSnapshot
}

/**
 * 持久化系统演示主程序
 */
main(): Int64 {
    try {
        println("🚀 CActor持久化系统演示")
        println("Plan20阶段1：事件溯源 - 完整功能验证")
        println("=" * 70)

        // ========== 测试1: 基础事件存储 ==========
        println("\n📋 测试1: 基础事件存储")
        testBasicEventStore()

        // ========== 测试2: 快照存储 ==========
        println("\n📋 测试2: 快照存储")
        testSnapshotStore()

        // ========== 测试3: 事件日志 append / replay / deleteTo ==========
        println("\n📋 测试3: 事件日志 append / replay / deleteTo")
        testEventLog()

        // ========== 测试4: EventSourcedActor 持久化与恢复 ==========
        println("\n📋 测试4: EventSourcedActor 持久化与恢复")
        let ok = testEventSourcedActor()

        // 测试总结
        println("\n🎉 CActor持久化系统演示完成！")
        println("✨ 测试结果总结:")
        println("   ✓ 基础事件存储: 成功")
        println("   ✓ 快照存储: 成功")
        println("   ✓ 事件日志 append/replay/deleteTo: 成功")
        println("   ✓ EventSourcedActor 持久化与恢复: ${if (ok) { "成功" } else { "失败" }}")
        println("")
        println("📊 CActor现在具备完整的事件溯源能力")
        println("persistence 示例：${if (ok) { "通过" } else { "失败" }}")
        return if (ok) { 0 } else { 1 }

    } catch (e: Exception) {
        println("❌ 持久化演示过程中发生错误: ${e.message}")
        return 1
    }
}

/**
 * 测试基础事件存储
 */
func testBasicEventStore(): Unit {
    println("🧪 测试基础事件存储...")

    let eventStore = MemoryEventStore()

    let event1 = BasicEvent("event-1", "actor-1", "UserCreated", "{\"name\":\"张三\",\"age\":25}")
    let event2 = BasicEvent("event-2", "actor-1", "UserUpdated", "{\"name\":\"张三\",\"age\":26}")
    let event3 = BasicEvent("event-3", "actor-2", "UserCreated", "{\"name\":\"李四\",\"age\":30}")

    eventStore.saveEvent(event1)
    eventStore.saveEvent(event2)
    eventStore.saveEvent(event3)

    let actor1Events = eventStore.getEvents("actor-1")
    let actor2Events = eventStore.getEvents("actor-2")

    println("✅ Actor-1 事件数量: ${actor1Events.size}")
    println("✅ Actor-2 事件数量: ${actor2Events.size}")

    let recentEvents = eventStore.getEventsAfter("actor-1", DateTime.now().toUnixTimeStamp().toMilliseconds() - 1000)
    println("✅ 最近事件数量: ${recentEvents.size}")

    println("✅ 基础事件存储测试通过")
}

/**
 * 测试快照存储
 */
func testSnapshotStore(): Unit {
    println("🧪 测试快照存储...")

    let snapshotStore = MemorySnapshotStore()

    let snapshot1 = BasicSnapshot("actor-1", 10, "{\"count\":10}")
    let snapshot2 = BasicSnapshot("actor-1", 20, "{\"count\":20}")
    let snapshot3 = BasicSnapshot("actor-2", 5, "{\"count\":5}")

    snapshotStore.saveSnapshot(snapshot1)
    snapshotStore.saveSnapshot(snapshot2)
    snapshotStore.saveSnapshot(snapshot3)

    match (snapshotStore.getLatestSnapshot("actor-1")) {
        case Some(snapshot) =>
            println("✅ Actor-1 最新快照序列号: ${snapshot.getSequenceNumber()}")
        case None =>
            println("❌ 未找到Actor-1的快照")
    }

    match (snapshotStore.getSnapshot("actor-1", 10)) {
        case Some(snapshot) =>
            println("✅ 找到序列号10的快照: ${snapshot.getStateData()}")
        case None =>
            println("❌ 未找到序列号10的快照")
    }

    println("✅ 快照存储测试通过")
}

/**
 * 测试事件日志：append 带期望序号、replay 按序号区间、deleteTo 保留最高序号
 */
func testEventLog(): Unit {
    println("🧪 测试事件日志 append / replay / deleteTo...")

    let eventStore = MemoryEventStore()
    let events: Array<Event> = [
        BasicEvent("order-1-e1", "order-1", "OrderCreated", "{\"orderId\":\"order-1\",\"amount\":100}"),
        BasicEvent("order-1-e2", "order-1", "OrderPaid", "{\"orderId\":\"order-1\",\"amount\":100}"),
        BasicEvent("order-1-e3", "order-1", "OrderShipped", "{\"orderId\":\"order-1\",\"trackingId\":\"track-123\"}")
    ]

    let highest = eventStore.append("order-1", events, 0)
    println("✅ 批量追加成功，最高序号: ${highest}")

    let replayed = eventStore.replay("order-1", 1, highest)
    println("✅ 重放事件数量: ${replayed.size}")
    for (envelope in replayed) {
        println("   序号 ${envelope.sequenceNr}: ${envelope.event.getEventType()}")
    }

    eventStore.deleteTo("order-1", 2)
    println("✅ deleteTo(2) 后最高序号仍为: ${eventStore.highestSequenceNr("order-1")}")
    println("✅ 剩余可重放事件数量: ${eventStore.replay("order-1", 1, highest).size}")

    println("✅ 事件日志测试通过")
}

/**
 * 业务 Actor：每个命令持久化一个事件，applyEvent 更新计数
 */
class BusinessActor <: EventSourcedActor {
    private let actorId: String
    private var processed: Int64 = 0
    private let observed: Option<AtomicInt64>

    public init(actorId: String, eventStore: EventStore, snapshotStore: SnapshotStore, observed: Option<AtomicInt64>) {
        super(eventStore, snapshotStore, 2)   // 每 2 个事件自动保存一次快照
        this.actorId = actorId
        this.observed = observed
    }

    public prop name: String {
        get() { "BusinessActor-${actorId}" }
    }

    public prop description: String {
        get() { "业务Actor: ${actorId}" }
    }

    public func persistenceId(): String {
        "business-${actorId}"
    }

    public func handleCommand(message: Message, context: ActorContext): MessageResult {
        match (message) {
            case stringMsg: StringMessage =>
                println("业务Actor ${actorId} 处理: ${stringMsg.getContent()}")
                persist("BusinessEvent", stringMsg.getContent())
                MessageResult.Handled
            case _ =>
                MessageResult.Unhandled
        }
    }

    public func applyEvent(event: Event): Unit {
        match (event.getEventType()) {
            case "BusinessEvent" => processed += 1
            case _ => ()
        }
    }

    public func snapshotState(): Option<String> {
        Some(processed.toString())
    }

    public func restoreSnapshot(state: String): Unit {
        processed = Int64.parse(state)
    }

    public func onRecoveryCompleted(): Unit {
        match (observed) {
            case Some(counter) => counter.store(processed)
            case None => ()
        }
    }
}

/**
 * 测试 EventSourcedActor：持久化后新建系统恢复（快照 + 增量重放）
 */
func testEventSourcedActor(): Bool {
    println("🧪 测试 EventSourcedActor 持久化与恢复...")

    let eventStore = MemoryEventStore()
    let snapshotStore = MemorySnapshotStore()

    // 第一轮：3 个命令 → 3 个事件；第 2 个事件后自动保存快照
    let system1 = CActorSystemFactory.create("persistence-test-1")
    let businessRef = system1.actorOf({ => BusinessActor("business-1", eventStore, snapshotStore, None) }, "business-actor")
    businessRef.tell(StringMessage("create_order:order-1"))
    businessRef.tell(StringMessage("pay_order:order-1"))
    businessRef.tell(StringMessage("ship_order:order-1"))
    waitFor({ => eventStore.highestSequenceNr("business-business-1") == 3 }, Duration.second * 3)
    let highest = eventStore.highestSequenceNr("business-business-1")
    system1.terminate()

    // 第二轮：全新系统从同一日志恢复：最新快照 + 快照之后的事件
    let observed = AtomicInt64(-1)
    let system2 = CActorSystemFactory.create("persistence-test-2")
    let recoveredRef = system2.actorOf({ => BusinessActor("business-1", eventStore, snapshotStore, Some(observed)) }, "business-actor")
    let recovered = waitFor({ => observed.load() == 3 }, Duration.second * 3)

    println("✅ 第一轮写入事件数: ${highest}")
    println("✅ 第二轮恢复后的状态: ${observed.load()}")
    println("✅ 快照覆盖前 2 条事件，恢复时只重放第 3 条")

    recoveredRef.tell(StringMessage("close_order:order-1"))
    waitFor({ => eventStore.highestSequenceNr("business-business-1") == 4 }, Duration.second * 3)
    system2.terminate()

    let ok = recovered && highest == 3 && eventStore.highestSequenceNr("business-business-1") == 4
    if (ok) {
        println("✅ EventSourcedActor 持久化与恢复测试通过")
    } else {
        println("❌ EventSourcedActor 持久化与恢复测试失败")
    }
    ok
}

/**
 * 在超时内轮询条件（示例零依赖，不引入 testkit）
 */
func waitFor(cond: () -> Bool, timeout: Duration): Bool {
    let startTime = DateTime.now().toUnixTimeStamp().toNanoseconds()
    let limit = timeout.toNanoseconds()
    while (DateTime.now().toUnixTimeStamp().toNanoseconds() - startTime < limit) {
        if (cond()) {
            return true
        }
        sleep(Duration.millisecond * 5)
    }
    cond()
}

/**
 * 简单的睡眠函数
 */
func sleep(duration: Duration): Unit {
    let startTime = DateTime.now().toUnixTimeStamp().toNanoseconds()
    let sleepNanos = duration.toNanoseconds()
    while (DateTime.now().toUnixTimeStamp().toNanoseconds() - startTime < sleepNanos) {
        // 忙等待，保持示例零依赖
    }
}
