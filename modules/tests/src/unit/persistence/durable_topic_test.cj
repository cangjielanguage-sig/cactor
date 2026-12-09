/*
 * CActor - 差距 4.8：持久化主题（Durable Subscriber）
 *
 * 覆盖：
 *   - 订阅者离线期间发布的消息，重连后按序重放；
 *   - 游标落 DurableStateStore：新主题实例（同一存储）继续从断点续读；
 *   - 在线实时投递与历史互补，不重不漏；
 *   - retention 只保留最近 N 条；
 *   - handler 抛异常时不推进游标，重连重放（至少一次）；
 *   - 同名订阅者重复订阅明确失败。
 */
package cactor_tests.unit.persistence

import std.sync.*
import std.collection.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_persistence.*

@Test
public class DurableTopicTest {
    @TestCase
    public func offlineSubscriberReplaysInOrder(): Unit {
        let store = MemoryDurableStateStore()
        let offsets = MemoryDurableStateStore()
        let topic = DurableTopic("orders", store)
        for (i in 1..6) {
            topic.publish("evt-${i}")
        }
        @Expect(topic.highestSequenceNr(), 5)

        let got = ArrayList<String>()
        let sub = topic.subscribe("audit", offsets, { seq, payload => got.add("${seq}:${payload}") })
        @Expect(got.size, 5)
        @Expect(got[0], "1:evt-1")
        @Expect(got[4], "5:evt-5")

        // 在线实时
        topic.publish("evt-6")
        @Expect(got.size, 6)
        @Expect(got[5], "6:evt-6")
        sub.unsubscribe()

        // 离线期间的消息：重连后补齐
        topic.publish("evt-7")
        topic.publish("evt-8")
        let resumed = ArrayList<String>()
        let sub2 = topic.subscribe("audit", offsets, { seq, payload => resumed.add("${seq}:${payload}") })
        @Expect(String.join(resumed.toArray(), delimiter: ","), "7:evt-7,8:evt-8")
        @Expect(topic.offsetOf("audit", offsets), 8)
        sub2.unsubscribe()
    }

    @TestCase
    public func cursorSurvivesNewTopicInstance(): Unit {
        let store = MemoryDurableStateStore()
        let offsets = MemoryDurableStateStore()
        let first = DurableTopic("payments", store)
        first.publish("p1")
        first.publish("p2")
        let seen = ArrayList<String>()
        first.subscribe("risk", offsets, { _, payload => seen.add(payload) }).unsubscribe()
        first.publish("p3")

        // 重开同一存储：游标仍是 2，续读 p3
        let reopened = DurableTopic("payments", store)
        let resumed = ArrayList<String>()
        let sub = reopened.subscribe("risk", offsets, { _, payload => resumed.add(payload) })
        @Expect(String.join(resumed.toArray(), delimiter: ","), "p3")
        reopened.publish("p4")
        @Expect(String.join(resumed.toArray(), delimiter: ","), "p3,p4")
        sub.unsubscribe()
    }

    @TestCase
    public func handlerFailureDoesNotAdvanceCursor(): Unit {
        let store = MemoryDurableStateStore()
        let offsets = MemoryDurableStateStore()
        let topic = DurableTopic("billing", store)
        topic.publish("b1")
        topic.publish("b2")
        let fail = AtomicBool(true)
        let seen = ArrayList<String>()
        let sub = topic.subscribe("worker", offsets, { seq, payload =>
            if (fail.load() && seq == 2) {
                throw IllegalStateException("下游暂时失败")
            }
            seen.add(payload)
        })
        // 回放中第 2 条失败：停止在该条之前
        @Expect(String.join(seen.toArray(), delimiter: ","), "b1")
        @Expect(topic.offsetOf("worker", offsets), 1)
        sub.unsubscribe()

        // 故障恢复后重连：从 b2 继续
        fail.store(false)
        let resumed = ArrayList<String>()
        let sub2 = topic.subscribe("worker", offsets, { _, payload => resumed.add(payload) })
        @Expect(String.join(resumed.toArray(), delimiter: ","), "b2")
        @Expect(topic.offsetOf("worker", offsets), 2)
        sub2.unsubscribe()
    }

    @TestCase
    public func retentionKeepsOnlyRecentMessages(): Unit {
        let store = MemoryDurableStateStore()
        let topic = DurableTopic("logs", store, retention: 3)
        for (i in 1..6) {
            topic.publish("l${i}")
        }
        let kept = topic.history(1)
        @Expect(kept.size, 3)
        @Expect(kept[0][0], 3)
        @Expect(kept[2][0], 5)
        @Expect(kept[2][1], "l5")
        let offsets = MemoryDurableStateStore()
        let first = topic.subscribe("dup", offsets, { _, _ => () })
        @ExpectThrows[IllegalStateException](topic.subscribe("dup", offsets, { _, _ => () }))
        first.unsubscribe()
    }

    /**
     * P2-7：handler 内 publish 到同一主题。仓颉的 synchronized 可重入，不会死锁；游标只增不减，
     * 重入投递推进到 2 后外层补写 1 不会把它回退。
     */
    @TestCase
    public func handlerPublishingToSameTopicDoesNotDeadlockOrRegressCursor(): Unit {
        let store = MemoryDurableStateStore()
        let offsets = MemoryDurableStateStore()
        let topic = DurableTopic("feedback", store)
        let got = ArrayList<String>()
        let sub = topic.subscribe("s", offsets, { seq, payload =>
            got.add("${seq}:${payload}")
            if (payload == "seed") {
                topic.publish("derived")
            }
        })
        topic.publish("seed")
        @Expect(String.join(got.toArray(), delimiter: ","), "1:seed,2:derived")
        // 游标停在最大值 2，而不是被外层补写的 1 回退
        @Expect(topic.offsetOf("s", offsets), 2)
        sub.unsubscribe()
    }

    /** P2-7：handler 在投递迭代中退订其它订阅者，不应触发并发修改 */
    @TestCase
    public func handlerUnsubscribingDuringPublishDoesNotCorruptIteration(): Unit {
        let store = MemoryDurableStateStore()
        let offsetsA = MemoryDurableStateStore()
        let offsetsB = MemoryDurableStateStore()
        let topic = DurableTopic("unsub-mid", store)
        let subB = topic.subscribe("b", offsetsB, { _, _ => () })
        let got = ArrayList<String>()
        let subA = topic.subscribe("a", offsetsA, { _, payload =>
            got.add(payload)
            subB.unsubscribe()
        })
        topic.publish("x")
        @Expect(got.size, 1)
        @Expect(got[0], "x")
        @Expect(subB.isActive(), false)
        subA.unsubscribe()
    }

    /** P2-7：同一幂等键重复发布只产生一条消息，返回首次序号，不重复投递 */
    @TestCase
    public func idempotencyKeyDedupesPublish(): Unit {
        let store = MemoryDurableStateStore()
        let offsets = MemoryDurableStateStore()
        let topic = DurableTopic("orders", store)
        let got = ArrayList<String>()
        let sub = topic.subscribe("s", offsets, { seq, payload => got.add("${seq}:${payload}") })
        let first = topic.publish("order-1", idempotencyKey: "k1")
        @Expect(first, 1)
        // 同键重放：返回首次序号，不新增消息、不再投递
        let again = topic.publish("order-1", idempotencyKey: "k1")
        @Expect(again, 1)
        @Expect(topic.highestSequenceNr(), 1)
        @Expect(got.size, 1)
        @Expect(topic.idempotentSeq("k1"), Some(1))
        // 不同键正常新增
        let second = topic.publish("order-2", idempotencyKey: "k2")
        @Expect(second, 2)
        @Expect(got.size, 2)
        // 不带键的发布不参与去重
        @Expect(topic.publish("order-3"), 3)
        // 删除幂等键后，同键视为新消息
        @Expect(topic.deleteIdempotencyKey("k1"), true)
        @Expect(topic.idempotentSeq("k1"), None<Int64>)
        @Expect(topic.publish("order-1-again", idempotencyKey: "k1"), 4)
        sub.unsubscribe()
    }

    /** P2-7：幂等映射持久化——新主题实例（同一存储）仍认得已发布的键 */
    @TestCase
    public func idempotencySurvivesTopicReopen(): Unit {
        let store = MemoryDurableStateStore()
        let topic = DurableTopic("persist-idem", store)
        @Expect(topic.publish("a", idempotencyKey: "req-42"), 1)
        // 新实例指向同一存储：同键重放仍返回 1，不产生新消息
        let reopened = DurableTopic("persist-idem", store)
        @Expect(reopened.publish("a", idempotencyKey: "req-42"), 1)
        @Expect(reopened.highestSequenceNr(), 1)
        @Expect(reopened.idempotentSeq("req-42"), Some(1))
    }
}
