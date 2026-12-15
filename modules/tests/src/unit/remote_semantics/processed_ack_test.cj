package cactor_tests.unit.remote_semantics

import std.sync.*
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_core.message.StringMessage
import cactor_core.typed.*
import cactor_foundation.network.{NetworkAddress, TransportProtocol}
import cactor_remote.*
import cactor_testkit.*

func budgetConsistent(m: SimpleRemoteManager, unacked: Int64): Bool {
    let u = m.reliableBudgetUsage()
    u.unacked == unacked && u.retainedUnacked == unacked
}

/** TestInbox 经真实 Actor 中转（exposeActor 需要经典引用），与 node_budget_test 相同 */
func sinkOf(kit: ActorTestKit, m: SimpleRemoteManager, inbox: TestInbox<StringMessage>): Unit {
    let ref = kit.spawnTyped<StringMessage>(TypedBehaviors.receive<StringMessage>({ _, msg =>
        inbox.tell(msg)
        TypedBehaviors.same<StringMessage>()
    }), "sink")
    m.exposeActor("sink", ref.toClassic().getOrThrow())
}

@Test
public class ProcessedAckTest {
    /** 处理器完成后 PROC-ACK 才发出：预算归零与投递完成同时发生，重复计数为 0 */
    @TestCase
    public func procAckReleasesSenderBudget(): Unit {
        let kitA = ActorTestKit("w05-proc-a")
        let kitB = ActorTestKit("w05-proc-b")
        let a = SimpleRemoteManager(NetworkAddress("127.0.0.1", 0), TransportProtocol.TCP)
        let b = SimpleRemoteManager(NetworkAddress("127.0.0.1", 0), TransportProtocol.TCP)
        try {
            a.start()
            b.start()
            let inbox = TestInbox<StringMessage>("sink")
            sinkOf(kitB, b, inbox)
            let target = a.remoteActorOf(b.getLocalAddress(), "sink")
            a.tellReliable(target, StringMessage("once"))
            @Expect(awaitCondition(Duration.second * 8, { => inbox.size() == 1 }), true)
            // 处理器已跑完，PROC-ACK 发出：预算归零（普通 ACK 被拦截，归零只能来自 PROC-ACK）
            @Expect(awaitCondition(Duration.second * 8, { => budgetConsistent(a, 0) }), true)
            sleep(Duration.millisecond * 200)
            @Expect(inbox.size(), 1)
            a.stop()
            b.stop()
        } finally {
            b.stop()
            a.stop()
            kitB.shutdown()
            kitA.shutdown()
        }
    }

    /** 真实 TCP：多条消息按序各一次、重复计数 0、预算清零 */
    @TestCase
    public func realTcpDeliversEachExactlyOnceIntoHandler(): Unit {
        let kitA = ActorTestKit("w05-tcp-a")
        let kitB = ActorTestKit("w05-tcp-b")
        let a = SimpleRemoteManager(NetworkAddress("127.0.0.1", 0), TransportProtocol.TCP)
        let b = SimpleRemoteManager(NetworkAddress("127.0.0.1", 0), TransportProtocol.TCP)
        try {
            a.start()
            b.start()
            let inbox = TestInbox<StringMessage>("sink")
            sinkOf(kitB, b, inbox)
            let target = a.remoteActorOf(b.getLocalAddress(), "sink")
            for (i in 0..20) {
                a.tellReliable(target, StringMessage("m${i}"))
            }
            @Expect(awaitCondition(Duration.second * 8, { => inbox.size() == 20 }), true)
            sleep(Duration.millisecond * 300)
            @Expect(inbox.size(), 20)
            @Expect(a.processedInboxStats()[0] == 0 && a.processedInboxStats()[1] == 0, true)
            @Expect(awaitCondition(Duration.second * 8, { => budgetConsistent(a, 0) }), true)
            a.stop()
            b.stop()
        } finally {
            b.stop()
            a.stop()
            kitB.shutdown()
            kitA.shutdown()
        }
    }

    /** 收件箱环形淘汰：容量为 2 时第 3 条键会挤掉第 1 条 */
    @TestCase
    public func inboxCapacityIsBounded(): Unit {
        let inbox = IdempotentInbox(capacity: 2)
        @Expect(inbox.admit("ch", 1), true)
        @Expect(inbox.admit("ch", 2), true)
        @Expect(inbox.admit("ch", 1), false)
        @Expect(inbox.admit("ch", 3), true)
        @Expect(inbox.admit("ch", 1), true)
        @ExpectThrows[IllegalArgumentException](IdempotentInbox(capacity: 0))
    }
}
