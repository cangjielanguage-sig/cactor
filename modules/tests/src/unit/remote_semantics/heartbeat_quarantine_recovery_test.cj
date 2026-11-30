/*
 * CActor Remote - 心跳超时隔离可恢复（P1-1 / G1-1）
 *
 * 默认（heartbeatQuarantineFor = None）保持 Akka 语义：心跳误判后永久隔离，见 RemoteSecurityTest.misjudgedNodeStaysQuarantined。
 * 配置 withHeartbeatQuarantine(d) 后：
 *   - 仅由心跳超时引起的隔离在 d 之后解除，同一启动标识可以重新握手、重新通信；
 *   - 手动 quarantine（以及对端重启、可靠消息放弃、集群移除成员）引起的隔离仍然永久；
 *   - 心跳隔离期间再被永久隔离的实例不会因为期限到了而放行。
 * 等待一律用 awaitCondition；负向断言沿用本目录的"重复发送 + 计数不变"写法。
 */
package cactor_tests.unit.remote_semantics

import std.sync.*
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_core.actor.{Terminated}
import cactor_core.message.{StringMessage}
import cactor_foundation.network.{NetworkAddress}
import cactor_remote.*
import cactor_testkit.*

let HB_QUARANTINE: Duration = Duration.millisecond * 400
let HB_RECOVERABLE: RemotingSettings = FAST.withHeartbeatQuarantine(HB_QUARANTINE)

@Test
public class HeartbeatQuarantineRecoveryTest {
    @TestCase
    public func settingsValidateAndBuildersPreserveHeartbeatQuarantine(): Unit {
        @Expect(RemotingSettings.defaults().heartbeatQuarantineFor.isNone(), true)
        let s = HB_RECOVERABLE.withLimits(10, Duration.minute).withChannelLimits(3, 3).withNodeBudget(5, 5)
            .withSecureCookie("c").withPeerLimit(7).withAskLimit(9)
        @Expect(s.heartbeatQuarantineFor.getOrThrow(), HB_QUARANTINE)
        @ExpectThrows[IllegalArgumentException](FAST.withHeartbeatQuarantine(Duration.Zero))
    }

    /** 抖动（帧全丢）超过心跳容忍时间：隔离并投递 Terminated；恢复且隔离到期后同一实例重新连通 */
    @TestCase
    public func heartbeatQuarantineExpiresAndSameInstanceReconnects(): Unit {
        let kit = ActorTestKit("p1-1-recoverable")
        let a = nodeWith(SwitchableTransport(), HB_RECOVERABLE)
        let tb = SwitchableTransport()
        let b = nodeWith(tb, FAST)
        try {
            let sinkA = Collect()
            a.exposeActor("sinkA", kit.actorOf({ => sinkA }, "sinkA"))
            b.exposeActor("target", kit.actorOf({ => Silent() }, "target"))
            let probe = kit.createTestProbe()
            a.watchRemote(a.remoteActorOf(b.getLocalAddress(), "target"), probe.ref)
            b.remoteActorOf(a.getLocalAddress(), "sinkA").tell(StringMessage("before"))
            @Expect(awaitCondition(T5S, { => sinkA.snapshot().size == 1 }), true)
            tb.blackhole.store(true)
            probe.expectMsgType<Terminated>(T5S)
            @Expect(a.isQuarantined(b.getLocalAddress()), true)
            tb.blackhole.store(false)
            // 同一个 b（启动标识未变）在隔离到期后重新连通
            @Expect(awaitCondition(Duration.second * 10, { =>
                b.remoteActorOf(a.getLocalAddress(), "sinkA").tell(StringMessage("after"))
                sinkA.snapshot().size >= 2
            }), true)
            @Expect(a.isQuarantined(b.getLocalAddress()), false)
            @Expect(a.liftedQuarantineCount() >= 1, true)
            // 恢复后可以重新监视：目标停止时照常收到 Terminated
            let probe2 = kit.createTestProbe()
            b.enableRemoteWatch({ creator => kit.system.actorOf(creator, "remote-watcher") })
            let target2 = kit.actorOf({ => Silent() }, "target2")
            b.exposeActor("target2", target2)
            a.watchRemote(a.remoteActorOf(b.getLocalAddress(), "target2"), probe2.ref)
            @Expect(awaitCondition(T5S, { => a.reliableDeliveryStats().unacked == 0 }), true)
            kit.system.stop(target2)
            probe2.expectMsgType<Terminated>(T5S)
        } finally {
            a.stop()
            b.stop()
            kit.shutdown()
        }
    }

    /** 开启可恢复隔离后，手动隔离仍然永久：过了期限也连不回来 */
    @TestCase
    public func manualQuarantineStaysPermanentWhenRecoveryEnabled(): Unit {
        let kit = ActorTestKit("p1-1-manual")
        let a = nodeWith(SwitchableTransport(), HB_RECOVERABLE)
        let b = nodeWith(SwitchableTransport(), FAST)
        try {
            let sinkA = Collect()
            a.exposeActor("sinkA", kit.actorOf({ => sinkA }, "sinkA"))
            b.remoteActorOf(a.getLocalAddress(), "sinkA").tell(StringMessage("before"))
            @Expect(awaitCondition(T5S, { => sinkA.snapshot().size == 1 }), true)
            a.quarantine(b.getLocalAddress(), "手动")
            for (i in 0..10) {
                b.remoteActorOf(a.getLocalAddress(), "sinkA").tell(StringMessage("after-${i}"))
                sleep(Duration.millisecond * 100)
            }
            @Expect(sinkA.snapshot().size, 1)
            @Expect(a.isQuarantined(b.getLocalAddress()), true)
            @Expect(a.liftedQuarantineCount(), 0)
        } finally {
            a.stop()
            b.stop()
            kit.shutdown()
        }
    }

    /** 心跳隔离期间又被永久隔离（如集群移除该成员）：期限到了也不放行 */
    @TestCase
    public func permanentQuarantineOverridesHeartbeatExpiry(): Unit {
        let kit = ActorTestKit("p1-1-override")
        let a = nodeWith(SwitchableTransport(), HB_RECOVERABLE)
        let tb = SwitchableTransport()
        let b = nodeWith(tb, FAST)
        try {
            let sinkA = Collect()
            a.exposeActor("sinkA", kit.actorOf({ => sinkA }, "sinkA"))
            b.exposeActor("target", kit.actorOf({ => Silent() }, "target"))
            let probe = kit.createTestProbe()
            a.watchRemote(a.remoteActorOf(b.getLocalAddress(), "target"), probe.ref)
            b.remoteActorOf(a.getLocalAddress(), "sinkA").tell(StringMessage("before"))
            @Expect(awaitCondition(T5S, { => sinkA.snapshot().size == 1 }), true)
            tb.blackhole.store(true)
            probe.expectMsgType<Terminated>(T5S)
            a.quarantine(b.getLocalAddress(), "集群移除")
            tb.blackhole.store(false)
            for (i in 0..10) {
                b.remoteActorOf(a.getLocalAddress(), "sinkA").tell(StringMessage("after-${i}"))
                sleep(Duration.millisecond * 100)
            }
            @Expect(sinkA.snapshot().size, 1)
            @Expect(a.isQuarantined(b.getLocalAddress()), true)
            @Expect(a.liftedQuarantineCount(), 0)
        } finally {
            a.stop()
            b.stop()
            kit.shutdown()
        }
    }
}
