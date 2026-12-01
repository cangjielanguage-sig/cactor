/*
 * CActor - 远程可靠消息放弃进死信（G1-13）
 *
 * remote 层拿不到 ActorSystem，编码失败 / 准入被拒此前只计数与限速日志。
 * 现在 SimpleRemoteManager 提供 onDropped 监听，Cluster 构造时默认接到系统死信：
 * 订阅死信后，编码失败（未注册 codec）与通道数上限拒绝的可靠消息都能在订阅里看到。
 */
package cactor_tests.unit.cluster

import std.sync.*
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_core.message.{Message, StringMessage}
import cactor_remote.*
import cactor_cluster.membership.*
import cactor_testkit.*

/** 没有注册任何 codec 的消息：编码阶段必然失败（SerializationException） */
class NoCodecMessage <: Message {
    let tag: String

    init(tag: String) {
        this.tag = tag
    }

    public func messageType(): String {
        "test.NoCodecMessage"
    }
}

/** EventRecorder.contains 是精确匹配；死信路径带动态地址，这里按子串匹配 */
func sawSubstring(rec: EventRecorder, part: String): Bool {
    for (e in rec.snapshot()) {
        if (e.contains(part)) {
            return true
        }
    }
    false
}

@Test
public class RemoteDeadLetterTest {
    /** 发送未注册 codec 的可靠消息：返回 SerializationFailed，且死信订阅能收到（经 Cluster 默认接线） */
    @TestCase
    public func encodeFailureReachableAsDeadLetter(): Unit {
        let nodes = startCluster(2, "dl-encode", FAST)
        @Expect(awaitCondition(CLUSTER_WAIT, { => allUp(nodes, 2) }), true)
        let seen = EventRecorder()
        nodes[0].kit.system.subscribeDeadLetters({ m, path => seen.record(path) })
        let target = nodes[0].remote.remoteActorOf(nodes[1].addr(), "nowhere")
        let result = nodes[0].remote.tryTellReliable(target, NoCodecMessage("x"))
        let failed = match (result) {
            case SerializationFailed(_) => true
            case _ => false
        }
        @Expect(failed, true)
        // 死信路径带上原目标（地址/actor 名）；Cluster 构造时已把 remote.onDropped 接到系统死信
        @Expect(awaitCondition(Duration.second * 5, { => sawSubstring(seen, "nowhere") }), true)
        closeAll(nodes)
    }

    /** 通道数上限拒绝的可靠消息同样进死信 */
    @TestCase
    public func channelLimitRejectionReachesDeadLetters(): Unit {
        let nodes = startCluster(2, "dl-overflow", FAST)
        @Expect(awaitCondition(CLUSTER_WAIT, { => allUp(nodes, 2) }), true)
        // 只允许一条出站可靠通道：同一对端的第二个目标会被准入拒绝
        nodes[0].remote.configure(RemotingSettings.defaults().withChannelLimits(1, 16))
        let seen = EventRecorder()
        nodes[0].kit.system.subscribeDeadLetters({ m, path => seen.record(path) })
        let first = nodes[0].remote.tryTellReliable(nodes[0].remote.remoteActorOf(nodes[1].addr(), "a"),
            StringMessage("1"))
        @Expect(first.isAccepted(), true)
        let second = nodes[0].remote.tryTellReliable(nodes[0].remote.remoteActorOf(nodes[1].addr(), "b"),
            StringMessage("2"))
        let limited = match (second) {
            case ChannelLimitReached(_) => true
            case _ => false
        }
        @Expect(limited, true)
        @Expect(awaitCondition(Duration.second * 5, { => sawSubstring(seen, "/b") }), true)
        closeAll(nodes)
    }
}
