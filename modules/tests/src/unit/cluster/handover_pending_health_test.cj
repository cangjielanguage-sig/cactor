/*
 * CActor - NoDowning 下"不可达但 Up"成员阻塞移交的可观测性（G1-2 / P1-2）
 *
 * 分片获取与单例 HandOver 都是许可式两阶段确认：必须等每个可能托管者确认已停止，单活才不依赖视图收敛（E13′）。
 * 所以不可达但仍 Up 的成员也要等；默认 NoDowning 下它不会被自动 down，移交会一直停在 pending。
 * 这里**不**验证超时强推（那会制造双活），而是验证"卡多久、在等谁、谁不可达"能被看到：
 *   1) 单例：最老成员在对方不可达时不启动实例；handOverHealth 报出 slow、未确认成员、其中的不可达成员，
 *      告警按窗口重复；运维手动 down 对方后实例启动、健康度归零；
 *   2) 分片：acquisitionHealth.unreachablePending 列出不可达的未确认成员；down 后全部分片由本节点托管。
 * 故障注入用 BlackholeTransport（双向黑洞），等待全部用 awaitCondition。
 */
package cactor_tests.unit.cluster

import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_core.actor.{Actor, ActorContext}
import cactor_core.message.{Message, MessageResult, StringMessage}
import cactor_foundation.network.{NetworkAddress, TcpTransport, BlackholeTransport}
import cactor_cluster.membership.*
import cactor_testkit.*

let PENDING_WARN_AFTER = Duration.millisecond * 300
let PENDING_SHARDS = 64

class PendingProbeActor <: Actor {
    public prop name: String { get() { "pending-probe" } }
    public prop description: String { get() { "pending-probe" } }
    public func receive(message: Message, context: ActorContext): MessageResult { MessageResult.Handled }
}

/** 两节点（NoDowning），双向黑洞后等 a 判 b 不可达；返回 (a, b) */
func unreachablePair(tag: String): (CNode, CNode) {
    let ta = BlackholeTransport(TcpTransport(NetworkAddress("127.0.0.1", 0)))
    let tb = BlackholeTransport(TcpTransport(NetworkAddress("127.0.0.1", 0)))
    let a = CNode("${tag}-a", ta)
    let b = CNode("${tag}-b", tb)
    a.join([a.addr()], FAST)
    b.join([a.addr()], FAST)
    if (!awaitCondition(CLUSTER_WAIT, { => allUp2([a, b], 2) })) {
        throw Exception("${tag}：两个节点没有全部 Up")
    }
    ta.blackhole(b.address())
    tb.blackhole(a.address())
    if (!awaitCondition(CLUSTER_WAIT, { => a.cluster.state().unreachable.contains(b.address()) })) {
        throw Exception("${tag}：a 没有判 b 不可达")
    }
    (a, b)
}

func isNoDowningStrategy(d: DowningStrategy): Bool {
    match (d) {
        case DowningStrategy.NoDowning => true
        case _ => false
    }
}

@Test
public class HandOverPendingHealthTest {
    @TestCase
    public func singletonHandOverBlockedByUnreachableMemberIsVisible(): Unit {
        let (a, b) = unreachablePair("ho-pending")
        @Expect(isNoDowningStrategy(a.cluster.downingStrategy()), true)
        // a 是最老成员，但 b 仍是 Up（不可达）：HandOver 必须等 b 确认，不能启动实例
        let sa = ClusterSingleton(a.cluster, a.kit.system, a.remote, "pending", { => PendingProbeActor() },
            ClusterSingletonSettings().withHandOverWarnAfter(PENDING_WARN_AFTER))
        @Expect(awaitCondition(CLUSTER_WAIT, { =>
            let h = sa.handOverHealth()
            h.waiting && h.slow && h.slowWarnings >= 1 && h.pendingMembers.contains(b.address()) &&
                h.unreachablePending.contains(b.address()) && h.waitedMs >= PENDING_WARN_AFTER.toMilliseconds()
        }), true)
        @Expect(sa.isRunningHere(), false)
        @Expect(sa.startCount(), 0)

        // 告警按窗口重复，长时间故障不会被一条旧 warn 淹没
        let w1 = sa.handOverHealth().slowWarnings
        @Expect(awaitCondition(CLUSTER_WAIT, { => sa.handOverHealth().slowWarnings > w1 }), true)
        @Expect(sa.isRunningHere(), false)

        // 运维据此 down 掉不可达成员：不再需要它确认，实例启动，健康度归零
        a.cluster.down(b.address())
        @Expect(awaitCondition(CLUSTER_WAIT, { => sa.isRunningHere() }), true)
        @Expect(awaitCondition(CLUSTER_WAIT, { =>
            let h = sa.handOverHealth()
            !h.waiting && !h.slow && h.pendingMembers.size == 0 && h.unreachablePending.size == 0
        }), true)
        sa.stop()
        a.close()
        b.close()
    }

    @TestCase
    public func shardAcquisitionReportsUnreachablePendingMembers(): Unit {
        let (a, b) = unreachablePair("acq-pending")
        let settings = ShardingSettings.defaults().withAcquireWarnAfter(PENDING_WARN_AFTER)
        let region = ClusterSharding(a.cluster, a.kit.system, a.remote, "pending-cart", PENDING_SHARDS,
            { _ => PendingProbeActor() }, settings)
        region.tell("warm", StringMessage("hi"))
        // b 不可达但仍 Up：本节点的分片获取一直等它，不会自己当主；健康度指出等的是不可达成员
        @Expect(awaitCondition(CLUSTER_WAIT, { =>
            let h = region.acquisitionHealth()
            h.slow > 0 && h.hosted == 0 && h.pendingMembers.contains(b.address()) &&
                h.unreachablePending.contains(b.address())
        }), true)
        @Expect(region.acquisitionHealth().toString().contains("其中不可达 ${b.address()}"), true)

        // down 后不再等 b：全部分片归本节点并托管，不可达列表清空
        a.cluster.down(b.address())
        @Expect(awaitCondition(CLUSTER_WAIT, { =>
            let h = region.acquisitionHealth()
            h.acquiring == 0 && h.hosted == PENDING_SHARDS && h.unreachablePending.size == 0 &&
                h.pendingMembers.size == 0
        }), true)
        a.close()
        b.close()
    }
}
