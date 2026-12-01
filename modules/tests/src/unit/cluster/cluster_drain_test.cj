/*
 * CActor - 集群优雅关闭 drain 收尾（G1-7）
 *
 * 验证 installCoordinatedShutdown 在 cluster-leave 阶段按顺序收尾：
 *   1. 先离开（Leaving/Exiting），而不是直接不可达；
 *   2. 本地分片实体移交出去（localEntityCount → 0）；
 *   3. 本地单例 HandOver 停止，新最老成员接管；
 *   4. 可靠投递通道排空（未确认可靠消息 → 0）；
 * 之后成员在幸存节点上到 Removed（state().member 消失，而不只是 Down）。
 */
package cactor_tests.unit.cluster

import std.sync.*
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_core.message.{StringMessage}
import cactor_cluster.membership.*
import cactor_testkit.*

@Test
public class ClusterDrainTest {
    @TestCase
    public func gracefulLeaveDrainsShardsSingletonAndReliable(): Unit {
        // FAST_AUTODOWN：被离开的节点最终会被移除（验证 Removed），而不是停在不可达
        let nodes = startCluster(3, "drain", FAST_AUTODOWN)
        @Expect(awaitCondition(CLUSTER_WAIT, { => allUp(nodes, 3) }), true)

        let rec = EventRecorder()
        let instances = AtomicInt64(0)
        let singletons = Array<ClusterSingleton>(3, { i =>
            ClusterSingleton(nodes[i].cluster, nodes[i].kit.system, nodes[i].remote, "drain-sgl",
                { => Ledger(nodes[i].address(), rec, instances) })
        })
        let ledger = Ledgers()
        let regions = staticShardings(nodes, ledger)
        @Expect(awaitCondition(CLUSTER_WAIT, { =>
            regions[0].ownerCount() == 3 && regions[1].ownerCount() == 3 && regions[2].ownerCount() == 3
        }), true)
        // 最老成员（nodes[0]）运行单例
        @Expect(awaitCondition(CLUSTER_WAIT, { => singletons[0].isRunningHere() }), true)

        let leaving = nodes[0]
        let leaveAddr = leaving.address()
        // 向全部节点铺一批实体，确保至少有实体落在离开的节点上
        for (e in 0..120) {
            regions[0].tell("d-${e}", StringMessage("x"))
        }
        @Expect(awaitCondition(CLUSTER_WAIT, { => ledger.count() >= 120 }), true)
        @Expect(awaitCondition(CLUSTER_WAIT, { =>
            for (e in 0..120) {
                if (hasHost(ledger, "d-${e}", leaveAddr)) {
                    return true
                }
            }
            false
        }), true)

        leaving.cluster.installCoordinatedShutdown(waitForLeave: Duration.second * 15,
            shardings: [regions[0]], singletons: [singletons[0]])
        let t0 = MonoTime.now()
        leaving.kit.system.terminate()
        let elapsed = MonoTime.now() - t0
        // 有界：不会被卡住的移交 / HandOver 拖住
        @Expect(elapsed <= Duration.second * 20, true)

        // 分片：本地托管的实体已清空
        @Expect(regions[0].localEntityCount(), 0)
        // 可靠通道：排空后没有残留未确认消息
        @Expect(leaving.remote.reliableBudgetUsage().retainedUnacked, 0)
        leaving.remote.stop()

        // 成员到 Removed：幸存节点上该成员已从成员表消失（而不只是 Down/Unreachable）
        @Expect(awaitCondition(CLUSTER_WAIT, { =>
            nodes[1].cluster.state().member(leaveAddr).isNone() &&
                nodes[2].cluster.state().member(leaveAddr).isNone()
        }), true)
        @Expect(awaitCondition(CLUSTER_WAIT, { =>
            nodes[1].cluster.state().upCount() == 2 && nodes[2].cluster.state().upCount() == 2
        }), true)

        // 单例：在幸存节点上接管，离开的节点上不再运行
        @Expect(awaitCondition(CLUSTER_WAIT, { =>
            !singletons[0].isRunningHere() && (singletons[1].isRunningHere() || singletons[2].isRunningHere())
        }), true)

        // 分片：原来在离开节点上的实体由幸存节点重新接管
        for (e in 0..120) {
            regions[1].tell("d-${e}", StringMessage("y"))
        }
        @Expect(awaitCondition(CLUSTER_WAIT, { =>
            for (e in 0..120) {
                let id = "d-${e}"
                if (hasHost(ledger, id, leaveAddr) &&
                    !hasHost(ledger, id, nodes[1].address()) && !hasHost(ledger, id, nodes[2].address())) {
                    return false
                }
            }
            true
        }), true)

        closeAll([nodes[1], nodes[2]])
    }
}
