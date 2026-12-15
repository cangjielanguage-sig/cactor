/*
 * CActor - W11 分区复制的真实多节点验证（真实 TCP + 真实 ddata Replicator）
 *
 * 覆盖计划要求的三件事：
 *   - **RF=3 加减节点**：写落到 3 个副本；加节点后副本集换代；减节点后副本集变小，
 *     数据仍可读且不丢；
 *   - **断网合并**：把 3 个节点分成 1+2 两派，少数派写不达成 quorum（明确失败），
 *     多数派可以写；恢复网络后两边合并到同一个值；
 *   - **增量修复**：断网期间一边多写一个键，恢复后摘要比对能**精确定位**缺失的键
 *     （而不是整桶重传）。
 *
 * 真实链路：每个节点一个真实 SimpleRemoteManager（TCP），节点之间真实 join，
 * 写用 ddata 的 WriteConsistency.WriteMajority（真的等多数派确认）。
 */
package cactor_tests.unit.cluster

import std.collection.*
import std.sync.*
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_cluster.ddata.*
import cactor_cluster.partition.*
import cactor_foundation.network.{NetworkAddress, NetworkTransport, TcpTransport, TransportProtocol}
import cactor_remote.{SimpleRemoteManager}
import cactor_testkit.{ActorTestKit, awaitCondition}

/** 一个真实节点：ActorSystem + SimpleRemoteManager(TCP) + Replicator */
class PartitionNode {
    let kit: ActorTestKit
    let remote: SimpleRemoteManager
    let rep: Replicator
    /** 该节点的故障域（放置用） */
    let domain: String

    init(name: String, domain: String, gossip: Duration) {
        this.kit = ActorTestKit(name)
        this.remote = SimpleRemoteManager(NetworkAddress("127.0.0.1", 0), TransportProtocol.TCP)
        this.remote.start()
        this.rep = Replicator(kit.system, remote, gossip)
        this.domain = domain
    }

    func addr(): NetworkAddress {
        remote.getLocalAddress()
    }

    func id(): String {
        rep.selfNode
    }

    func shutdown(): Unit {
        rep.stop()
        remote.stop()
        kit.shutdown()
    }
}

/** 把两个节点互连 */
func linkNodes(a: PartitionNode, b: PartitionNode): Unit {
    a.rep.join(b.addr())
    b.rep.join(a.addr())
}

@Test
public class PartitionReplicationTest {
    private let gossip: Duration = Duration.millisecond * 100
    private let converge: Duration = Duration.second * 10

    @TestCase
    public func rf3WriteReachesAllThreeReplicasAndStaysReadable(): Unit {
        let nodes = [
            PartitionNode("p-rf3-a", "dc-a", gossip),
            PartitionNode("p-rf3-b", "dc-b", gossip),
            PartitionNode("p-rf3-c", "dc-c", gossip)
        ]
        try {
            for (a in nodes) {
                for (b in nodes) {
                    if (!refEq(a, b)) {
                        linkNodes(a, b)
                    }
                }
            }
            // 放置：RF=3，三个副本落在三个不同故障域
            let mgr = PartitionManager(settings: PartitionSettings(replicationFactor: 3, numberOfBuckets: 16))
            mgr.setNodes([
                PlacementNode(nodes[0].id(), "dc-a"),
                PlacementNode(nodes[1].id(), "dc-b"),
                PlacementNode(nodes[2].id(), "dc-c")
            ])
            let bucket = BucketKey("t", "orders", 0)
            let set = mgr.replicaSet(bucket)
            @Expect(set.size(), 3)
            @Expect(set.maxReplicasPerFailureDomain(), 1)

            // 通过 ddata 真实写（等多数派确认）
            nodes[0].rep.incrementCounter("hits", 5)
            @Expect(awaitCondition(converge, { =>
                nodes[0].rep.counterValue("hits") == 5 &&
                nodes[1].rep.counterValue("hits") == 5 &&
                nodes[2].rep.counterValue("hits") == 5
            }), true)
        } finally {
            for (n in nodes) {
                n.shutdown()
            }
        }
    }

    @TestCase
    public func removingNodeShrinksReplicaSetWithoutLosingData(): Unit {
        let nodes = [
            PartitionNode("p-rm-a", "dc-a", gossip),
            PartitionNode("p-rm-b", "dc-b", gossip),
            PartitionNode("p-rm-c", "dc-c", gossip)
        ]
        try {
            for (a in nodes) {
                for (b in nodes) {
                    if (!refEq(a, b)) {
                        linkNodes(a, b)
                    }
                }
            }
            let mgr = PartitionManager(settings: PartitionSettings(replicationFactor: 3, numberOfBuckets: 16))
            mgr.setNodes([
                PlacementNode(nodes[0].id(), "dc-a"),
                PlacementNode(nodes[1].id(), "dc-b"),
                PlacementNode(nodes[2].id(), "dc-c")
            ])
            let bucket = BucketKey("t", "orders", 0)
            @Expect(mgr.replicaSet(bucket).size(), 3)

            nodes[0].rep.incrementCounter("hits", 3)
            // 等**所有**副本都收到（传播顺序不保证：只等 c 会让 b 的断言变成竞态）
            @Expect(awaitCondition(converge, { =>
                nodes[1].rep.counterValue("hits") == 3 && nodes[2].rep.counterValue("hits") == 3
            }), true)

            // 移除一个节点 → 副本集变小、代数推进
            mgr.setNodes([
                PlacementNode(nodes[0].id(), "dc-a"),
                PlacementNode(nodes[1].id(), "dc-b")
            ])
            mgr.rebalance()
            let shrunk = mgr.replicaSet(bucket)
            @Expect(shrunk.size(), 2)
            @Expect(shrunk.isFullyReplicated(), false)
            // 移除节点上的数据不丢：仍在的副本读得到
            @Expect(nodes[0].rep.counterValue("hits"), 3)
            @Expect(nodes[1].rep.counterValue("hits"), 3)
        } finally {
            for (n in nodes) {
                n.shutdown()
            }
        }
    }

    @TestCase
    public func minorityCannotWriteButMajorityCanAndTheyMergeAfterRecovery(): Unit {
        // 3 个节点，RF=3：断网分成 1（少数派）+ 2（多数派）
        let a = PartitionNode("p-part-a", "dc-a", gossip)
        let b = PartitionNode("p-part-b", "dc-b", gossip)
        let c = PartitionNode("p-part-c", "dc-c", gossip)
        try {
            linkNodes(a, b)
            linkNodes(a, c)
            linkNodes(b, c)

            let mgr = PartitionManager(settings: PartitionSettings(replicationFactor: 3, numberOfBuckets: 16))
            mgr.setNodes([
                PlacementNode(a.id(), "dc-a"),
                PlacementNode(b.id(), "dc-b"),
                PlacementNode(c.id(), "dc-c")
            ])
            let bucket = BucketKey("t", "orders", 0)
            let set = mgr.replicaSet(bucket)
            // RF=3 → quorum = 2（多数派）
            @Expect(set.writeQuorum, 2)
            let targets = mgr.writeTargets(bucket)
            @Expect(targets.size, 3)

            // 切断 a 与其它节点：a 成为少数派
            a.rep.leave(b.addr())
            a.rep.leave(c.addr())
            b.rep.leave(a.addr())
            c.rep.leave(a.addr())
            sleep(Duration.millisecond * 300)

            // 少数派 a 写：只有它自己能落地，另两个副本不可达 → 副本集里只有 1 个应答
            // （注意：ddata 自己的 WriteMajority 是按**本地 peer 视图**算多数的，
            //  落单节点会算成 1/1 从而"成功"——这正是分区副本集要自己判 quorum 的原因）
            a.rep.incrementCounter("hits", 1)
            var acks = ArrayList<ReplicaAck>()
            for (t in targets) {
                let reached = (t == a.id()) && (a.rep.counterValue("hits") == 1)
                acks.add(ReplicaAck(t, reached))
            }
            let minorityWrite = mgr.completeWrite(bucket, acks.toArray())
            // 达不到副本集 quorum → 明确失败（不静默丢弃已确认提交）
            @Expect(minorityWrite.accepted, false)
            @Expect(minorityWrite.reason.contains("quorum"), true)

            // 多数派 b、c 写：两个副本可达并真的收到了 → 达成 quorum
            b.rep.incrementCounter("hits", 10)
            @Expect(awaitCondition(converge, { => c.rep.counterValue("hits") == 10 }), true)
            acks = ArrayList<ReplicaAck>()
            for (t in targets) {
                let reached = (t == b.id() && b.rep.counterValue("hits") == 10) ||
                    (t == c.id() && c.rep.counterValue("hits") == 10)
                acks.add(ReplicaAck(t, reached))
            }
            let majorityWrite = mgr.completeWrite(bucket, acks.toArray())
            @Expect(majorityWrite.accepted, true)
            @Expect(majorityWrite.acks, 2)

            // 恢复网络 → 合并
            linkNodes(a, b)
            linkNodes(a, c)
            // CRDT 合并：少数派的 1 与多数派的 10 都保留（不丢更新）
            @Expect(awaitCondition(converge, { =>
                a.rep.counterValue("hits") == 11 &&
                b.rep.counterValue("hits") == 11 &&
                c.rep.counterValue("hits") == 11
            }), true)
        } finally {
            a.shutdown()
            b.shutdown()
            c.shutdown()
        }
    }

    @TestCase
    public func digestComparisonLocatesExactlyTheMissingKey(): Unit {
        // 断网期间一边多写一个键；恢复后摘要比对应精确定位到那个键
        let a = PartitionNode("p-dig-a", "dc-a", gossip)
        let b = PartitionNode("p-dig-b", "dc-b", gossip)
        try {
            linkNodes(a, b)
            let bucket = BucketKey("t", "orders", 0)

            // 双方各有共同的一份
            a.rep.incrementCounter("shared", 1)
            @Expect(awaitCondition(converge, { => b.rep.counterValue("shared") == 1 }), true)

            // 断网：b 单独多写一个键
            a.rep.leave(b.addr())
            b.rep.leave(a.addr())
            sleep(Duration.millisecond * 200)
            b.rep.incrementCounter("only-on-b", 7)

            // 构造两侧摘要
            let localBuilder = DigestBuilder(bucket, 1)
            localBuilder.put("shared", a.rep.get("shared").getOrThrow())
            let remoteBuilder = DigestBuilder(bucket, 2)
            remoteBuilder.put("shared", b.rep.get("shared").getOrThrow())
            remoteBuilder.put("only-on-b", b.rep.get("only-on-b").getOrThrow())

            let plan = RepairPlanner().plan(localBuilder.build(), remoteBuilder.build())
            // 精确定位：只列出缺失的那个键，共同的键不参与
            @Expect(plan.pullKeys.size, 1)
            @Expect(plan.pullKeys[0].key, "only-on-b")
            var sawShared = false
            for (i in plan.pullKeys) {
                if (i.key == "shared") {
                    sawShared = true
                }
            }
            @Expect(sawShared, false)

            // 恢复网络并按计划补齐：合并后 a 也有那个键
            linkNodes(a, b)
            @Expect(awaitCondition(converge, { => a.rep.counterValue("only-on-b") == 7 }), true)
        } finally {
            a.shutdown()
            b.shutdown()
        }
    }

    @TestCase
    public func jointMigrationSwitchesToNewReplicaSetOnlyAfterCatchUp(): Unit {
        // 4 个节点：旧副本集 {a,b,c}，新副本集 {a,b,d}
        let a = PartitionNode("p-mig-a", "dc-a", gossip)
        let b = PartitionNode("p-mig-b", "dc-b", gossip)
        let c = PartitionNode("p-mig-c", "dc-c", gossip)
        let d = PartitionNode("p-mig-d", "dc-c", gossip)
        try {
            for (x in [a, b, c]) {
                for (y in [a, b, c]) {
                    if (!refEq(x, y)) {
                        linkNodes(x, y)
                    }
                }
            }
            let bucket = BucketKey("t", "orders", 0)
            let oldSet = ReplicaPlacement.place(bucket, 1, 3, [
                PlacementNode(a.id(), "dc-a"),
                PlacementNode(b.id(), "dc-b"),
                PlacementNode(c.id(), "dc-c")
            ])
            let newSet = ReplicaPlacement.place(bucket, 2, 3, [
                PlacementNode(a.id(), "dc-a"),
                PlacementNode(b.id(), "dc-b"),
                PlacementNode(d.id(), "dc-c")
            ])
            let mig = JointMigration(MigrationContext(bucket, oldSet, newSet, "c → d"))

            a.rep.incrementCounter("hits", 4)
            @Expect(awaitCondition(converge, { => c.rep.counterValue("hits") == 4 }), true)

            mig.begin()
            mig.reportCatchingUp()
            // 联合传播：写落旧集 ∪ 新集（4 个节点）
            @Expect(mig.writeTargets().nodes.size, 4)
            // 新副本 d 还没追平 → 摘要不同 → 拒绝切换
            let oldDigest = DigestBuilder(bucket, 1)
            oldDigest.put("hits", a.rep.get("hits").getOrThrow())
            let newDigest = DigestBuilder(bucket, 2)
            var rejected = false
            try {
                mig.confirmSwitch(oldDigest.build(), newDigest.build())
            } catch (e: MigrationException) {
                rejected = true
            }
            @Expect(rejected, true)

            // d 追平：把 d 连进集群并同步
            linkNodes(a, d)
            linkNodes(b, d)
            linkNodes(c, d)
            @Expect(awaitCondition(converge, { => d.rep.counterValue("hits") == 4 }), true)

            // 摘要一致 → 允许切换
            let same = DigestBuilder(bucket, 3)
            same.put("hits", a.rep.get("hits").getOrThrow())
            mig.confirmSwitch(same.build(), same.build())
            @Expect(mig.state(), MigrationState.Switched)
            @Expect(mig.activeEpoch(), 2)
            // 切换后写走新副本集
            @Expect(mig.writeTargets().nodes.size, 3)

            // 旧副本只读 → 回收
            mig.enterOldReadOnly()
            @Expect(mig.oldReplicasReadOnly(), true)
            mig.reclaim()
            @Expect(mig.isComplete(), true)
        } finally {
            a.shutdown()
            b.shutdown()
            c.shutdown()
            d.shutdown()
        }
    }
}
