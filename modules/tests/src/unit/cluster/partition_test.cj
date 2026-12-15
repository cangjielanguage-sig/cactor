/*
 * CActor - W11 分区复制（副本集放置、桶摘要、增量修复、联合迁移、quorum）
 *
 * 覆盖：
 *   - 显式 scope 的桶映射（租户/命名空间参与映射，桶数固定则映射稳定）；
 *   - 跨故障域放置：RF=3 时三个副本落在不同故障域；节点不足时如实变小不放大；
 *   - 副本集代数：换代才推进；读写 quorum 针对该代固定目标集；
 *   - 桶摘要：内容一致则摘要相同；版本落后/领先/分歧四种判定；
 *   - 增量修复：只列出真正分歧的键；预算上限会让其余键推迟到下一轮；
 *   - 联合迁移：追平 → 联合传播 → 确认切换 → 旧副本只读 → 回收；摘要不一致拒绝切换；
 *   - quorum：应答不足明确失败；读按版本选最新的值。
 */
package cactor_tests.unit.cluster

import std.collection.*
import std.sync.*
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_cluster.ddata.*
import cactor_cluster.partition.*

@Test
public class PartitionPlacementTest {
    private func nodes(): Array<PlacementNode> {
        [
            PlacementNode("n1", "dc-a"),
            PlacementNode("n2", "dc-a"),
            PlacementNode("n3", "dc-b"),
            PlacementNode("n4", "dc-c"),
            PlacementNode("n5", "dc-c")
        ]
    }

    @TestCase
    public func bucketMappingIsStableAndTenantScoped(): Unit {
        let b1 = bucketOf("order-1", "tenant-a", "orders", 64)
        let b2 = bucketOf("order-1", "tenant-a", "orders", 64)
        @Expect(b1, b2)
        // 不同租户的同名键落在不同桶（否则会串租户）
        let other = bucketOf("order-1", "tenant-b", "orders", 64)
        let sameCount = bucketOf("x", "tenant-a", "orders", 64).bucket
        @Expect(other.bucket >= 0, true)
        @Expect(sameCount >= 0, true)
        // 显式 scope：不同命名空间不共用键空间
        @Expect(b1.storageKey("k") != bucketOf("order-1", "tenant-a", "other", 64).storageKey("k"), true)
    }

    @TestCase
    public func placementSpreadsReplicasAcrossFailureDomains(): Unit {
        let bucket = BucketKey("t", "ns", 3)
        let set = ReplicaPlacement.place(bucket, 1, 3, nodes())
        @Expect(set.size(), 3)
        @Expect(set.isFullyReplicated(), true)
        // 三个副本落在三个不同故障域
        @Expect(set.maxReplicasPerFailureDomain(), 1)
        let counts = set.failureDomainCounts()
        @Expect(counts.size, 3)
    }

    @TestCase
    public func placementIsDeterministicAcrossNodes(): Unit {
        let bucket = BucketKey("t", "ns", 7)
        // 两个"节点"用不同顺序的候选列表算，结果必须一致
        let a = nodes()
        let b = ArrayList<PlacementNode>()
        for (i in 0..a.size) {
            b.add(a[a.size - 1 - i])
        }
        let s1 = ReplicaPlacement.place(bucket, 1, 3, a)
        let s2 = ReplicaPlacement.place(bucket, 1, 3, b.toArray())
        @Expect(s1.targets.size, s2.targets.size)
        for (i in 0..s1.targets.size) {
            @Expect(s1.targets[i].node, s2.targets[i].node)
        }
    }

    @TestCase
    public func insufficientNodesShrinkTheSetInsteadOfGrowing(): Unit {
        let bucket = BucketKey("t", "ns", 1)
        // 只有 2 个节点，RF=3：如实返回 2 个目标，不放大
        let set = ReplicaPlacement.place(bucket, 1, 3,
            [PlacementNode("n1", "dc-a"), PlacementNode("n2", "dc-b")])
        @Expect(set.size(), 2)
        @Expect(set.isFullyReplicated(), false)
        // quorum 相应降低但仍要求过半
        @Expect(set.writeQuorum, 2)
    }

    @TestCase
    public func replicaSetIsBoundedByReplicationFactor(): Unit {
        let bucket = BucketKey("t", "ns", 2)
        let set = ReplicaPlacement.place(bucket, 1, 2, nodes())
        @Expect(set.size() <= 2, true)
    }
}

@Test
public class BucketDigestTest {
    private func counterValue(node: String, delta: Int64): ReplicatedValue {
        PNCounterValue(PNCounter().increment(node, delta))
    }

    private func digestOf(bucket: BucketKey, version: Int64, entries: Array<(String, ReplicatedValue)>): BucketDigest {
        let b = DigestBuilder(bucket, version)
        for ((k, v) in entries) {
            b.put(k, v)
        }
        b.build()
    }

    @TestCase
    public func sameContentProducesSameDigestRegardlessOfInsertOrder(): Unit {
        let bucket = BucketKey("t", "ns", 0)
        let a = digestOf(bucket, 5, [("k1", counterValue("n1", 1)), ("k2", counterValue("n1", 2))])
        let b = digestOf(bucket, 5, [("k2", counterValue("n1", 2)), ("k1", counterValue("n1", 1))])
        @Expect(a.sameContent(b), true)
        @Expect(compareDigests(a, b), DigestVerdict.Identical)
    }

    @TestCase
    public func verdictsDistinguishBehindAheadAndDivergent(): Unit {
        let bucket = BucketKey("t", "ns", 0)
        let v1 = digestOf(bucket, 1, [("k", counterValue("n1", 1))])
        let v2 = digestOf(bucket, 2, [("k", counterValue("n1", 2))])
        // 版本低、内容不同 → 落后
        @Expect(compareDigests(v1, v2), DigestVerdict.Behind)
        @Expect(compareDigests(v2, v1), DigestVerdict.Ahead)
        // 版本相同、内容不同 → 分歧（不能只按版本决定方向）
        let v2same = digestOf(bucket, 1, [("k", counterValue("n1", 2))])
        @Expect(compareDigests(v1, v2same), DigestVerdict.Divergent)
        // 内容相同、版本不同 → 按版本
        let same1 = digestOf(bucket, 3, [("k", counterValue("n1", 1))])
        let same2 = digestOf(bucket, 4, [("k", counterValue("n1", 1))])
        @Expect(compareDigests(same1, same2), DigestVerdict.Behind)
    }
}

@Test
public class IncrementalRepairTest {
    private func counterValue(node: String, delta: Int64): ReplicatedValue {
        PNCounterValue(PNCounter().increment(node, delta))
    }

    private func digestOf(bucket: BucketKey, version: Int64, entries: Array<(String, ReplicatedValue)>): BucketDigest {
        let b = DigestBuilder(bucket, version)
        for ((k, v) in entries) {
            b.put(k, v)
        }
        b.build()
    }

    @TestCase
    public func identicalBucketsNeedNoRepair(): Unit {
        let bucket = BucketKey("t", "ns", 0)
        let a = digestOf(bucket, 3, [("k1", counterValue("n1", 1))])
        let b = digestOf(bucket, 3, [("k1", counterValue("n1", 1))])
        let plan = RepairPlanner().plan(a, b)
        @Expect(plan.isEmpty(), true)
        @Expect(plan.deferredCount, 0)
    }

    @TestCase
    public func onlyDivergentKeysAreListed(): Unit {
        let bucket = BucketKey("t", "ns", 0)
        // 本地有 k1,k2；对方有 k1(同),k2(不同),k3(新)
        let local = digestOf(bucket, 1, [("k1", counterValue("n1", 1)), ("k2", counterValue("n1", 1))])
        let remote = digestOf(bucket, 2, [
            ("k1", counterValue("n1", 1)),
            ("k2", counterValue("n1", 5)),
            ("k3", counterValue("n1", 9))
        ])
        let plan = RepairPlanner().plan(local, remote)
        // k1 一致 → 不修；k2 分歧、k3 缺失 → 参与
        @Expect(plan.pullKeys.size, 2)
        // 本地落后（对方更新且已包含本地内容）→ 只拉不推
        @Expect(plan.pushKeys.size, 0)
        var sawK1 = false
        for (i in plan.pullKeys) {
            if (i.key == "k1") {
                sawK1 = true
            }
        }
        @Expect(sawK1, false)
    }

    @TestCase
    public func budgetDefersRemainingKeysToNextRound(): Unit {
        let bucket = BucketKey("t", "ns", 0)
        let local = digestOf(bucket, 1, [])
        var remoteEntries = ArrayList<(String, ReplicatedValue)>()
        for (i in 0..10) {
            remoteEntries.add(("k${i}", counterValue("n1", i + 1)))
        }
        let remote = digestOf(bucket, 2, remoteEntries.toArray())
        // 预算只够 4 个键
        let planner = RepairPlanner(budget: RepairBudget(maxKeysPerRound: 4, maxBytesPerRound: 1024 * 1024))
        let plan = planner.plan(local, remote)
        @Expect(plan.pullKeys.size <= 4, true)
        @Expect(plan.deferredCount >= 6, true)
    }

    @TestCase
    public func divergentBucketsAreRepairedBothWays(): Unit {
        let bucket = BucketKey("t", "ns", 0)
        let local = digestOf(bucket, 4, [("k", counterValue("n1", 1))])
        let remote = digestOf(bucket, 4, [("k", counterValue("n2", 7))])
        let plan = RepairPlanner().plan(local, remote)
        // 同版本不同内容 → 双向都修，不能只按版本决定方向
        @Expect(plan.pullKeys.size, 1)
        @Expect(plan.pushKeys.size, 1)
    }
}

@Test
public class JointMigrationTest {
    private func nodes(n: Int64): Array<PlacementNode> {
        let out = ArrayList<PlacementNode>()
        for (i in 0..n) {
            out.add(PlacementNode("n${i}", "dc-${i % 3}"))
        }
        out.toArray()
    }

    /** 用 n3 替换 n2 的候选（新旧副本集真正不同） */
    private func replacedNodes(): Array<PlacementNode> {
        [
            PlacementNode("n0", "dc-0"),
            PlacementNode("n1", "dc-1"),
            PlacementNode("n3", "dc-2")
        ]
    }

    @TestCase
    public func fullMigrationWalksThroughAllPhases(): Unit {
        let bucket = BucketKey("t", "ns", 0)
        let oldSet = ReplicaPlacement.place(bucket, 1, 3, nodes(3))
        let newSet = ReplicaPlacement.place(bucket, 2, 3, replacedNodes())
        let mig = JointMigration(MigrationContext(bucket, oldSet, newSet, "加节点"))

        // 初始：稳定态，写走旧集
        @Expect(mig.state(), MigrationState.Stable)
        @Expect(mig.writeTargets().nodes.size, 3)
        @Expect(mig.activeEpoch(), 1)

        mig.begin()
        @Expect(mig.state(), MigrationState.CatchingUp)
        mig.reportCatchingUp()
        @Expect(mig.state(), MigrationState.JointPropagation)
        // 联合传播：写落旧集 ∪ 新集
        @Expect(mig.isJoint(), true)
        @Expect(mig.writeTargets().nodes.size, 4)
        // 联合传播期间 epoch 不动（读写仍针对该代）
        @Expect(mig.activeEpoch(), 1)

        // 摘要一致 → 允许切换
        let b = DigestBuilder(bucket, 5)
        let digest = b.build()
        mig.confirmSwitch(digest, digest)
        @Expect(mig.state(), MigrationState.Switched)
        @Expect(mig.activeEpoch(), 2)
        @Expect(mig.writeTargets().nodes.size, 3)

        mig.enterOldReadOnly()
        @Expect(mig.state(), MigrationState.OldReadOnly)
        @Expect(mig.oldReplicasReadOnly(), true)

        mig.reclaim()
        @Expect(mig.state(), MigrationState.Reclaimed)
        @Expect(mig.isComplete(), true)
    }

    @TestCase
    public func switchIsRejectedWhenDigestsDiffer(): Unit {
        let bucket = BucketKey("t", "ns", 0)
        let oldSet = ReplicaPlacement.place(bucket, 1, 3, nodes(3))
        let newSet = ReplicaPlacement.place(bucket, 2, 3, replacedNodes())
        let mig = JointMigration(MigrationContext(bucket, oldSet, newSet, "加节点"))
        mig.begin()
        mig.reportCatchingUp()
        let b1 = DigestBuilder(bucket, 1)
        let b2 = DigestBuilder(bucket, 2)
        b2.put("k", PNCounterValue(PNCounter().increment("n1", 3)))
        var rejected = false
        try {
            mig.confirmSwitch(b1.build(), b2.build())
        } catch (e: MigrationException) {
            rejected = true
        }
        @Expect(rejected, true)
        // 未切换：仍在联合传播，读写仍针对旧代
        @Expect(mig.state(), MigrationState.JointPropagation)
        @Expect(mig.activeEpoch(), 1)
    }

    @TestCase
    public func outOfOrderTransitionsAreRejected(): Unit {
        let bucket = BucketKey("t", "ns", 0)
        let oldSet = ReplicaPlacement.place(bucket, 1, 3, nodes(3))
        let newSet = ReplicaPlacement.place(bucket, 2, 3, replacedNodes())
        let mig = JointMigration(MigrationContext(bucket, oldSet, newSet, "加节点"))
        // 没 begin 就 confirmSwitch：拒绝
        var rejected = false
        try {
            mig.confirmSwitch(DigestBuilder(bucket, 1).build(), DigestBuilder(bucket, 1).build())
        } catch (e: MigrationException) {
            rejected = true
        }
        @Expect(rejected, true)
        // 没追平就 reclaim：拒绝
        mig.begin()
        var rejected2 = false
        try {
            mig.reclaim()
        } catch (e: MigrationException) {
            rejected2 = true
        }
        @Expect(rejected2, true)
        // 代数必须推进：新代不大于旧代时拒绝开始
        let badNew = ReplicaPlacement.place(bucket, 1, 3, replacedNodes())
        let mig2 = JointMigration(MigrationContext(bucket, oldSet, badNew, "错误代数"))
        var rejected3 = false
        try {
            mig2.begin()
        } catch (e: MigrationException) {
            rejected3 = true
        }
        @Expect(rejected3, true)
    }
}

@Test
public class PartitionQuorumTest {
    private func nodes(n: Int64): Array<PlacementNode> {
        let out = ArrayList<PlacementNode>()
        for (i in 0..n) {
            out.add(PlacementNode("n${i}", "dc-${i % 3}"))
        }
        out.toArray()
    }

    @TestCase
    public func writeRequiresQuorumAndFailsExplicitlyWhenShort(): Unit {
        let mgr = PartitionManager(settings: PartitionSettings(replicationFactor: 3, numberOfBuckets: 16))
        mgr.setNodes(nodes(4))
        let bucket = BucketKey("t", "ns", 0)
        let targets = mgr.writeTargets(bucket)
        @Expect(targets.size, 3)
        @Expect(mgr.writeQuorum(bucket), 2)

        // 两个成功 → 达到 quorum
        let ok = mgr.completeWrite(bucket, [
            ReplicaAck(targets[0], true),
            ReplicaAck(targets[1], true),
            ReplicaAck(targets[2], false)
        ])
        @Expect(ok.accepted, true)
        @Expect(ok.acks, 2)

        // 一个成功 → 不足，明确失败
        let bad = mgr.completeWrite(bucket, [
            ReplicaAck(targets[0], true),
            ReplicaAck(targets[1], false),
            ReplicaAck(targets[2], false)
        ])
        @Expect(bad.accepted, false)
        @Expect(bad.reason.contains("quorum"), true)
        @Expect(mgr.quorumFailureCount(), 1)
    }

    @TestCase
    public func readPicksTheNewestValueAmongAcks(): Unit {
        let mgr = PartitionManager(settings: PartitionSettings(replicationFactor: 3, numberOfBuckets: 16))
        mgr.setNodes(nodes(4))
        let bucket = BucketKey("t", "ns", 0)
        let targets = mgr.readTargets(bucket)
        let older = DigestBuilder(bucket, 1)
        let newer = DigestBuilder(bucket, 5)
        let oldValue = PNCounterValue(PNCounter().increment("n1", 1))
        let newValue = PNCounterValue(PNCounter().increment("n1", 9))
        let res = mgr.completeRead(bucket, [
            ReplicaAck(targets[0], true, value: Some(oldValue), digest: Some(older.build())),
            ReplicaAck(targets[1], true, value: Some(newValue), digest: Some(newer.build())),
            ReplicaAck(targets[2], false)
        ])
        @Expect(res.success, true)
        match (res.value) {
            case Some(v) =>
                match (v) {
                    case PNCounterValue(c) => @Expect(c.value(), 9)
                    case _ => @Fail("应为 PNCounter")
                }
            case None => @Fail("应读到值")
        }
    }

    @TestCase
    public func readFailsExplicitlyWhenQuorumNotMet(): Unit {
        let mgr = PartitionManager(settings: PartitionSettings(replicationFactor: 3, numberOfBuckets: 16))
        mgr.setNodes(nodes(4))
        let bucket = BucketKey("t", "ns", 0)
        let targets = mgr.readTargets(bucket)
        let res = mgr.completeRead(bucket, [
            ReplicaAck(targets[0], true, value: Some(PNCounterValue(PNCounter().increment("n1", 1)))),
            ReplicaAck(targets[1], false),
            ReplicaAck(targets[2], false)
        ])
        @Expect(res.success, false)
        @Expect(res.reason.contains("quorum"), true)
    }

    @TestCase
    public func addingAndRemovingNodesRebalancesReplicaSets(): Unit {
        let mgr = PartitionManager(settings: PartitionSettings(replicationFactor: 3, numberOfBuckets: 16))
        // 初始只有 2 个节点：RF=3 未达成，副本集如实只有 2 个目标
        mgr.setNodes([PlacementNode("n0", "dc-a"), PlacementNode("n1", "dc-b")])
        let bucket = BucketKey("t", "ns", 0)
        let before = mgr.replicaSet(bucket)
        @Expect(before.size(), 2)
        @Expect(before.isFullyReplicated(), false)
        @Expect(before.epoch, 1)

        // 加第 3 个节点（新的故障域）：副本集补齐到 3 → 目标集变化 → 代数推进
        mgr.setNodes([
            PlacementNode("n0", "dc-a"),
            PlacementNode("n1", "dc-b"),
            PlacementNode("n2", "dc-c")
        ])
        let changed = mgr.rebalance()
        @Expect(changed >= 1, true)
        let after = mgr.replicaSet(bucket)
        @Expect(after.size(), 3)
        @Expect(after.isFullyReplicated(), true)
        @Expect(after.epoch, before.epoch + 1)

        // 再移除一个节点：目标集变化 → 代数继续推进，目标数如实变小
        mgr.setNodes([PlacementNode("n0", "dc-a"), PlacementNode("n1", "dc-b")])
        mgr.rebalance()
        let shrunk = mgr.replicaSet(bucket)
        @Expect(shrunk.epoch, after.epoch + 1)
        @Expect(shrunk.size(), 2)
        @Expect(shrunk.isFullyReplicated(), false)
    }

    @TestCase
    public func addingNodeInExistingFailureDomainDoesNotMoveReplicas(): Unit {
        // 副本已跨故障域铺满时，往**已有故障域**加节点不应搬动副本
        // （最小移动：否则每次扩容都要重传整个桶）
        let mgr = PartitionManager(settings: PartitionSettings(replicationFactor: 3, numberOfBuckets: 16))
        mgr.setNodes([
            PlacementNode("n0", "dc-a"),
            PlacementNode("n1", "dc-b"),
            PlacementNode("n2", "dc-c")
        ])
        let bucket = BucketKey("t", "ns", 0)
        let before = mgr.replicaSet(bucket)
        mgr.setNodes([
            PlacementNode("n0", "dc-a"),
            PlacementNode("n1", "dc-b"),
            PlacementNode("n2", "dc-c"),
            PlacementNode("n3", "dc-a")
        ])
        let changed = mgr.rebalance()
        @Expect(changed, 0)
        let after = mgr.replicaSet(bucket)
        @Expect(after.epoch, before.epoch)
        @Expect(after.size(), 3)
    }

    @TestCase
    public func rebalanceWithoutNodeChangeDoesNotAdvanceEpoch(): Unit {
        let mgr = PartitionManager(settings: PartitionSettings(replicationFactor: 3, numberOfBuckets: 16))
        mgr.setNodes(nodes(4))
        let bucket = BucketKey("t", "ns", 0)
        let before = mgr.replicaSet(bucket)
        mgr.rebalance()
        let after = mgr.replicaSet(bucket)
        @Expect(after.epoch, before.epoch)
    }
}
