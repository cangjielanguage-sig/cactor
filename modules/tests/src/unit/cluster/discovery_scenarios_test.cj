/*
 * CActor - W08 四个真实场景（计划 §6.2 / §13 W08 验收）
 *
 *   1. 冷启动：DiscoveryJoinCoordinator 多源候选 → 有界 TCP 探活 → 用可达种子启动真实集群并全部 Up。
 *   2. 无入口：所有候选不可达时停留 Isolated（targets 为空、不产生新域），退避时长单调增长。
 *   3. 断网重入：节点宕机后同地址新实例重启（代数/uid 变化），集群先移除旧实例再接纳新实例，
 *      之后 ddata 双向同步恢复（真实 TCP）。
 *   4. S0 兼容：配置不兼容键不一致的节点被拒绝加入（沿用 membership_compat），不成为成员。
 * 全部使用本机回环 TCP 的真实节点，不是内存桩。
 */
package cactor_tests.unit.cluster

import std.net.*
import std.time.*
import std.random.*
import std.collection.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_foundation.network.{NetworkAddress, NetworkTransport, TcpTransport}
import cactor_cluster.membership.*
import cactor_cluster.ddata.{Replicator}
import cactor_cluster.discovery.*
import cactor_testkit.*

/** W08 用的可重启端口（避开临时端口段，见 incarnation_test 的说明） */
func w08RestartablePort(): Int32 {
    let rnd = Random()
    for (_ in 0..100) {
        let port = UInt16(20000 + rnd.nextUInt64() % 9000)
        try {
            let probe = TcpServerSocket(bindAt: port)
            probe.reuseAddress = true
            probe.bind()
            probe.close()
            return Int32(port)
        } catch (_: Exception) {}
    }
    throw IllegalStateException("找不到空闲端口")
}

/** 占用后立即释放一个端口并返回：该端口此刻没有监听者（用于"不可达"候选） */
func w08DeadAddress(): String {
    let s = TcpServerSocket(bindAt: UInt16(0))
    s.reuseAddress = true
    s.bind()
    let port = Int32((s.localAddress as IPSocketAddress).getOrThrow().port)
    s.close()
    "127.0.0.1:${port}"
}

@Test
public class DiscoveryScenariosTest {
    /** 场景 1：冷启动 —— 发现→探活→用可达种子启动真实集群 */
    @TestCase
    public func coldStartJoinsViaDiscoveredSeed(): Unit {
        let nodes = Array<CNode>(3, { i => CNode("w08-cold-${i}") })
        let dead = w08DeadAddress()
        // 多源：静态种子（含一个不可达）+ 文件引导为空 → 合并后探测
        let providers: Array<DiscoveryProvider> = [
            StaticSeedProvider([nodes[0].address(), dead])
        ]
        let policy = SeedJoinPolicy(100, 2000, 3)
        let coordinator = DiscoveryJoinCoordinator(providers, policy, 4, probeTimeout: Duration.millisecond * 300)
        let decision = coordinator.decide()
        @Expect(decision.state, SeedJoinState.Connected)
        // 只有真实节点可达；不可达候选不会进入 targets
        @Expect(decision.targets.contains(nodes[0].address()), true)
        @Expect(decision.targets.contains(dead), false)
        @Expect(decision.candidateCount, 2)

        // 用发现得到的目标作为种子启动集群（真实回环 TCP）
        let seeds = Array<NetworkAddress>(decision.targets.size, { i => NetworkAddress.parse(decision.targets[i]) })
        for (n in nodes) {
            n.join(seeds, FAST)
        }
        @Expect(awaitCondition(CLUSTER_WAIT, { => allUp(nodes, 3) }), true)
        closeAll(nodes)
    }

    /** 场景 2：无入口 —— 停留 Isolated、不自行成域、退避有界 */
    @TestCase
    public func withoutEntryStaysIsolatedWithBackoff(): Unit {
        let dead1 = w08DeadAddress()
        let dead2 = w08DeadAddress()
        let providers: Array<DiscoveryProvider> = [StaticSeedProvider([dead1, dead2])]
        let policy = SeedJoinPolicy(50, 800, 9)
        let coordinator = DiscoveryJoinCoordinator(providers, policy, 4, probeTimeout: Duration.millisecond * 100)
        var lastDelay: Int64 = 0
        var grew = false
        for (_ in 0..8) {
            let d = coordinator.decide()
            // 全部不可达：Isolated，且不产生任何 join 目标（不会自己组成新域）
            @Expect(d.state, SeedJoinState.Isolated)
            @Expect(d.targets.size, 0)
            @Expect(d.candidateCount >= 2, true)
            if (d.retryDelayMillis > lastDelay) {
                grew = true
            }
            @Expect(d.retryDelayMillis <= 800 + 26, true)
            lastDelay = d.retryDelayMillis
        }
        @Expect(grew, true)
        @Expect(lastDelay >= 400, true)
        // 策略层面同样记录为 Isolated（调用方据此不启动 Cluster）
        @Expect(policy.state(), SeedJoinState.Isolated)
        @Expect(policy.attemptCount(), 8)
        // 未创建任何集群：本用例没有 CNode，自然没有新域
    }

    /** 场景 3：断网重入 —— 新实例以新代数重入，先移除旧实例，再恢复 ddata 业务**
     */
    @TestCase
    public func reconnectedIncarnationResyncsBusinessData(): Unit {
        let port = w08RestartablePort()
        let nodes = [
            CNode("w08-rejoin-0"),
            CNode("w08-rejoin-1"),
            CNode("w08-rejoin-2", TcpTransport(NetworkAddress("127.0.0.1", port)))
        ]
        for (n in nodes) {
            n.join([nodes[0].addr()], FAST_AUTODOWN)
        }
        @Expect(awaitCondition(CLUSTER_WAIT, { => allUp(nodes, 3) }), true)

        let repA = Replicator(nodes[0].kit.system, nodes[0].remote, GOSSIP)
        let victim = nodes[2]
        let va = victim.address()
        let oldUid = victim.cluster.selfUid
        let repB = Replicator(victim.kit.system, victim.remote, GOSSIP)
        repA.join(victim.addr())
        repB.join(nodes[0].addr())
        repA.incrementCounter("hits", 5)
        @Expect(awaitCondition(CLUSTER_WAIT, { => repB.counterValue("hits") == 5 }), true)

        // 宕机 + 同端口新实例（新 uid = 新代数）
        repB.stop()
        victim.crash()
        let remaining = [nodes[0], nodes[1]]
        @Expect(awaitCondition(CLUSTER_WAIT, { =>
            remaining[0].cluster.state().member(va).isNone() && remaining[1].cluster.state().member(va).isNone()
        }), true)

        let reborn = CNode("w08-rejoin-2b", TcpTransport(NetworkAddress("127.0.0.1", port)))
            .join([nodes[0].addr()], FAST_AUTODOWN)
        @Expect(reborn.cluster.selfUid != oldUid, true)
        let all = [nodes[0], nodes[1], reborn]
        @Expect(awaitCondition(CLUSTER_WAIT, { => allUp(all, 3) }), true)
        // 集群记录的是新实例（代数），不是旧 uid
        @Expect(reborn.cluster.state().member(va).getOrThrow().uid, reborn.cluster.selfUid)

        // 业务数据双向恢复：新实例写入被老成员看到，反之亦然
        let repNew = Replicator(reborn.kit.system, reborn.remote, GOSSIP)
        repNew.join(nodes[0].addr())
        repA.incrementCounter("hits", 3)
        @Expect(awaitCondition(CLUSTER_WAIT, { => repNew.counterValue("hits") == 8 }), true)
        repNew.incrementCounter("hits", 2)
        @Expect(awaitCondition(CLUSTER_WAIT, { => repA.counterValue("hits") == 10 }), true)
        // 新实例补回启动时错过的状态：重新反熵后计数一致
        @Expect(awaitCondition(CLUSTER_WAIT, { =>
            repA.counterValue("hits") == 10 && repNew.counterValue("hits") == 10
        }), true)

        repNew.stop()
        repA.stop()
        closeAll(all)
    }

    /** 场景 4（S0）：加入兼容键不一致的节点被显式拒绝，不成为成员 */
    @TestCase
    public func incompatibleConfigIsRejectedAtS0(): Unit {
        let existing = CNode("w08-compat-0")
        let other = CNode("w08-compat-1")
        let settingsA = FAST.withJoinCompatibility("app.schema", "3")
        let settingsB = FAST.withJoinCompatibility("app.schema", "4")
        existing.join([existing.addr()], settingsA)
        @Expect(awaitCondition(CLUSTER_WAIT, { => existing.cluster.isUp() }), true)
        other.join([existing.addr()], settingsB)
        @Expect(awaitCondition(CLUSTER_WAIT, { => other.cluster.joinRejection().isSome() }), true)
        @Expect(other.cluster.isUp(), false)
        @Expect(existing.cluster.state().members.size, 1)
        closeAll([existing, other])
    }
}
