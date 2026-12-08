/*
 * CActor - 集群分片再平衡（E13′ 之后的再平衡能力）
 *
 *   - 手动再平衡：`ClusterSharding.rebalanceShard(shard, target)` 把指定分片迁到目标成员，
 *     断言源节点确实不再托管、目标节点确实托管（旧用例只断言 `true`，测不出任何东西）。
 *   - 自动再平衡：领导者按各节点上报的负载（`ShardLoadReport`）把最忙节点上最重的分片
 *     迁到最空闲节点；把全部分片覆盖到同一节点制造偏斜，等待搬运自己发生。
 *
 * 两个用例都用真实回环 TCP + 真实成员协议，不用 sleep 等结果。
 */
package cactor_tests.unit.cluster

import std.sync.*
import std.time.*
import std.collection.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_core.actor.{Actor, ActorContext}
import cactor_core.message.{Message, MessageResult, StringMessage}
import cactor_foundation.network.{NetworkAddress, TransportProtocol}
import cactor_remote.*
import cactor_cluster.membership.*
import cactor_testkit.*

let RB_FAST = ClusterSettings(Duration.millisecond * 50, Duration.millisecond * 50, 8.0, Duration.millisecond * 300, None<Duration>)
let RB_WAIT = Duration.second * 15

class RbEntity <: Actor {
    let id: String
    init(id: String) { this.id = id }
    public prop name: String { get() { "rb" } }
    public prop description: String { get() { "rb" } }
    public func receive(message: Message, context: ActorContext): MessageResult { MessageResult.Handled }
}

@Test
public class ShardingRebalanceTest {
    /** 手动再平衡：源节点不再托管，目标节点托管，托管总数不变 */
    @TestCase
    public func manualRebalanceMovesShard(): Unit {
        let a = CNode("rb-a")
        let b = CNode("rb-b")
        a.join([a.addr()], RB_FAST)
        b.join([a.addr()], RB_FAST)
        @Expect(awaitCondition(RB_WAIT, { => allUp2([a, b], 2) }), true)

        // 关掉自动再平衡：本用例只测手动迁移，不能被并发的自动迁移打扰（自动那条由下一个用例覆盖）
        let manualOnly = ShardingSettings.defaults().withRebalance(RebalancePolicy.disabled())
        let ra = ClusterSharding(a.cluster, a.kit.system, a.remote, "rb", 8, { id => RbEntity(id) }, manualOnly)
        let rb = ClusterSharding(b.cluster, b.kit.system, b.remote, "rb", 8, { id => RbEntity(id) }, manualOnly)
        @Expect(awaitAllAcquired([ra, rb], 8, RB_WAIT), true)

        // 投递 200 条覆盖到多个分片；不假设哪个节点托管，只等"集群里确实有实体被创建"
        for (i in 0..200) {
            ra.tell("e-${i}", StringMessage("hi"))
        }
        @Expect(awaitCondition(RB_WAIT, { => totalLoad(ra) + totalLoad(rb) > 0 }), true)

        // 负载落在哪个节点取决于哈希分布，由观察结果决定迁移方向（源 → 目标），断言与方向无关
        let fromA = totalLoad(ra) > 0
        let src = if (fromA) { ra } else { rb }
        let dst = if (fromA) { rb } else { ra }
        let dstAddress = if (fromA) { b.address() } else { a.address() }
        let (srcBefore, _, _) = src.shardStats()
        let (dstBefore, _, _) = dst.shardStats()
        var targetShard: Int64 = -1
        for ((sh, c) in src.shardLoad()) {
            if (c > 0) {
                targetShard = sh
                break
            }
        }
        @Expect(targetShard >= 0, true)
        src.rebalanceShard(targetShard, dstAddress)

        // 真实断言：源节点少托管一个、目标节点多托管一个（能力移交走许可式两阶段）
        @Expect(awaitCondition(RB_WAIT, { =>
            let (srcAfter, _, _) = src.shardStats()
            let (dstAfter, _, _) = dst.shardStats()
            srcAfter == srcBefore - 1 && dstAfter == dstBefore + 1
        }), true)

        ra.stop()
        rb.stop()
        a.cluster.leave()
        b.cluster.leave()
    }

    /** 自动再平衡：全部分片都在 a 上形成偏斜后，领导者把最忙的分片搬到空闲的 b */
    @TestCase
    public func leaderRebalancesSkewedLoadAutomatically(): Unit {
        let a = CNode("rb2-a")
        let b = CNode("rb2-b")
        a.join([a.addr()], RB_FAST)
        b.join([a.addr()], RB_FAST)
        @Expect(awaitCondition(RB_WAIT, { => allUp2([a, b], 2) }), true)

        let ra = ClusterSharding(a.cluster, a.kit.system, a.remote, "rb2", 8, { id => RbEntity(id) })
        let rb = ClusterSharding(b.cluster, b.kit.system, b.remote, "rb2", 8, { id => RbEntity(id) })
        @Expect(awaitAllAcquired([ra, rb], 8, RB_WAIT), true)

        // 把 8 个分片全部覆盖到 a：a 托管 8 个，b 托管 0 个
        for (sh in 0..8) {
            ra.rebalanceShard(sh, a.address())
        }
        @Expect(awaitCondition(RB_WAIT, { =>
            let (hA, acq, _) = ra.shardStats()
            let (hB, _, _) = rb.shardStats()
            hA == 8 && acq == 0 && hB == 0
        }), true)

        // 制造偏斜：8 个分片都在 a，新消息创建的实体全部落在 a 上
        for (i in 0..60) {
            ra.tell("e-${i}", StringMessage("hi"))
        }

        // 不手动触发：领导者每 2s 按负载报告评估一次，冷却 3s 后自己搬第一个分片。
        // 只看"b 开始托管分片"——覆盖全部指向 a，b 不可能通过别的方式托管，
        // 所以它就是自动再平衡发生的证据；同时观察 a 的负载峰值，确认偏斜真的存在过
        // （搬运会停止 a 上的实体、负载随之下降，不能用"a 一直 >= 20"当条件）。
        // 用单元素数组记录峰值：仓颉的 lambda 不能捕获可变局部变量（var）
        let peakA = Array<Int64>(1, repeat: 0)
        let moved = awaitCondition(Duration.second * 30, { =>
            let la = totalLoad(ra)
            if (la > peakA[0]) {
                peakA[0] = la
            }
            let (hB, _, _) = rb.shardStats()
            hB >= 1
        })
        if (!moved) {
            let (ha, aa, ac) = ra.shardStats()
            let (hb, ab, bc) = rb.shardStats()
            println("DIAG aLoad=${totalLoad(ra)} peak=${peakA[0]} a=(h${ha},acq${aa},done${ac}) b=(h${hb},acq${ab},done${bc})")
        }
        // 覆盖全部指向 a，b 托管分片的唯一途径就是领导者按负载把它搬过来，
        // 所以"b 开始托管"本身就是自动再平衡发生的证据（不再额外断言 a 的负载峰值：
        // 搬运会停止 a 上的实体，峰值可能在轮询前就被搬走，断言它会让用例偶发失败）。
        @Expect(moved, true)

        ra.stop()
        rb.stop()
        a.cluster.leave()
        b.cluster.leave()
    }

    /**
     * P0-3：再平衡把分片迁到"非 rendezvous 哈希宿主"后，发给源节点的消息必须落到**目标宿主**，
     * 源节点不得为这些实体再建实例（否则归属抖动、实体双建）。
     *
     * 路由与托管判定必须同源：修复前 routeNow 只看哈希，会把已迁走的分片当成本节点拥有，
     * 在移交尚未完成时直接把实体建在源节点。修复后统一走 ownerOfShard（覆盖 → 持久化 → 哈希）。
     */
    @TestCase
    public func rebalancedShardRoutesToTargetHost(): Unit {
        let a = CNode("rb3-a")
        let b = CNode("rb3-b")
        a.join([a.addr()], RB_FAST)
        b.join([a.addr()], RB_FAST)
        @Expect(awaitCondition(RB_WAIT, { => allUp2([a, b], 2) }), true)

        let manualOnly = ShardingSettings.defaults().withRebalance(RebalancePolicy.disabled())
        let ra = ClusterSharding(a.cluster, a.kit.system, a.remote, "rb3", 8, { id => RbEntity(id) }, manualOnly)
        let rb = ClusterSharding(b.cluster, b.kit.system, b.remote, "rb3", 8, { id => RbEntity(id) }, manualOnly)
        @Expect(awaitAllAcquired([ra, rb], 8, RB_WAIT), true)

        // 探测：给每个分片各找一个实体 id，投一条探针，观察哪些分片由 a 承载
        let idForShard = HashMap<Int64, String>()
        var i: Int64 = 0
        while (idForShard.size < 8) {
            let id = "rb3-probe-${i}"
            let sh = shardOf(id, 8)
            if (!idForShard.contains(sh)) { idForShard[sh] = id }
            i += 1
        }
        for ((_, id) in idForShard) { ra.tell(id, StringMessage("probe")) }
        @Expect(awaitCondition(RB_WAIT, { =>
            var total: Int64 = 0
            for ((_, c) in ra.shardLoad()) { total += c }
            total > 0
        }), true)

        // 选一个由 a 承载（即哈希宿主 == a）的分片 S。
        // 仓颉的 lambda 不能捕获可变局部变量，故用单元素不可变数组承载。
        let shardCell = Array<Int64>(1, repeat: -1)
        for ((sh, c) in ra.shardLoad()) {
            if (c > 0) { shardCell[0] = sh; break }
        }
        let targetShard = shardCell[0]
        @Expect(targetShard >= 0, true)

        // 强制把 S 迁到 b：此后 S 的归属由覆盖表决定，不再是哈希
        ra.rebalanceShard(targetShard, b.address())
        @Expect(awaitCondition(RB_WAIT, { =>
            ra.loadedOverrideOf(targetShard) == Some(b.address()) &&
            rb.loadedOverrideOf(targetShard) == Some(b.address())
        }), true)

        // 找出映射到 S 的一批新实体 id，通过源节点 a 的 region 投递
        let freshIds = ArrayList<String>()
        var j: Int64 = 0
        while (freshIds.size < 20) {
            let id = "rb3-fresh-${j}"
            if (shardOf(id, 8) == targetShard) { freshIds.add(id) }
            j += 1
        }
        for (id in freshIds) { ra.tell(id, StringMessage("hi")) }

        // 新实体必须全部落在目标宿主 b 上，且 a 上 S 的实体数最终归零（含探针实体随移交停止）
        @Expect(awaitCondition(RB_WAIT, { =>
            (ra.shardLoad()[targetShard] ?? 0) == 0 && (rb.shardLoad()[targetShard] ?? 0) >= 20
        }), true)

        ra.stop()
        rb.stop()
        a.cluster.leave()
        b.cluster.leave()
    }
}

func totalLoad(region: ClusterSharding): Int64 {
    var total: Int64 = 0
    for ((_, c) in region.shardLoad()) {
        total += c
    }
    total
}

func allUp2(nodes: Array<CNode>, n: Int64): Bool {
    for (node in nodes) {
        if (node.cluster.isTerminated()) { return false }
        let s = node.cluster.state()
        if (!s.converged || s.upCount() != n) { return false }
    }
    true
}
