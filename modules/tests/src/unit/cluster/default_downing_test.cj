/*
 * CActor - 默认 downing（G1-11，P1-2 延续）
 *
 * - ClusterSettings.defaults() 默认 KeepMajority，稳定窗口 7 s；未配置 cluster.downing 的 fromConfig 一致；
 * - 显式 NoDowning 时启动记 WARN（经 Cluster.noDowningWarningEmitted 可观测）；
 * - 默认配置下双向断网（BlackholeTransport）后：多数派把少数派 down 掉、少数派自我停止参与，
 *   分片与单例在多数派侧完成移交。
 */
package cactor_tests.unit.cluster

import std.sync.*
import std.time.*
import std.collection.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_core.message.{StringMessage}
import cactor_foundation.config.{LayeredConfig}
import cactor_foundation.network.{NetworkAddress, TcpTransport, BlackholeTransport}
import cactor_remote.*
import cactor_cluster.membership.*
import cactor_testkit.*

/** 显式 NoDowning 的快速配置（与旧默认语义一致，供对照用例使用） */
let ND_FAST = ClusterSettings(Duration.millisecond * 50, Duration.millisecond * 50, 8.0, Duration.millisecond * 300,
    DowningStrategy.NoDowning)
/** 分区场景用默认 1 s 心跳 + 7 s 稳定窗口，等待放宽 */
let PARTITION_WAIT = Duration.second * 45

func keepMajorityWindow(d: DowningStrategy): Option<Duration> {
    match (d) {
        case KeepMajority(w) => Some(w)
        case _ => None<Duration>
    }
}

func isNoDowning(d: DowningStrategy): Bool {
    match (d) {
        case NoDowning => true
        case _ => false
    }
}

func hasHost(ledger: Ledgers, id: String, host: String): Bool {
    for (h in ledger.hostsOf(id)) {
        if (h == host) {
            return true
        }
    }
    false
}

/** 每个节点包一层黑洞传输，便于按方向切断 */
class PartitionNodes {
    let nodes: Array<CNode>
    let holes: Array<BlackholeTransport>

    init(n: Int64, name: String) {
        // 先构造到局部变量，避免在成员未全部初始化时读取 holes
        let hs = Array<BlackholeTransport>(n, { _ =>
            BlackholeTransport(TcpTransport(NetworkAddress("127.0.0.1", 0)))
        })
        holes = hs
        nodes = Array<CNode>(n, { i => CNode("${name}-${i}", hs[i]) })
    }

    func joinAll(settings: ClusterSettings): Unit {
        let seed = nodes[0].addr()
        for (n in nodes) {
            n.join([seed], settings)
        }
    }

    /** minority 号节点与其余所有节点双向断网（BlackholeTransport 只丢出站，两个方向都要黑洞） */
    func splitMinority(minority: Int64): Unit {
        for (i in 0..nodes.size) {
            for (j in 0..nodes.size) {
                if (i != j && (i == minority || j == minority)) {
                    holes[i].blackhole(nodes[j].addr())
                }
            }
        }
    }

    func close(): Unit {
        closeAll(nodes)
    }
}

@Test
public class DefaultDowningSettingsTest {
    @TestCase
    public func defaultsUseKeepMajorityWithSevenSecondWindow(): Unit {
        let d = ClusterSettings.defaults()
        @Expect(keepMajorityWindow(d.downing), Some(Duration.second * 7))
        @Expect(d.downing.stableAfter(), Some(Duration.second * 7))
        // 显式 NoDowning 行为不变：没有稳定窗口
        @Expect(DowningStrategy.NoDowning.stableAfter(), None<Duration>)
    }

    @TestCase
    public func configWithoutDowningMatchesDefault(): Unit {
        let cfg = LayeredConfig(Some("CACTOR_"), { _: String => None<String> })
        let cs = ClusterSettings.fromConfig(cfg)
        @Expect(keepMajorityWindow(cs.downing), Some(Duration.second * 7))
    }

    @TestCase
    public func explicitNoDowningStartupWarns(): Unit {
        let nodes = startCluster(1, "nodowning-warn", ND_FAST)
        @Expect(isNoDowning(nodes[0].cluster.downingStrategy()), true)
        // onStarted 在守护 Actor 线程上执行，WARN 标志随之可见
        @Expect(awaitCondition(CLUSTER_WAIT, { => nodes[0].cluster.noDowningWarningEmitted() }), true)
        closeAll(nodes)
    }

    @TestCase
    public func defaultDowningDoesNotWarn(): Unit {
        let nodes = startCluster(1, "default-nowarn", ClusterSettings.defaults())
        @Expect(awaitCondition(CLUSTER_WAIT, { => nodes[0].cluster.isUp() }), true)
        @Expect(nodes[0].cluster.noDowningWarningEmitted(), false)
        closeAll(nodes)
    }
}

@Test
public class DefaultDowningPartitionTest {
    /**
     * 3 节点、默认配置；把 n2 与 n0/n1 双向断开：
     * - 多数派（n0,n1）视图稳定 7 s 后把 n2 down 掉并移除；
     * - 少数派（n2）自行判定不存活、停止参与集群（isDownedBySbr）；
     * - 原先运行在 n2 上的分片实体与单例在多数派侧重建 / 移交。
     */
    @TestCase
    public func minorityIsDownedAndWorkMovesToMajority(): Unit {
        let pn = PartitionNodes(3, "dd-partition")
        pn.joinAll(ClusterSettings.defaults())
        let nodes = pn.nodes
        @Expect(awaitCondition(PARTITION_WAIT, { => allUp(nodes, 3) }), true)

        // 单例（共享 Ledger 计数）与静态分片（关闭按负载再平衡，只看成员变化引起的移交）
        let rec = EventRecorder()
        let instances = AtomicInt64(0)
        let singletons = Array<ClusterSingleton>(3, { i =>
            let addr = nodes[i].address()
            ClusterSingleton(nodes[i].cluster, nodes[i].kit.system, nodes[i].remote, "sgl",
                { => Ledger(addr, rec, instances) })
        })
        let ledger = Ledgers()
        let regions = staticShardings(nodes, ledger)
        @Expect(awaitCondition(PARTITION_WAIT, { =>
            regions[0].ownerCount() == 3 && regions[1].ownerCount() == 3 && regions[2].ownerCount() == 3
        }), true)
        @Expect(awaitCondition(PARTITION_WAIT, { =>
            singletons[0].isRunningHere() || singletons[1].isRunningHere() || singletons[2].isRunningHere()
        }), true)

        // 找几个分片归属 n2 的实体，先让它们确实运行在 n2 上
        let target = nodes[2].address()
        let owners = [nodes[0].address(), nodes[1].address(), nodes[2].address()]
        let ids = ArrayList<String>()
        var e = 0
        while (ids.size < 5 && e < 5000) {
            let id = "e-${e}"
            match (shardOwner(shardOf(id, 64), owners)) {
                case Some(o) => if (o == target && !ids.contains(id)) {
                    ids.add(id)
                }
                case None => ()
            }
            e++
        }
        @Expect(ids.size > 0, true)
        for (id in ids) {
            regions[0].tell(id, StringMessage("pre"))
        }
        @Expect(awaitCondition(PARTITION_WAIT, { =>
            for (id in ids) {
                if (!hasHost(ledger, id, target)) {
                    return false
                }
            }
            true
        }), true)

        // 双向断网：n2 与 n0/n1 完全隔离
        pn.splitMinority(2)

        // 多数派：n2 不再是 Up（被 down / 移除），自己仍是 2 个 Up 且收敛
        @Expect(awaitCondition(PARTITION_WAIT, { =>
            nodes[0].cluster.state().upCount() == 2 && nodes[1].cluster.state().upCount() == 2
        }), true)
        // 少数派：自我判定不存活
        @Expect(awaitCondition(PARTITION_WAIT, { => nodes[2].cluster.isDownedBySbr() }), true)

        // 单例在多数派侧运行，n2 上不再运行
        @Expect(awaitCondition(PARTITION_WAIT, { =>
            !singletons[2].isRunningHere() && (singletons[0].isRunningHere() || singletons[1].isRunningHere())
        }), true)

        // 分片移交：再次向同一批实体发消息，由多数派侧接管并重建实体
        for (id in ids) {
            regions[0].tell(id, StringMessage("post"))
        }
        @Expect(awaitCondition(PARTITION_WAIT, { =>
            for (id in ids) {
                if (!hasHost(ledger, id, nodes[0].address()) && !hasHost(ledger, id, nodes[1].address())) {
                    return false
                }
            }
            true
        }), true)

        pn.close()
    }
}
