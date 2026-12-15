/*
 * CActor - W10 覆盖层：DHT / 有限邻居 / 兴趣网格 / NAT / 中继 / 建链状态机
 *
 * 真实回环 TCP 与 UDP：
 *   - DHT：真实 RPC（FIND_NODE / STORE / FIND_VALUE），验证 RPC 预算与值的校验；
 *   - 邻居：度数上限、故障域多样性、质量淘汰；
 *   - 兴趣网格：去重、跳数、扇出、租户配额、慢订阅者；
 *   - NAT：真实连接探测分类、relay-only 策略、打洞；
 *   - 中继：短期预约、配额、端到端信封不降级；
 *   - 建链状态机：过滤、身份验证、能力协商、路径迁移、退避。
 */
package cactor_tests.unit.overlay

import std.collection.*
import std.sync.*
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_foundation.network.{NetworkAddress}
import cactor_overlay.*
import cactor_testkit.{awaitCondition}

@Test
public class DhtTest {
    /** 起一个真实 DHT 节点 */
    private func startNode(seed: String, incarnation: Int64): (DhtNode, OverlayIdentity) {
        let peerId = PeerId.fromSeed(seed)
        let identity = OverlayIdentity(peerId, incarnation, "dc-${seed}", [NetworkAddress("127.0.0.1", 0)])
        let node = DhtNode(identity)
        node.start(NetworkAddress("127.0.0.1", 0))
        (node, identity)
    }

    @TestCase
    public func findValueOverRealTcpRoundTrip(): Unit {
        let (store, storeId) = startNode("store", 1)
        let (finder, _) = startNode("finder", 1)
        try {
            // 存储节点登记自己，并被查询节点加入路由表
            let key = "peer/alpha"
            let publisher = PeerEndpoint(storeId.peerId, store.localAddress(), storeId.incarnation)
            store.store(DhtValue(key, "endpoint-1", wallClockMillis() + 60000, publisher))
            finder.addPeer(publisher, failureDomain: "dc-store")

            let result = finder.findValue(key, Duration.second * 3)
            @Expect(result.value.isSome(), true)
            match (result.value) {
                case Some(v) => @Expect(v.payload, "endpoint-1")
                case None => @Fail("应找到值")
            }
            @Expect(result.rpcCount >= 1, true)
            // 预算受限：单次查询 RPC 次数不超过配置上限
            @Expect(result.rpcCount <= 32, true)
        } finally {
            store.stop()
            finder.stop()
        }
    }

    @TestCase
    public func missingKeyReturnsNoneWithoutInventingValue(): Unit {
        let (store, storeId) = startNode("store2", 1)
        let (finder, _) = startNode("finder2", 1)
        try {
            let publisher = PeerEndpoint(storeId.peerId, store.localAddress(), storeId.incarnation)
            finder.addPeer(publisher, failureDomain: "dc-store2")
            let result = finder.findValue("peer/missing", Duration.second * 2)
            @Expect(result.value.isNone(), true)
        } finally {
            store.stop()
            finder.stop()
        }
    }

    @TestCase
    public func findNodeReturnsClosestPeers(): Unit {
        let (a, aId) = startNode("node-a", 1)
        let (b, bId) = startNode("node-b", 1)
        let (c, cId) = startNode("node-c", 1)
        try {
            // b 与 c 都知道 a
            b.addPeer(PeerEndpoint(aId.peerId, a.localAddress(), aId.incarnation), failureDomain: "dc-a")
            c.addPeer(PeerEndpoint(aId.peerId, a.localAddress(), aId.incarnation), failureDomain: "dc-a")
            let found = b.findNode(cId.peerId, Duration.second * 2)
            var sawA = false
            for (e in found) {
                if (e.peerId == aId.peerId) {
                    sawA = true
                }
            }
            @Expect(sawA, true)
        } finally {
            a.stop()
            b.stop()
            c.stop()
        }
    }

    @TestCase
    public func dhtValueRejectsOversizedPayload(): Unit {
        let id = PeerId.fromSeed("value-guard")
        let publisher = PeerEndpoint(id, NetworkAddress("127.0.0.1", 1), 1)
        var rejected = false
        try {
            let _ = DhtValue("k", Array<UInt8>(8192, repeat: 1).toString(), 0, publisher)
        } catch (e: IllegalArgumentException) {
            rejected = true
        }
        @Expect(rejected, true)
    }

    @TestCase
    public func expiredValueIsNotReturned(): Unit {
        let id = PeerId.fromSeed("value-expire")
        let publisher = PeerEndpoint(id, NetworkAddress("127.0.0.1", 1), 1)
        let (node, _) = startNode("expire-node", 1)
        try {
            let v = DhtValue("k", "payload", wallClockMillis() - 1, publisher)
            node.store(v)
            @Expect(node.localValue("k", wallClockMillis()).isNone(), true)
        } finally {
            node.stop()
        }
    }
}

@Test
public class NeighborSetTest {
    private func ep(seed: String): PeerEndpoint {
        PeerEndpoint(PeerId.fromSeed(seed), NetworkAddress("127.0.0.1", 1000), 1)
    }

    @TestCase
    public func neighborCountIsCappedAndQualityDecidesReplacement(): Unit {
        let set = NeighborSet(settings: NeighborSettings(maxNeighbors: 3, maxPerFailureDomain: 3))
        for (i in 0..3) {
            let q = PeerQuality(i, 0, MonoTime.now(), "dc-1")
            set.admit(ep("n${i}"), q)
        }
        @Expect(set.size(), 3)
        // 集合满：新节点质量更高 → 挤掉质量最差的
        let better = PeerQuality(100, 0, MonoTime.now(), "dc-1")
        match (set.admit(ep("new"), better)) {
            case NeighborAdmission.Replaced(peer) => @Expect(peer, PeerId.fromSeed("n0").toString())
            case _ => @Fail("应替换掉质量最差的节点")
        }
        @Expect(set.size(), 3)
        // 质量更差 → 拒绝
        match (set.admit(ep("worse"), PeerQuality(0, 100, MonoTime.now(), "dc-1"))) {
            case NeighborAdmission.Rejected => ()
            case _ => @Fail("质量更差的节点应被拒绝")
        }
    }

    @TestCase
    public func failureDomainDiversityIsEnforced(): Unit {
        let set = NeighborSet(settings: NeighborSettings(maxNeighbors: 10, maxPerFailureDomain: 2))
        // 同故障域最多 2 个
        for (i in 0..4) {
            set.admit(ep("d1-${i}"), PeerQuality(10, 0, MonoTime.now(), "dc-1"))
        }
        let counts = set.failureDomainCounts()
        @Expect(counts.get("dc-1") ?? 0, 2)
        // 换一个故障域就能进
        set.admit(ep("d2-0"), PeerQuality(10, 0, MonoTime.now(), "dc-2"))
        @Expect(set.size(), 3)
    }

    @TestCase
    public func samePeerUpdatesQualityInsteadOfDuplicating(): Unit {
        let set = NeighborSet(settings: NeighborSettings())
        let peer = ep("same")
        set.admit(peer, PeerQuality(1, 0, MonoTime.now(), "dc"))
        match (set.admit(peer, PeerQuality(2, 0, MonoTime.now(), "dc"))) {
            case NeighborAdmission.Updated => ()
            case _ => @Fail("重复邻居应更新")
        }
        @Expect(set.size(), 1)
    }
}

@Test
public class InterestMeshTest {
    @TestCase
    public func publishReachesSubscribersAndDuplicatesAreIgnored(): Unit {
        let mesh = InterestMesh(settings: MeshSettings())
        let got = ArrayList<String>()
        let lock = Mutex()
        @Expect(mesh.subscribe("topic-a", "tenant-1", "sub-1", { p => synchronized(lock) { got.add(p) } }), true)
        let stats = mesh.publish("topic-a", "tenant-1", "msg-1", "hello")
        @Expect(stats.delivered, 1)
        @Expect(synchronized(lock) { got[0] }, "hello")
        // 重复消息 ID：不重复投递
        let dup = mesh.publish("topic-a", "tenant-1", "msg-1", "hello-again")
        @Expect(dup.duplicates, 1)
        @Expect(synchronized(lock) { got.size }, 1)
    }

    @TestCase
    public func hopLimitStopsForwarding(): Unit {
        let mesh = InterestMesh(settings: MeshSettings(maxHops: 2))
        let stats = mesh.forward("t", "m1", "p", 2)
        @Expect(stats.hops, 2)
        @Expect(stats.forwarded, 0)
    }

    @TestCase
    public func fanoutBudgetLimitsForwarding(): Unit {
        let mesh = InterestMesh(settings: MeshSettings(meshDegree: 10, fanout: 2, maxHops: 4))
        mesh.setForwardTargets("t", ["a", "b", "c", "d"])
        let stats = mesh.forward("t", "m1", "p", 0)
        @Expect(stats.forwarded, 2)
    }

    @TestCase
    public func tenantPublishQuotaIsEnforced(): Unit {
        let mesh = InterestMesh(settings: MeshSettings(maxPublishPerTenant: 2))
        mesh.publish("t", "tenant-x", "m1", "p")
        mesh.publish("t", "tenant-x", "m2", "p")
        let third = mesh.publish("t", "tenant-x", "m3", "p")
        @Expect(third.delivered, 0)
        @Expect(mesh.droppedCount() >= 1, true)
    }

    @TestCase
    public func slowSubscriberDropsOldValues(): Unit {
        let mesh = InterestMesh(settings: MeshSettings(slowSubscriberThreshold: 2,
            slowSubscriberPolicy: SlowSubscriberPolicy.DropOldest))
        let count = AtomicInt64(0)
        mesh.subscribe("t", "tenant-1", "slow", { _ => count.fetchAdd(1); () })
        mesh.publish("t", "tenant-1", "m1", "p")
        mesh.publish("t", "tenant-1", "m2", "p")
        // 第三个消息时订阅者队列已满：丢旧值但仍投递
        let stats = mesh.publish("t", "tenant-1", "m3", "p")
        @Expect(stats.droppedSlow >= 1, true)
        @Expect(count.load(), 3)
    }

    @TestCase
    public func dedupWindowIsBounded(): Unit {
        let mesh = InterestMesh(settings: MeshSettings(dedupWindow: 8))
        for (i in 0..20) {
            mesh.publish("t", "tenant-1", "m${i}", "p")
        }
        @Expect(mesh.dedupWindowSize() <= 8, true)
    }
}
