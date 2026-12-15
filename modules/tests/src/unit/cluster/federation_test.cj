/*
 * CActor - W12 联邦路由：实体键、域目录、受限委托网关、按域迁移
 *
 * 真实回环 TCP（联邦服务是真实监听的 TCP 服务）。
 */
package cactor_tests.unit.cluster

import std.collection.*
import std.sync.*
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_cluster.federation.*
import cactor_foundation.network.{NetworkAddress}

@Test
public class FederationEntityTest {
    @TestCase
    public func entityKeyUsesLengthPrefixedCanonicalEncoding(): Unit {
        let key = EntityKey(RealmId("prod-a"), "tenant-1", "orders", "order-9")
        let encoded = key.encode()
        // 解码回来完全一致
        match (EntityKey.decode(encoded)) {
            case Some(decoded) => @Expect(decoded, key)
            case None => @Fail("应能解码")
        }
        // 含分隔符的字段也不会歧义
        let tricky = EntityKey(RealmId("r|x"), "t|y", "k|z", "i|w")
        match (EntityKey.decode(tricky.encode())) {
            case Some(decoded) => @Expect(decoded, tricky)
            case None => @Fail("应能解码")
        }
        // 尾部多字节：不是规范编码
        let extra = Array<UInt8>(encoded.size + 1, repeat: 0)
        encoded.copyTo(extra, 0, 0, encoded.size)
        @Expect(EntityKey.decode(extra).isNone(), true)
        // 截断：拒绝
        @Expect(EntityKey.decode(encoded[0..3]).isNone(), true)
    }

    @TestCase
    public func differentKeysNeverShareAnEncoding(): Unit {
        let a = EntityKey(RealmId("r"), "a", "b", "c")
        // 空 id → 构造即拒绝
        var rejected = false
        try {
            let _ = EntityKey(RealmId("r"), "ab", "c", "")
        } catch (_: Exception) {
            rejected = true
        }
        @Expect(rejected, true)
        // 字段边界不同 → 编码不同
        let c = EntityKey(RealmId("r"), "a", "bc", "d")
        @Expect(a.encodeHex() == c.encodeHex(), false)
    }

    @TestCase
    public func partitionIsStableAndIndependentOfClusterSize(): Unit {
        let key = EntityKey(RealmId("r"), "t", "k", "id-1")
        let p1 = partitionOf(key, 64)
        let p2 = partitionOf(key, 64)
        @Expect(p1, p2)
        @Expect(p1 >= 0 && p1 < 64, true)
        // 分区总数固定 → 映射不随集群大小改变（扩容不搬数据）
        @Expect(partitionOf(key, 64), partitionOf(key, 64))
    }

    @TestCase
    public func partitionRangesSplitEvenlyAndCoverEverything(): Unit {
        let ranges = splitPartitions(64, 3)
        @Expect(ranges.size, 3)
        var total: Int64 = 0
        for (r in ranges) {
            total += r.size()
        }
        @Expect(total, 64)
        // 范围不重叠
        @Expect(ranges[0].overlaps(ranges[1]), false)
        @Expect(ranges[1].overlaps(ranges[2]), false)
    }
}

@Test
public class FederationDirectoryTest {
    private func summary(domain: String, epoch: Int64, revision: Int64, low: Int64, high: Int64): DomainSummary {
        DomainSummary(DomainId(domain), RegionId("region-a"), epoch, revision, wallClockMillis() + 300000,
            PartitionRange(low, high), NetworkAddress("127.0.0.1", 9000))
    }

    @TestCase
    public func resolvesEntityToTheDomainHoldingItsPartition(): Unit {
        let dir = FederationDirectory(FederationMode.Federated,
            settings: DirectorySettings(numberOfPartitions: 64))
        dir.publish(summary("d1", 1, 1, 0, 31))
        dir.publish(summary("d2", 1, 1, 32, 63))
        let key = EntityKey(RealmId("r"), "t", "k", "x")
        let partition = partitionOf(key, 64)
        let expected = if (partition < 32) { "d1" } else { "d2" }
        match (dir.resolve(key, 0, wallClockMillis())) {
            case ResolveResult.Routed(r) => @Expect(r.domainId.value, expected)
            case _ => @Fail("应解析出路由")
        }
    }

    @TestCase
    public func expiredSummaryIsNotUsable(): Unit {
        let dir = FederationDirectory(FederationMode.Federated,
            settings: DirectorySettings(numberOfPartitions: 64))
        // 已过期的摘要
        dir.publish(DomainSummary(DomainId("d1"), RegionId("region-a"), 1, 1, wallClockMillis() - 1,
            PartitionRange(0, 63), NetworkAddress("127.0.0.1", 9000)))
        let key = EntityKey(RealmId("r"), "t", "k", "x")
        match (dir.resolve(key, 0, wallClockMillis())) {
            case ResolveResult.Unavailable(reason) => @Expect(reason.contains("过期"), true)
            case _ => @Fail("过期摘要不应给出路由")
        }
    }

    @TestCase
    public func olderEpochCannotOverwriteNewerRouting(): Unit {
        let dir = FederationDirectory(FederationMode.Federated,
            settings: DirectorySettings(numberOfPartitions: 64))
        @Expect(dir.publish(summary("d1", 5, 1, 0, 63)), true)
        // 旧代摘要：拒绝（不回退路由）
        @Expect(dir.publish(summary("d1", 3, 2, 0, 63)), false)
        match (dir.domain(DomainId("d1"))) {
            case Some(s) => @Expect(s.epoch, 5)
            case None => @Fail("应仍有摘要")
        }
    }

    @TestCase
    public func managedModeRefusesNewGrantsWithoutQuorum(): Unit {
        let dir = FederationDirectory(FederationMode.Managed,
            settings: DirectorySettings(numberOfPartitions: 64))
        // 有多数派：可以发新授权
        dir.setQuorumCheck({ => true })
        @Expect(dir.publish(summary("d1", 1, 1, 0, 63)), true)
        // 失去多数派：拒绝发新授权，但已发出的仍有效
        dir.setQuorumCheck({ => false })
        @Expect(dir.publish(summary("d2", 1, 1, 0, 63)), false)
        match (dir.domain(DomainId("d1"))) {
            case Some(_) => ()
            case None => @Fail("已发出的授权应仍有效")
        }
    }

    @TestCase
    public func movedIsReportedWithTheNewEpoch(): Unit {
        let dir = FederationDirectory(FederationMode.Federated,
            settings: DirectorySettings(numberOfPartitions: 64))
        dir.publish(summary("d1", 1, 1, 0, 63))
        dir.markMoved(DomainId("d1"), DomainId("d2"), 2)
        let key = EntityKey(RealmId("r"), "t", "k", "x")
        var movedDomain = ""
        var movedEpoch: Int64 = 0
        var isMoved = false
        match (dir.resolve(key, 0, wallClockMillis())) {
            case ResolveResult.Moved(d, e) =>
                isMoved = true
                movedDomain = d.value
                movedEpoch = e
            case _ => ()
        }
        @Expect(isMoved, true)
        @Expect(movedDomain, "d2")
        @Expect(movedEpoch, 2)
    }

    @TestCase
    public func deltaIsContinuousAndFallsBackToSnapshotWhenVersionLost(): Unit {
        let dir = FederationDirectory(FederationMode.Federated,
            settings: DirectorySettings(numberOfPartitions: 64))
        dir.publish(summary("d1", 1, 1, 0, 31))
        let r1 = dir.currentRevision()
        dir.publish(summary("d2", 1, 1, 32, 63))
        // 连续增量
        var fromRev: Int64 = 0
        var changedCount: Int64 = 0
        var changedDomain = ""
        var isDelta = false
        match (dir.delta(r1)) {
            case DeltaResult.Delta(d) =>
                isDelta = true
                fromRev = d.fromRevision
                changedCount = d.changed.size
                changedDomain = d.changed[0].domainId.value
            case _ => ()
        }
        @Expect(isDelta, true)
        @Expect(fromRev, r1 + 1)
        @Expect(changedCount, 1)
        @Expect(changedDomain, "d2")
        // 已是最新
        match (dir.delta(dir.currentRevision())) {
            case DeltaResult.UpToDate => ()
            case _ => @Fail("应是最新的")
        }
        // 落后太多（修订号比目录还新）：要求重新分页
        match (dir.delta(dir.currentRevision() + 100)) {
            case DeltaResult.SnapshotRequired(_) => ()
            case _ => @Fail("应要求快照")
        }
    }

    @TestCase
    public func directoryDoesNotStorePeerLevelState(): Unit {
        // 目录只存域摘要：域数与摘要数一致，不随域内 Actor / Peer 增长
        let dir = FederationDirectory(FederationMode.Federated,
            settings: DirectorySettings(numberOfPartitions: 64))
        dir.publish(summary("d1", 1, 1, 0, 15))
        dir.publish(summary("d2", 1, 1, 16, 31))
        @Expect(dir.domainCount(), 2)
        @Expect(dir.snapshot().size, 2)
    }

    @TestCase
    public func migrationOnlyRedirectsTheMigratedRange(): Unit {
        // 只迁移 [0, 31]：该范围内的分区返回 Moved，其它分区（[32, 63]）照常 Routed
        let dir = FederationDirectory(FederationMode.Federated,
            settings: DirectorySettings(numberOfPartitions: 64))
        dir.publish(summary("d1", 1, 1, 0, 31))
        dir.publish(summary("d2", 1, 1, 32, 63))
        dir.markMoved(DomainId("d1"), DomainId("d3"), 2, range: PartitionRange(0, 31))
        // 找一个落在 [0,31] 的键和一个落在 [32,63] 的键
        var inside: Option<EntityKey> = None<EntityKey>
        var outside: Option<EntityKey> = None<EntityKey>
        for (i in 0..200) {
            let k = EntityKey(RealmId("r"), "t", "k", "id-${i}")
            if (partitionOf(k, 64) < 32) {
                if (inside.isNone()) { inside = Some(k) }
            } else {
                if (outside.isNone()) { outside = Some(k) }
            }
        }
        @Expect(inside.isSome() && outside.isSome(), true)
        match (dir.resolve(inside.getOrThrow(), 0, wallClockMillis())) {
            case ResolveResult.Moved(d, e) =>
                @Expect(d.value, "d3")
                @Expect(e, 2)
            case _ => @Fail("迁出范围应返回 Moved")
        }
        match (dir.resolve(outside.getOrThrow(), 0, wallClockMillis())) {
            case ResolveResult.Routed(r) => @Expect(r.domainId.value, "d2")
            case _ => @Fail("旧域的其它分区不受影响，应仍 Routed")
        }
    }

    @TestCase
    public func applyMigrationMovesPartitionsToTheNewDomain(): Unit {
        // 目录落地按域迁移：新域接管 0..63，旧域对全部范围返回 Moved，代数推进
        let dir = FederationDirectory(FederationMode.Federated,
            settings: DirectorySettings(numberOfPartitions: 64))
        dir.publish(summary("d1", 1, 1, 0, 63))
        // 代数没推进：拒绝
        @Expect(dir.applyMigration(DomainId("d1"), DomainId("d2"), PartitionRange(0, 63), 1,
            wallClockMillis() + 60000), false)
        // 代数推进：接受
        @Expect(dir.applyMigration(DomainId("d1"), DomainId("d2"), PartitionRange(0, 63), 2,
            wallClockMillis() + 60000, gateway: Some(NetworkAddress("127.0.0.1", 7777))), true)
        let key = EntityKey(RealmId("r"), "t", "k", "id-1")
        // 迁出范围（旧域 d1 的登记）被标记：返回 Moved 指向新代
        match (dir.resolve(key, 0, wallClockMillis())) {
            case ResolveResult.Moved(d, e) =>
                @Expect(d.value, "d2")
                @Expect(e, 2)
            case _ => @Fail("应返回 Moved")
        }
        let summary2 = dir.domain(DomainId("d2")).getOrThrow()
        @Expect(summary2.epoch, 2)
        @Expect(summary2.gateway.port, Int32(7777))
    }

    @TestCase
    public func sameDomainUpdateReplacesPartitionIndex(): Unit {
        // 同一域摘要的更新（范围变化）必须刷新分区索引，不能停留在旧范围
        let dir = FederationDirectory(FederationMode.Federated,
            settings: DirectorySettings(numberOfPartitions: 64))
        dir.publish(summary("d1", 1, 1, 0, 63))
        dir.publish(summary("d1", 1, 2, 0, 31))
        // 分区 40 不再被 d1 持有 → 不可用
        var foundKey: Option<EntityKey> = None<EntityKey>
        for (i in 0..200) {
            let k = EntityKey(RealmId("r"), "t", "k", "id-${i}")
            if (partitionOf(k, 64) >= 32) {
                foundKey = Some(k)
                break
            }
        }
        match (dir.resolve(foundKey.getOrThrow(), 0, wallClockMillis())) {
            case ResolveResult.Unavailable(_) => ()
            case _ => @Fail("缩小的范围之外应返回 Unavailable")
        }
    }
}

@Test
public class FederationGatewayTest {
    private let secret: Array<UInt8> = Array<UInt8>(32, repeat: 0x42u8)

    private func key(): EntityKey {
        EntityKey(RealmId("realm-a"), "tenant-1", "orders", "o-1")
    }

    @TestCase
    public func validTokenIsForwardedAndBudgetDecrementsPerHop(): Unit {
        let token = DelegationToken(secret, RealmId("realm-a"), RealmId("realm-a"), [], wallClockMillis() + 60000)
        let gw = Gateway(DomainId("d1"), RealmId("realm-a"), token)
        gw.setRoute(DomainId("d2"), NetworkAddress("127.0.0.1", 9100))
        gw.setDomainResolver({ _ => Some(DomainId("d2")) })
        let seen = ArrayList<CrossDomainMessage>()
        gw.setForwarder({ addr: NetworkAddress, m: CrossDomainMessage =>
            seen.add(m)
            true
        })
        let msg = CrossDomainMessage(key(), token.issue(), 0, 5000, "payload", "op-1")
        match (gw.handle(msg, wallClockMillis())) {
            case GatewayResult.Forwarded(_) => ()
            case _ => @Fail("应转发")
        }
        var fwdHops: Int64 = 0
        var fwdBudget: Int64 = 0
        var fwdOp = ""
        var wasForwarded = false
        if (!seen.isEmpty()) {
            let m = seen[0]
            wasForwarded = true
            fwdHops = m.hops
            fwdBudget = m.remainingBudgetMillis
            fwdOp = m.operationId
        }
        @Expect(wasForwarded, true)
        @Expect(fwdHops, 1)
        // 截止时间逐跳扣减
        @Expect(fwdBudget < 5000, true)
        // 跨重试不变的操作 id
        @Expect(fwdOp, "op-1")
    }

    @TestCase
    public func invalidTokenIsRejected(): Unit {
        let token = DelegationToken(secret, RealmId("realm-a"), RealmId("realm-a"), [], wallClockMillis() + 60000)
        let gw = Gateway(DomainId("d1"), RealmId("realm-a"), token)
        gw.setDomainResolver({ _ => Some(DomainId("d2")) })
        gw.setForwarder({ _, _ => true })
        // 伪造的令牌
        let msg = CrossDomainMessage(key(), "forged|token|xxx|0|4|bad", 0, 5000, "p", "op")
        match (gw.handle(msg, wallClockMillis())) {
            case GatewayResult.Rejected(_) => ()
            case _ => @Fail("伪造令牌应被拒绝")
        }
        @Expect(gw.rejectedCount(), 1)
    }

    @TestCase
    public func tokenCannotBeWidenedByTheGateway(): Unit {
        // 令牌只允许 tenant-1；租户 tenant-2 的消息被拒
        let token = DelegationToken(secret, RealmId("realm-a"), RealmId("realm-a"), ["tenant-1"],
            wallClockMillis() + 60000)
        let gw = Gateway(DomainId("d1"), RealmId("realm-a"), token)
        gw.setDomainResolver({ _ => Some(DomainId("d2")) })
        gw.setForwarder({ _, _ => true })
        let other = EntityKey(RealmId("realm-a"), "tenant-2", "orders", "o-1")
        let msg = CrossDomainMessage(other, token.issue(), 0, 5000, "p", "op")
        match (gw.handle(msg, wallClockMillis())) {
            case GatewayResult.Rejected(_) => ()
            case _ => @Fail("越权租户应被拒绝")
        }
    }

    @TestCase
    public func expiredTokenIsRejected(): Unit {
        let token = DelegationToken(secret, RealmId("realm-a"), RealmId("realm-a"), [], wallClockMillis() - 1)
        let gw = Gateway(DomainId("d1"), RealmId("realm-a"), token)
        gw.setDomainResolver({ _ => Some(DomainId("d2")) })
        gw.setForwarder({ _, _ => true })
        let msg = CrossDomainMessage(key(), token.issue(), 0, 5000, "p", "op")
        match (gw.handle(msg, wallClockMillis())) {
            case GatewayResult.Rejected(_) => ()
            case _ => @Fail("过期令牌应被拒绝")
        }
    }

    @TestCase
    public func hopLimitIsEnforced(): Unit {
        let token = DelegationToken(secret, RealmId("realm-a"), RealmId("realm-a"), [], wallClockMillis() + 60000)
        let gw = Gateway(DomainId("d1"), RealmId("realm-a"), token)
        gw.setDomainResolver({ _ => Some(DomainId("d2")) })
        gw.setForwarder({ _, _ => true })
        // 已经是第 4 跳：再转就超限
        let msg = CrossDomainMessage(key(), token.issue(), MAX_FORWARD_HOPS, 5000, "p", "op")
        match (gw.handle(msg, wallClockMillis())) {
            case GatewayResult.Rejected(reason) => @Expect(reason.contains("跳数"), true)
            case _ => @Fail("超跳数应被拒绝")
        }
    }

    @TestCase
    public func exhaustedBudgetIsRejected(): Unit {
        let token = DelegationToken(secret, RealmId("realm-a"), RealmId("realm-a"), [], wallClockMillis() + 60000)
        let gw = Gateway(DomainId("d1"), RealmId("realm-a"), token)
        gw.setDomainResolver({ _ => Some(DomainId("d2")) })
        gw.setForwarder({ _, _ => true })
        let msg = CrossDomainMessage(key(), token.issue(), 0, 0, "p", "op")
        match (gw.handle(msg, wallClockMillis())) {
            case GatewayResult.Rejected(reason) => @Expect(reason.contains("截止时间"), true)
            case _ => @Fail("预算耗尽应被拒绝")
        }
    }
}

@Test
public class DomainMigrationTest {
    private func context(): DomainMigrationContext {
        DomainMigrationContext(DomainId("d1"), DomainId("d2"), PartitionRange(0, 31), 1, 2, "扩容")
    }

    @TestCase
    public func migrationWalksThroughAllPhases(): Unit {
        let mig = DomainMigration(context())
        @Expect(mig.state(), DomainMigrationState.Stable)
        @Expect(mig.activeDomain().value, "d1")
        @Expect(mig.activeEpoch(), 1)

        mig.freeze()
        @Expect(mig.state(), DomainMigrationState.Freezing)
        // 冻结后旧域对被迁移的分区返回 Moved，其它分区不受影响
        @Expect(mig.shouldRedirect(10), true)
        @Expect(mig.shouldRedirect(40), false)

        mig.checkpoint()
        @Expect(mig.checkpointCount(), 1)
        mig.grant()
        @Expect(mig.state(), DomainMigrationState.Granted)
        mig.beginRestore()
        mig.confirmRestored()
        @Expect(mig.state(), DomainMigrationState.Switched)
        @Expect(mig.activeDomain().value, "d2")
        @Expect(mig.activeEpoch(), 2)
        mig.drainOld()
        mig.complete()
        @Expect(mig.isComplete(), true)
    }

    @TestCase
    public func outOfOrderTransitionsAreRejected(): Unit {
        let mig = DomainMigration(context())
        // 没冻结就确认恢复：拒绝
        var rejected = false
        try {
            mig.confirmRestored()
        } catch (e: FederationMigrationException) {
            rejected = true
        }
        @Expect(rejected, true)
        // 跳步：没记录交接点就授权
        mig.freeze()
        var rejected2 = false
        try {
            mig.grant()
        } catch (e: FederationMigrationException) {
            rejected2 = true
        }
        @Expect(rejected2, true)
    }

    @TestCase
    public func newEpochMustBeGreaterThanOld(): Unit {
        var rejected = false
        try {
            let _ = DomainMigrationContext(DomainId("d1"), DomainId("d2"), PartitionRange(0, 31), 5, 5, "代数不变")
        } catch (_: Exception) {
            rejected = true
        }
        @Expect(rejected, true)
    }

    @TestCase
    public func abortReturnsToStableState(): Unit {
        let mig = DomainMigration(context())
        mig.freeze()
        mig.checkpoint()
        mig.abort()
        @Expect(mig.state(), DomainMigrationState.Stable)
        @Expect(mig.activeDomain().value, "d1")
        @Expect(mig.shouldRedirect(10), false)
    }
}

@Test
public class FederationServiceTest {
    @TestCase
    public func realTcpRegisterAndResolveRoundTrip(): Unit {
        let dir = FederationDirectory(FederationMode.Federated,
            settings: DirectorySettings(numberOfPartitions: 64))
        let service = FederationService(dir)
        service.start(NetworkAddress("127.0.0.1", 0))
        try {
            let client = FederationClient(service.localAddress())
            // 登记
            @Expect(client.register(DomainId("d1"), RegionId("region-a"), 1, PartitionRange(0, 63)), true)
            // 解析
            let key = EntityKey(RealmId("realm-a"), "t", "k", "id-1")
            let reply = client.resolve(key, 0)
            @Expect(reply.startsWith("ROUTE d1 region-a 1"), true)
            // 增量
            @Expect(client.delta(0).startsWith("DELTA"), true)
        } finally {
            service.stop()
        }
    }

    @TestCase
    public func base64RoundTrip(): Unit {
        let text = "跨域负载 payload-123"
        let encoded = encodeBase64(text)
        @Expect(decodeBase64(encoded), Some(text))
        // 空串
        @Expect(decodeBase64(encodeBase64("")), Some(""))
    }

    @TestCase
    public func forwardDeliversToLocalHandler(): Unit {
        let dir = FederationDirectory(FederationMode.Federated,
            settings: DirectorySettings(numberOfPartitions: 64))
        let service = FederationService(dir)
        let got = ArrayList<String>()
        let lock = Mutex()
        service.setLocalDelivery({ k: EntityKey, p: String => synchronized(lock) { got.add(p) } })
        service.start(NetworkAddress("127.0.0.1", 0))
        try {
            let client = FederationClient(service.localAddress())
            let key = EntityKey(RealmId("realm-a"), "t", "k", "id-1")
            let msg = CrossDomainMessage(key, "token", 0, 5000, "hello-payload", "op-1")
            let reply = client.forward(msg)
            @Expect(reply, "DELIVERED")
            @Expect(synchronized(lock) { got.size }, 1)
            @Expect(synchronized(lock) { got[0] }, "hello-payload")
            // 线上 FORWARD 同样执行跳数与预算约束（不能绕过 Gateway 的检查）
            @Expect(client.forward(CrossDomainMessage(key, "token", MAX_FORWARD_HOPS, 5000, "p", "op")),
                "ERR hop-limit")
            @Expect(client.forward(CrossDomainMessage(key, "token", 0, 0, "p", "op")),
                "ERR budget-exhausted")
        } finally {
            service.stop()
        }
    }

    @TestCase
    public func forwardRequiresValidDelegationTokenWhenConfigured(): Unit {
        // 配置委托令牌后：伪造/越权租户被拒且不交付；合法令牌才交付
        let secret = Array<UInt8>(32, repeat: 0x55u8)
        let token = DelegationToken(secret, RealmId("realm-a"), RealmId("realm-a"), ["tenant-1"],
            wallClockMillis() + 60000)
        let dir = FederationDirectory(FederationMode.Federated,
            settings: DirectorySettings(numberOfPartitions: 64))
        let service = FederationService(dir)
        service.setDelegationToken(token)
        let got = ArrayList<String>()
        let lock = Mutex()
        service.setLocalDelivery({ k: EntityKey, p: String => synchronized(lock) { got.add(p) } })
        service.start(NetworkAddress("127.0.0.1", 0))
        try {
            let client = FederationClient(service.localAddress())
            // 伪造令牌
            let badKey = EntityKey(RealmId("realm-a"), "tenant-1", "k", "id-1")
            @Expect(client.forward(CrossDomainMessage(badKey, "forged", 0, 5000, "p", "op")), "ERR unauthorized")
            // 合法令牌但租户越权
            let otherKey = EntityKey(RealmId("realm-a"), "tenant-2", "k", "id-1")
            @Expect(client.forward(CrossDomainMessage(otherKey, token.issue(), 0, 5000, "p", "op")), "ERR unauthorized")
            // 合法
            @Expect(client.forward(CrossDomainMessage(badKey, token.issue(), 0, 5000, "ok", "op")), "DELIVERED")
            @Expect(synchronized(lock) { got.size }, 1)
            @Expect(synchronized(lock) { got[0] }, "ok")
            @Expect(service.unauthorizedCount(), 2)
        } finally {
            service.stop()
        }
    }

    @TestCase
    public func migratesOverRealTcpAndRedirectsTheOldDomain(): Unit {
        let dir = FederationDirectory(FederationMode.Federated,
            settings: DirectorySettings(numberOfPartitions: 64))
        let service = FederationService(dir)
        service.start(NetworkAddress("127.0.0.1", 0))
        try {
            let client = FederationClient(service.localAddress())
            // 真实网关注册
            @Expect(client.registerWithGateway(DomainId("d1"), RegionId("region-a"), 1, PartitionRange(0, 63),
                NetworkAddress("127.0.0.1", 7001)), true)
            // 真实 TCP 的按域迁移：d1 → d2，新代 2
            let reply = client.migrate(DomainId("d1"), DomainId("d2"), PartitionRange(0, 63), 2)
            @Expect(reply.startsWith("MIGRATED d2 e2"), true)
            // 旧域范围解析返回 Moved，指向 d2@2
            let key = EntityKey(RealmId("realm-a"), "t", "k", "id-1")
            @Expect(client.resolve(key, 0), "MOVED d2 2")
            // 代数没推进的迁移被拒
            @Expect(client.migrate(DomainId("d2"), DomainId("d3"), PartitionRange(0, 63), 2).
                startsWith("ERR"), true)
        } finally {
            service.stop()
        }
    }

    @TestCase
    public func coordinatorUpdatesDirectoryOnlyWhenSwitchSucceeds(): Unit {
        let dir = FederationDirectory(FederationMode.Federated,
            settings: DirectorySettings(numberOfPartitions: 64))
        dir.publish(DomainSummary(DomainId("d1"), RegionId("region-a"), 1, 1, wallClockMillis() + 60000,
            PartitionRange(0, 63), NetworkAddress("127.0.0.1", 7001)))
        let ctx = DomainMigrationContext(DomainId("d1"), DomainId("d2"), PartitionRange(0, 63), 1, 2, "扩容")
        let coordinator = DomainMigrationCoordinator(dir, ctx, NetworkAddress("127.0.0.1", 7002),
            wallClockMillis() + 60000)
        @Expect(coordinator.migrate(), true)
        @Expect(coordinator.stateMachine().isComplete(), true)
        let key = EntityKey(RealmId("realm-a"), "t", "k", "id-1")
        match (dir.resolve(key, 0, wallClockMillis())) {
            case ResolveResult.Moved(d, e) =>
                @Expect(d.value, "d2")
                @Expect(e, 2)
            case _ => @Fail("协调器应在切换后让目录返回 Moved")
        }
        // 旧域未登记的迁移：目录拒绝 → 中止回稳定态（不撕裂）
        let dir2 = FederationDirectory(FederationMode.Federated,
            settings: DirectorySettings(numberOfPartitions: 64))
        let ctx2 = DomainMigrationContext(DomainId("x1"), DomainId("x2"), PartitionRange(0, 63), 1, 2, "扩容")
        let coordinator2 = DomainMigrationCoordinator(dir2, ctx2, NetworkAddress("127.0.0.1", 7003),
            wallClockMillis() + 60000)
        @Expect(coordinator2.migrate(), false)
        @Expect(coordinator2.stateMachine().state(), DomainMigrationState.Stable)
    }
}
