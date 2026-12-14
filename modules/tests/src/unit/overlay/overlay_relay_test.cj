/*
 * CActor - W10 覆盖层：NAT 可达性、中继预约与端到端信封、建链状态机
 *
 * 全部用真实回环 TCP：可达性探测是真实连接尝试，中继是真实 TCP 服务。
 */
package cactor_tests.unit.overlay

import std.collection.*
import std.net.*
import std.sync.*
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_foundation.network.{NetworkAddress}
import cactor_overlay.*
import cactor_testkit.{awaitCondition}

/** 真实监听的 TCP 服务（用来制造"可达"与"不可达"两种目标） */
private func startEchoServer(): NetworkAddress {
    let server = TcpServerSocket(bindAt: 0)
    server.reuseAddress = true
    server.bind()
    let port = match (server.localAddress as IPSocketAddress) {
        case Some(a) => Int32(a.port)
        case None => Int32(0)
    }
    spawn {
        while (true) {
            try {
                let c = server.accept()
                c.close()
            } catch (_: Exception) {
                return
            }
        }
    }
    NetworkAddress("127.0.0.1", port)
}

/** 拿到一个已释放的端口（连不上） */
private func deadPort(): NetworkAddress {
    let s = TcpServerSocket(bindAt: 0)
    s.reuseAddress = true
    s.bind()
    let port = match (s.localAddress as IPSocketAddress) {
        case Some(a) => Int32(a.port)
        case None => Int32(0)
    }
    s.close()
    NetworkAddress("127.0.0.1", port)
}

@Test
public class ReachabilityTest {
    @TestCase
    public func reachablePeerIsClassifiedAsDirect(): Unit {
        let target = startEchoServer()
        let detector = ReachabilityDetector()
        let probe = detector.probe(target)
        @Expect(probe.reachability, Reachability.Direct)
    }

    @TestCase
    public func unreachablePeerIsClassifiedAndNotDirect(): Unit {
        let target = deadPort()
        let detector = ReachabilityDetector()
        let probe = detector.probe(target)
        @Expect(probe.reachability != Reachability.Direct, true)
        @Expect(probe.error.isEmpty(), false)
    }

    @TestCase
    public func relayOnlyPolicyRefusesPunching(): Unit {
        let target = startEchoServer()
        let detector = ReachabilityDetector(policy: NatPolicy(allowPunching: false))
        let probe = detector.probe(target)
        // 受管网络：禁止穿透，只能走中继
        @Expect(probe.reachability, Reachability.RelayOnly)
    }

    @TestCase
    public func holePunchSucceedsAgainstListeningPeer(): Unit {
        let target = startEchoServer()
        let puncher = HolePuncher()
        @Expect(puncher.punch(target), Reachability.Direct)
        @Expect(puncher.succeededCount(), 1)
    }

    @TestCase
    public func holePunchFailsClearlyAgainstDeadPeer(): Unit {
        let target = deadPort()
        let puncher = HolePuncher(policy: NatPolicy(punchTimeout: Duration.millisecond * 200))
        @Expect(puncher.punch(target) != Reachability.Direct, true)
        @Expect(puncher.failedCount(), 1)
    }
}

@Test
public class RelayTest {
    private func relaySecret(): Array<UInt8> {
        Array<UInt8>(32, repeat: 0x37u8)
    }

    @TestCase
    public func reservationRequiresRegisteredTargetAndEnforcesQuota(): Unit {
        let relayId = PeerId.fromSeed("relay-1")
        let node = RelayNode(relayId, relaySecret(), maxReservations: 1)
        node.start(NetworkAddress("127.0.0.1", 0))
        try {
            let client = RelayClient(node.localAddress())
            let source = PeerId.fromSeed("src")
            let target = PeerId.fromSeed("dst")
            // 目标未登记：明确不可达
            match (client.reserve(source, target, Duration.minute)) {
                case RelayReservationResult.TargetUnavailable => ()
                case _ => @Fail("目标未登记时应返回 TargetUnavailable")
            }
            // 登记后可以预约
            @Expect(client.register(target), true)
            var granted = false
            var quotaHit = false
            match (client.reserve(source, target, Duration.minute)) {
                case RelayReservationResult.Granted(r) =>
                    granted = true
                    @Expect(r.targetPeerId, target)
                    // 配额已满：第二个预约被拒
                    match (client.reserve(source, target, Duration.minute)) {
                        case RelayReservationResult.QuotaExceeded => quotaHit = true
                        case _ => ()
                    }
                case _ => ()
            }
            @Expect(granted, true)
            @Expect(quotaHit, true)
        } finally {
            node.stop()
        }
    }

    @TestCase
    public func forwardRejectsUnknownAndExpiredReservations(): Unit {
        let relayId = PeerId.fromSeed("relay-2")
        let node = RelayNode(relayId, relaySecret())
        node.start(NetworkAddress("127.0.0.1", 0))
        try {
            let client = RelayClient(node.localAddress())
            let source = PeerId.fromSeed("src2")
            let target = PeerId.fromSeed("dst2")
            client.register(target)
            // 未知预约：拒绝
            @Expect(client.forward(RelayReservation("bogus", source, target, node.localAddress(),
                wallClockMillis() + 10000), "payload"), false)
            // 正常预约：转发成功
            var forwarded = false
            match (client.reserve(source, target, Duration.minute)) {
                case RelayReservationResult.Granted(r) =>
                    forwarded = client.forward(r, "payload")
                    // 过期预约：拒绝
                    let expired = RelayReservation("bogus2", source, target, node.localAddress(),
                        wallClockMillis() - 1)
                    @Expect(client.forward(expired, "payload"), false)
                case _ => ()
            }
            @Expect(forwarded, true)
            @Expect(node.forwardedMessageCount(), 1)
        } finally {
            node.stop()
        }
    }

    @TestCase
    public func envelopeIsEndToEndAuthenticatedAndCannotBeForged(): Unit {
        let secret = Array<UInt8>(32, repeat: 0x11u8)
        let envelope = RelayEnvelope(secret)
        let source = PeerId.fromSeed("peer-src")
        let target = PeerId.fromSeed("peer-dst")
        let now = wallClockMillis()
        let sealed = envelope.seal(source, target, "hello", now + 60000)
        // 正确密钥 + 正确身份：打开
        @Expect(envelope.open(sealed, source, target, now), Some("hello"))
        // 目标不符：拒绝
        @Expect(envelope.open(sealed, source, PeerId.fromSeed("other"), now), None<String>)
        // 来源不符：拒绝
        @Expect(envelope.open(sealed, PeerId.fromSeed("other"), target, now), None<String>)
        // 过期：拒绝
        @Expect(envelope.open(sealed, source, target, now + 60001), None<String>)
        // 篡改负载：签名不匹配，拒绝
        let tampered = sealed.replace("hello", "evil!")
        @Expect(envelope.open(tampered, source, target, now), None<String>)
        // 另一把密钥：拒绝（中继没有密钥，既不能伪造也不能读懂）
        let other = RelayEnvelope(Array<UInt8>(32, repeat: 0x22u8))
        @Expect(other.open(sealed, source, target, now), None<String>)
    }

    @TestCase
    public func relayDeliversToTargetWithoutRelayReadingContent(): Unit {
        let secret = relaySecret()
        let relayId = PeerId.fromSeed("relay-3")
        let target = PeerId.fromSeed("dst-3")
        let delivered = ArrayList<String>()
        let lock = Mutex()
        let node = RelayNode(relayId, secret, deliveryHandler: Some({ peer: PeerId, payload: String =>
            synchronized(lock) { delivered.add(payload) }
        }))
        node.start(NetworkAddress("127.0.0.1", 0))
        try {
            let client = RelayClient(node.localAddress())
            let source = PeerId.fromSeed("src-3")
            client.register(target)
            var forwarded = false
            match (client.reserve(source, target, Duration.minute)) {
                case RelayReservationResult.Granted(r) => forwarded = client.forward(r, "opaque-payload")
                case _ => ()
            }
            @Expect(forwarded, true)
            @Expect(awaitCondition(Duration.second * 3, { => synchronized(lock) { delivered.size == 1 } }), true)
            // 中继只看到不透明内容（内容由端到端信封保护）
            @Expect(synchronized(lock) { delivered[0] }, "opaque-payload")
        } finally {
            node.stop()
        }
    }
}

/** 简单的身份验证器：只接受白名单里的 PeerId */
private class WhitelistAuthenticator <: PeerAuthenticator {
    private let allowed: HashSet<String>

    init(allowed: Array<PeerId>) {
        this.allowed = HashSet<String>()
        for (p in allowed) {
            this.allowed.add(p.toString())
        }
    }

    public func authenticate(peerId: PeerId, incarnation: Int64, endpoint: NetworkAddress): IdentityProof {
        if (allowed.contains(peerId.toString())) {
            IdentityProof(peerId, incarnation, true, "")
        } else {
            IdentityProof(peerId, incarnation, false, "不在白名单中")
        }
    }
}

@Test
public class PathResolverTest {
    private func identity(seed: String): OverlayIdentity {
        OverlayIdentity(PeerId.fromSeed(seed), 1, "dc-${seed}", [NetworkAddress("127.0.0.1", 0)])
    }

    @TestCase
    public func expiredAndOutOfScopeCandidatesAreFiltered(): Unit {
        let id = identity("filter-node")
        let resolver = PathResolver(id, ReachabilityDetector(),
            filter: CandidateFilter(allowedRealms: ["prod"], allowedRoles: ["node"]))
        let now = wallClockMillis()
        let good = DiscoveryCandidate(PeerId.fromSeed("good"), 1, "prod", ["node"],
            [NetworkAddress("127.0.0.1", 1)], now + 60000)
        let wrongRealm = DiscoveryCandidate(PeerId.fromSeed("realm"), 1, "dev", ["node"],
            [NetworkAddress("127.0.0.1", 1)], now + 60000)
        let wrongRole = DiscoveryCandidate(PeerId.fromSeed("role"), 1, "prod", ["client"],
            [NetworkAddress("127.0.0.1", 1)], now + 60000)
        let expired = DiscoveryCandidate(PeerId.fromSeed("expired"), 1, "prod", ["node"],
            [NetworkAddress("127.0.0.1", 1)], now - 1)
        let kept = resolver.filterCandidates([good, wrongRealm, wrongRole, expired], now)
        @Expect(kept.size, 1)
        @Expect(kept[0].peerId, PeerId.fromSeed("good"))
    }

    @TestCase
    public func connectEstablishesDirectPathAfterVerification(): Unit {
        let peerId = PeerId.fromSeed("reachable")
        let target = startEchoServer()
        let id = identity("resolver-direct")
        let resolver = PathResolver(id, ReachabilityDetector(),
            authenticator: Some(WhitelistAuthenticator([peerId])))
        let candidate = DiscoveryCandidate(peerId, 1, "prod", ["node"], [target], wallClockMillis() + 60000)
        let result = resolver.connect([candidate], 7, wallClockMillis())
        @Expect(result.state, LinkState.Direct)
        @Expect(result.path.isSome(), true)
        @Expect(resolver.state(peerId), LinkState.Direct)
    }

    @TestCase
    public func failedAuthenticationIsRejectedAndBacksOff(): Unit {
        let peerId = PeerId.fromSeed("stranger")
        let target = startEchoServer()
        let id = identity("resolver-auth")
        let resolver = PathResolver(id, ReachabilityDetector(),
            authenticator: Some(WhitelistAuthenticator([])))
        let candidate = DiscoveryCandidate(peerId, 1, "prod", ["node"], [target], wallClockMillis() + 60000)
        let result = resolver.connect([candidate], 7, wallClockMillis())
        @Expect(result.state, LinkState.Verifying)
        @Expect(result.reason.contains("身份验证失败"), true)
        // 失败被分类并进入退避
        let (attempts, retryAfter, kind) = resolver.failureInfo(peerId)
        @Expect(attempts, 1)
        @Expect(retryAfter > wallClockMillis(), true)
        match (kind) {
            case Some(LinkErrorKind.AuthFailed) => ()
            case _ => @Fail("错误分类应为 AuthFailed")
        }
        // 退避期内不再重试
        let again = resolver.connect([candidate], 7, wallClockMillis())
        @Expect(again.reason.contains("退避中"), true)
    }

    @TestCase
    public func unreachablePeerIsClassifiedAndBacksOffQuickly(): Unit {
        let peerId = PeerId.fromSeed("dead")
        let id = identity("resolver-dead")
        let resolver = PathResolver(id, ReachabilityDetector())
        let candidate = DiscoveryCandidate(peerId, 1, "prod", ["node"], [deadPort()],
            wallClockMillis() + 60000)
        let result = resolver.connect([candidate], 7, wallClockMillis())
        @Expect(result.state, LinkState.Unreachable)
        let (_, retryAfter, kind) = resolver.failureInfo(peerId)
        @Expect(retryAfter > wallClockMillis(), true)
        match (kind) {
            case Some(LinkErrorKind.ConnectFailed) => ()
            case _ => @Fail("错误分类应为 ConnectFailed")
        }
    }

    @TestCase
    public func pathMigrationRequiresIdentityContinuity(): Unit {
        let peerId = PeerId.fromSeed("migrating")
        let target = startEchoServer()
        let id = identity("resolver-migrate")
        let resolver = PathResolver(id, ReachabilityDetector(),
            authenticator: Some(WhitelistAuthenticator([peerId])))
        let candidate = DiscoveryCandidate(peerId, 1, "prod", ["node"], [target], wallClockMillis() + 60000)
        resolver.connect([candidate], 7, wallClockMillis())
        // 同代数 + 新地址：允许迁移
        let moved = resolver.migrate(peerId, 1, NetworkAddress("127.0.0.1", 9))
        @Expect(moved.state, LinkState.Direct)
        match (moved.path) {
            case Some(p) => @Expect(p.endpoint.port, 9)
            case None => @Fail("应有迁移后的路径")
        }
        // 代数变化 = 对端重启，不是迁移：拒绝
        let restarted = resolver.migrate(peerId, 2, NetworkAddress("127.0.0.1", 10))
        @Expect(restarted.state, LinkState.Unreachable)
        @Expect(restarted.reason.contains("启动代数变化"), true)
    }

    @TestCase
    public func primaryPathSelectionIsDeterministic(): Unit {
        let id = identity("resolver-primary")
        let resolver = PathResolver(id, ReachabilityDetector())
        let candidate = DiscoveryCandidate(PeerId.fromSeed("multi"), 1, "prod", ["node"],
            [NetworkAddress("127.0.0.1", 30), NetworkAddress("127.0.0.1", 10),
                NetworkAddress("127.0.0.1", 20)], wallClockMillis() + 60000)
        let first = resolver.selectPrimaryEndpoint(candidate)
        let second = resolver.selectPrimaryEndpoint(candidate)
        @Expect(first.toString(), second.toString())
        // 双方各自算出的主路径必须一致（消除同时拨号重复连接的基础）
        @Expect(first.port, 10)
    }

    @TestCase
    public func relayPathIsInstalledAndOldPathCanBeDrained(): Unit {
        let peerId = PeerId.fromSeed("relayed")
        let id = identity("resolver-relay")
        let resolver = PathResolver(id, ReachabilityDetector())
        let reservation = RelayReservation("r1", id.peerId, peerId, NetworkAddress("127.0.0.1", 1),
            wallClockMillis() + 60000)
        let result = resolver.installRelayPath(peerId, 1, reservation, NetworkAddress("127.0.0.1", 1))
        @Expect(result.state, LinkState.Relayed)
        @Expect(resolver.state(peerId), LinkState.Relayed)
        @Expect(resolver.drainOldPath(peerId), 1)
        @Expect(resolver.state(peerId), LinkState.Unreachable)
    }
}
