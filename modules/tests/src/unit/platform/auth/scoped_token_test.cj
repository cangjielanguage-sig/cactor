/*
 * CActor Platform.Auth - Scoped JWT（P6 / G1）
 *
 * 覆盖：
 *   1. scopedTokenAllowsOnlyItsActor：令牌只覆盖指定 actor 路径（含子路径，不含兄弟路径），
 *      越权是 403 而不是静默丢弃；
 *   2. scopedTokenExpires：过期令牌 → 401（与签名不符的 401 可区分 message）；
 *   3. edgeRejectsUnscopedToken：Edge 开启 AuthGate 后，无令牌 401、路径不匹配 403；
 *   4. 篡改/越 scope 的令牌被拒绝。
 */
package cactor_tests.unit.platform.auth

import std.collection.*
import std.sync.*
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_core.actor.{Actor, ActorContext}
import cactor_core.message.{Message, MessageResult, StringMessage}
import cactor_persistence.{MemoryDurableStateStore}
import cactor_platform.auth.*
import cactor_platform.edge.*
import cactor_testkit.*

func authNow(): Int64 {
    DateTime.now().toUnixTimeStamp().toMilliseconds()
}

class AuthProbeActor <: Actor {
    private let lock = Mutex()
    private let seen = ArrayList<String>()

    public prop name: String {
        get() { "auth-probe" }
    }

    public prop description: String {
        get() { "auth probe actor" }
    }

    public func receive(message: Message, context: ActorContext): MessageResult {
        match (message) {
            case s: StringMessage =>
                synchronized(lock) {
                    seen.add(s.getContent())
                }
            case _ => return MessageResult.Unhandled
        }
        MessageResult.Handled
    }

    func count(): Int64 {
        synchronized(lock) {
            seen.size
        }
    }
}

@Test
public class ScopedTokenTest {
    @TestCase
    public func scopedTokenAllowsOnlyItsActor(): Unit {
        let now = 1_700_000_000_000
        let token = ScopedTokenCodec.issue("auth-secret", "alice", "/user/session-a", ["call", "read"],
            ttlMillis: 60_000, nowMillis: now)
        match (ScopedTokenCodec.verify("auth-secret", token, nowMillis: now + 1000)) {
            case Valid(t) =>
                @Expect(t.covers("/user/session-a"), true)
                @Expect(t.covers("/user/session-a/child"), true)
                @Expect(t.covers("/user/session-b"), false)
                @Expect(t.covers("/user/session-ab"), false)
                @Expect(t.allows(AccessOp.Call), true)
                @Expect(t.allows(AccessOp.Write), false)
            case Expired(_) => @Fail("令牌不应过期")
            case Invalid(reason) => @Fail("令牌应有效: ${reason}")
        }
        let gate = AuthGate("auth-secret")
        // 固定时间的令牌只用于确定性校验；gate 用真实时钟，单独签发一个当前有效的
        let live = ScopedTokenCodec.issue("auth-secret", "alice", "/user/session-a", ["call", "read"],
            ttlMillis: 60_000, nowMillis: authNow())
        match (gate.check(Some(live), "/user/session-a", AccessOp.Call)) {
            case Allowed(_) => ()
            case Rejected(_, reason) => @Fail("自己的 actor 应允许: ${reason}")
        }
        match (gate.check(Some(live), "/user/session-b", AccessOp.Call)) {
            case Allowed(_) => @Fail("越权访问必须被拒绝")
            case Rejected(status, _) => @Expect(status, 403)
        }
        match (gate.check(Some(live), "/user/session-a", AccessOp.Write)) {
            case Allowed(_) => @Fail("未授予的 scope 必须被拒绝")
            case Rejected(status, _) => @Expect(status, 403)
        }
    }

    @TestCase
    public func scopedTokenExpires(): Unit {
        let expired = ScopedTokenCodec.issue("auth-secret", "alice", "/user/session-a", ["call"],
            ttlMillis: -1, nowMillis: 1000)
        match (ScopedTokenCodec.verify("auth-secret", expired, nowMillis: 1001)) {
            case Expired(t) => @Expect(t.actorPath, "/user/session-a")
            case Valid(_) => @Fail("过期令牌不应有效")
            case Invalid(reason) => @Fail("过期不应被判为非法: ${reason}")
        }
        let gate = AuthGate("auth-secret")
        match (gate.check(Some(expired), "/user/session-a", AccessOp.Call)) {
            case Rejected(status, _) => @Expect(status, 401)
            case Allowed(_) => @Fail("过期令牌必须被拒绝")
        }
        // 篡改过期时间会破坏签名
        let parts = expired.split("|")
        let tampered = "${parts[0]}|${parts[1]}|${parts[2]}|${parts[3]}|9999999999999|${parts[5]}"
        match (ScopedTokenCodec.verify("auth-secret", tampered, nowMillis: 1001)) {
            case Invalid(_) => ()
            case Valid(_) => @Fail("篡改的令牌不应有效")
            case Expired(_) => @Fail("篡改应判为非法而不是过期")
        }
    }

    @TestCase
    public func edgeRejectsUnscopedToken(): Unit {
        let kit = ActorTestKit("auth-edge")
        let probe = AuthProbeActor()
        let ref = kit.actorOf({ => probe }, "auth-session-a")
        let resolver = LocalEdgeResolver()
        resolver.bind("a", ref)
        let gate = AuthGate("auth-secret")
        let router = EdgeRouter(kit.system, MemoryDurableStateStore(), resolver, "edge-secret", auth: Some(gate))

        // 无令牌 → 401
        match (router.connect("a")) {
            case Unauthorized(status, _) => @Expect(status, 401)
            case Connected(_) => @Fail("开启 AuthGate 后无令牌不应建立连接")
        }
        // 路径不匹配 → 握手即 403
        let otherPath = ScopedTokenCodec.issue("auth-secret", "mallory", "/user/session-b", ["call"],
            ttlMillis: 60_000, nowMillis: authNow())
        match (router.connect("a", accessToken: Some(otherPath))) {
            case Unauthorized(status, _) => @Expect(status, 403)
            case Connected(_) => @Fail("令牌与目标路径不匹配不应建立连接")
        }
        // 正确令牌 → 可连接且可投递
        let good = ScopedTokenCodec.issue("auth-secret", "alice", ref.path.toString(), ["call"],
            ttlMillis: 60_000, nowMillis: authNow())
        match (router.connect("a", accessToken: Some(good))) {
            case Connected(conn) =>
                match (conn.deliver("hello")) {
                    case Delivered => ()
                    case NoRoute(_) => @Fail("会话应可路由")
                    case Forbidden(_) => @Fail("已授权令牌不应被拒绝")
                    case Overloaded(_) => @Fail("未配置限流器不应超限")
                }
                @Expect(awaitCondition(Duration.second * 5, { => probe.count() == 1 }), true)
            case Unauthorized(_, reason) => @Fail("合法令牌被拒绝: ${reason}")
        }
        kit.shutdown()
    }

    @TestCase
    public func edgeGatewayMapsAccessTokenHeader(): Unit {
        let kit = ActorTestKit("auth-gateway")
        let probe = AuthProbeActor()
        let ref = kit.actorOf({ => probe }, "auth-session-g")
        let resolver = LocalEdgeResolver()
        resolver.bind("g", ref)
        let router = EdgeRouter(kit.system, MemoryDurableStateStore(), resolver, "edge-secret",
            auth: Some(AuthGate("auth-secret")))
        let gateway = EdgeGateway(router)

        match (gateway.upgrade(EdgeRequest("GET", "/v1/edge/g"))) {
            case Rejected(status, _) => @Expect(status, 401)
            case Upgraded(_) => @Fail("无访问令牌不应升级")
        }
        let headers = HashMap<String, String>()
        headers[HEADER_ACCESS_TOKEN] = ScopedTokenCodec.issue("auth-secret", "alice", ref.path.toString(),
            ["call"], ttlMillis: 60_000, nowMillis: authNow())
        match (gateway.upgrade(EdgeRequest("GET", "/v1/edge/g", headers: headers))) {
            case Upgraded(_) => ()
            case Rejected(status, reason) => @Fail("合法令牌应升级(${status}): ${reason}")
        }
        kit.shutdown()
    }

    /** 时钟偏差容差：默认 0 保持严格过期；配置后容忍签发方时钟略快 */
    @TestCase
    public func scopedTokenClockSkewTolerance(): Unit {
        let now = 1_700_000_000_000
        let expired = ScopedTokenCodec.issue("auth-secret", "alice", "/user/a", ["call"],
            ttlMillis: -500, nowMillis: now)
        match (ScopedTokenCodec.verify("auth-secret", expired, nowMillis: now)) {
            case Expired(_) => ()
            case _ => @Fail("默认无容差应判为过期")
        }
        match (ScopedTokenCodec.verify("auth-secret", expired, nowMillis: now, clockSkewToleranceMillis: 1000)) {
            case Valid(t) =>
                // tokenId 是签名，可用于撤销
                @Expect(t.tokenId.isEmpty(), false)
            case _ => @Fail("带容差应判为有效")
        }
    }

    /** 可选撤销：启用内存撤销表后，签名合法但被撤销的令牌 401；未启用时不受影响 */
    @TestCase
    public func scopedTokenRevocationIsOptional(): Unit {
        let revocation = InMemoryTokenRevocation()
        let gate = AuthGate("auth-secret", revocation: Some(revocation))
        let live = ScopedTokenCodec.issue("auth-secret", "alice", "/user/a", ["call"],
            ttlMillis: 60_000, nowMillis: authNow())
        var tokenId = ""
        match (gate.authenticate(Some(live))) {
            case Allowed(t) =>
                tokenId = t.tokenId
                @Expect(tokenId.isEmpty(), false)
            case Rejected(_, reason) => @Fail("撤销前应有效: ${reason}")
        }
        revocation.revoke(tokenId)
        @Expect(revocation.size(), 1)
        match (gate.check(Some(live), "/user/a", AccessOp.Call)) {
            case Rejected(status, _) => @Expect(status, 401)
            case Allowed(_) => @Fail("已撤销令牌必须被拒绝")
        }
        // 未启用撤销表的 gate 不受影响
        let plain = AuthGate("auth-secret")
        match (plain.authenticate(Some(live))) {
            case Allowed(_) => ()
            case Rejected(_, reason) => @Fail("未启用撤销时不应拒绝: ${reason}")
        }
    }

    /** Edge 恢复令牌同样支持时钟偏差容差（默认 0） */
    @TestCase
    public func edgeRecoveryTokenClockSkewTolerance(): Unit {
        let now = 1000
        let token = EdgeRecoveryToken.issue("edge-secret", "session-x", 5, ttlMillis: -100, nowMillis: now)
        match (EdgeRecoveryToken.verify("edge-secret", token, nowMillis: now)) {
            case Expired(_) => ()
            case _ => @Fail("默认无容差应判为过期")
        }
        match (EdgeRecoveryToken.verify("edge-secret", token, nowMillis: now, clockSkewToleranceMillis: 200)) {
            case Valid(sid, ack) =>
                @Expect(sid, "session-x")
                @Expect(ack, 5)
            case _ => @Fail("带容差应判为有效")
        }
    }

    /** P1-26：带租户令牌往返后租户可读；v1（无租户）令牌仍可校验、tenantId 为空 */
    @TestCase
    public func tenantTokenRoundTripAndLegacyCompat(): Unit {
        let now = authNow()
        let v2 = ScopedTokenCodec.issueWithTenant("tenant-secret", "acme", "alice", "/user/session-a",
            ["call"], ttlMillis: 60_000, nowMillis: now)
        match (ScopedTokenCodec.verify("tenant-secret", v2, nowMillis: now)) {
            case Valid(t) =>
                @Expect(t.tenantId, "acme")
                @Expect(t.subject, "alice")
                @Expect(t.inTenant("acme"), true)
                @Expect(t.inTenant("other"), false)
                @Expect(t.inTenant(""), true)  // 空期望 = 不做约束
            case _ => @Fail("带租户令牌应校验通过")
        }
        // 旧 v1 令牌仍有效，tenantId 为空
        let v1 = ScopedTokenCodec.issue("tenant-secret", "bob", "/user/session-b", ["call"],
            ttlMillis: 60_000, nowMillis: now)
        match (ScopedTokenCodec.verify("tenant-secret", v1, nowMillis: now)) {
            case Valid(t) =>
                @Expect(t.tenantId, "")
                @Expect(t.inTenant(""), true)
            case _ => @Fail("v1 令牌应向后兼容")
        }
    }

    /** P1-26：绑定租户的 AuthGate 拒绝别的租户令牌（403），接受同租户 */
    @TestCase
    public func gateRejectsCrossTenantToken(): Unit {
        let now = authNow()
        let gate = AuthGate("tenant-secret", tenantId: "acme")
        let acme = ScopedTokenCodec.issueWithTenant("tenant-secret", "acme", "alice", "/user/s",
            ["call"], ttlMillis: 60_000, nowMillis: now)
        let rogue = ScopedTokenCodec.issueWithTenant("tenant-secret", "rogue", "mallory", "/user/s",
            ["call"], ttlMillis: 60_000, nowMillis: now)
        match (gate.authenticate(Some(acme))) {
            case Allowed(t) => @Expect(t.tenantId, "acme")
            case Rejected(status, reason) => @Fail("同租户令牌应通过: ${status} ${reason}")
        }
        match (gate.authenticate(Some(rogue))) {
            case Rejected(status, _) => @Expect(status, 403)
            case Allowed(_) => @Fail("跨租户令牌应被拒绝")
        }
        // 未绑定租户的网关接受任意租户（默认不约束）
        let open = AuthGate("tenant-secret")
        match (open.authenticate(Some(rogue))) {
            case Allowed(_) => ()
            case Rejected(status, reason) => @Fail("未绑定租户不应拒绝: ${status} ${reason}")
        }
    }
}
