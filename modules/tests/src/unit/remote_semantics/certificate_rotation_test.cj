/*
 * CActor - W09 证书轮换 + 降级互通（真实 TLS 节点）
 *
 *   - 轮换重叠期内：旧、新主体都被接受，出站仍用旧证书；
 *   - 重叠期结束：只接受新主体，出站切新证书；旧主体按"过期"拒绝；
 *   - 撤销：立即拒绝该主体，且优先于重叠期；撤销水位可查；
 *   - 到期拒绝：材料 notAfter <= now 时拒绝；
 *   - 互通：一端首选 QUIC（未接入）→ 回退 TCP+TLS，另一端直连 TCP+TLS，能力协商一致且业务消息互通。
 */
package cactor_tests.unit.remote_semantics

import std.sync.*
import std.time.*
import std.collection.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_core.actor.{Actor, ActorContext}
import cactor_core.message.{Message, MessageResult, StringMessage}
import cactor_foundation.network.{NetworkAddress, TransportProtocol, ChannelRegistry, ChannelKind, ChannelSelectionRequest,
    AuthLevel, CAP_RELIABLE_STREAM, CAP_ORDERED}
import cactor_remote.*
import cactor_testkit.*

class W09Echo <: Actor {
    public prop name: String { get() { "echo" } }
    public prop description: String { get() { "echo" } }

    public func receive(message: Message, context: ActorContext): MessageResult {
        if (let Some(s) <- (message as StringMessage)) {
            let sender = context.senderRef()
            if (let Some(target) <- sender) {
                target.tell(StringMessage("echo:${s.getContent()}"))
            }
        }
        MessageResult.Handled
    }
}

@Test
public class CertificateRotationTest {
    @TestCase
    public func overlapAcceptsBothThenSwitchesAndRevokes(): Unit {
        let now: Int64 = 1_000_000
        let oldMat = CertificateMaterial.of(clusterTls(), now + 3_600_000)
        let newMat = CertificateMaterial.of(nodeBTls(), now + 3_600_000)
        @Expect(oldMat.subject != newMat.subject, true)
        let rot = CertificateRotation(oldMat)

        // 未轮换：只接受旧主体
        @Expect(rot.acceptsPeer(oldMat.subject, now), true)
        @Expect(rot.acceptsPeer(newMat.subject, now), false)
        @Expect(rot.outboundMaterial(now).subject, oldMat.subject)

        // 开始轮换：重叠期 10s
        rot.rotate(newMat, now, Duration.second * 10)
        @Expect(rot.inOverlap(now + 1), true)
        // 重叠期内旧、新都接受；出站仍旧
        @Expect(rot.acceptsPeer(oldMat.subject, now + 1), true)
        @Expect(rot.acceptsPeer(newMat.subject, now + 1), true)
        @Expect(rot.outboundMaterial(now + 1).subject, oldMat.subject)

        // 重叠期结束：只接受新主体，出站切新
        let after = now + 10_001
        @Expect(rot.inOverlap(after), false)
        @Expect(rot.acceptsPeer(oldMat.subject, after), false)
        @Expect(rot.acceptsPeer(newMat.subject, after), true)
        @Expect(rot.outboundMaterial(after).subject, newMat.subject)

        // 撤销：立即拒绝，且优先于重叠期
        rot.revoke(newMat.subject, after + 1)
        @Expect(rot.acceptsPeer(newMat.subject, after + 1), false)
        @Expect(rot.revocationWatermark(), after + 1)
        @Expect(rot.rotationCount(), 1)
    }

    @TestCase
    public func expiredMaterialIsRejected(): Unit {
        let now: Int64 = 5_000_000
        let expired = CertificateMaterial.of(clusterTls(), now - 1)
        let rot = CertificateRotation(expired)
        @Expect(rot.acceptsPeer(expired.subject, now), false)
        var thrown = false
        try {
            let _ = rot.outboundMaterial(now)
        } catch (_: Exception) {
            thrown = true
        }
        @Expect(thrown, true)
        // 轮换到已过期的新证书：直接拒绝配置
        var rejected = false
        try {
            rot.rotate(CertificateMaterial.of(nodeBTls(), now - 100), now, Duration.second * 5)
        } catch (_: IllegalArgumentException) {
            rejected = true
        }
        @Expect(rejected, true)
    }
}

@Test
public class FallbackInteropTest {
    /**
     * 一端首选 QUIC（显式未接入）→ 回退 TCP+TLS；另一端直连 TCP+TLS。
     * 两边算出的协商能力一致，且真实 TLS 节点间业务消息互通（互通 + 降级不降认证等级）。
     */
    @TestCase
    public func fallbackSelectionIsConsistentAndMessagesFlow(): Unit {
        let reg = ChannelRegistry.standard()
        let requester = reg.select(ChannelSelectionRequest([ChannelKind.QuicStream, ChannelKind.TcpTls],
            CAP_RELIABLE_STREAM | CAP_ORDERED, AuthLevel.MutualTls, configPath: "transport.links"))
        let direct = reg.select(ChannelSelectionRequest([ChannelKind.TcpTls],
            CAP_RELIABLE_STREAM | CAP_ORDERED, AuthLevel.MutualTls, configPath: "transport.links"))
        @Expect(requester.kind, ChannelKind.TcpTls)
        @Expect(direct.kind, ChannelKind.TcpTls)
        // 能力位一致（协商结果的交集才是实际可用集合）
        @Expect(requester.capabilities, direct.capabilities)
        @Expect(requester.authLevel, AuthLevel.MutualTls)

        // 真实 TLS 互通
        let kit = ActorTestKit("w09-fallback")
        let a = tlsNode(Some(clusterTls()))
        let b = tlsNode(Some(clusterTls()))
        a.exposeActor("echo", kit.actorOf({ => W09Echo() }, "echo-a"))
        b.exposeActor("echo", kit.actorOf({ => W09Echo() }, "echo-b"))
        try {
            let r1 = a.ask(a.remoteActorOf(b.getLocalAddress(), "echo"), StringMessage("ping"), Duration.second * 5)
                .get(Duration.second * 5)
            @Expect((r1 as StringMessage).getOrThrow().getContent(), "echo:ping")
            let r2 = b.ask(b.remoteActorOf(a.getLocalAddress(), "echo"), StringMessage("pong"), Duration.second * 5)
                .get(Duration.second * 5)
            @Expect((r2 as StringMessage).getOrThrow().getContent(), "echo:pong")
            @Expect(a.securedConnections() >= 2, true)
            @Expect(b.securedConnections() >= 2, true)
        } finally {
            a.stop()
            b.stop()
            kit.shutdown()
        }
    }
}
