/*
 * CActor - W09 传输能力 / MTU / 发送窗口 / 取消 / 认证数据报（foundation 层，真实回环 UDP）
 *
 * 诚实边界见各实现文件头：本轮没有真实 QUIC 栈；数据报是自研语义，不声称符合 RFC 9221；
 * MTU 是保守探测近似，不是 DPLPMTUD。
 */
package cactor_tests.unit.foundation

import std.collection.*
import std.sync.*
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_foundation.network.*
import cactor_foundation.hashing.{hmacSha256, toHex}
import cactor_testkit.{awaitCondition}

@Test
public class ChannelCapabilityTest {
    @TestCase
    public func quicIsExplicitlyUnavailableAndTcpTlsIsSelected(): Unit {
        let reg = ChannelRegistry.standard()
        match (reg.profile(ChannelKind.QuicStream).availability) {
            case ChannelAvailability.Unavailable(reason) =>
                @Expect(reason.contains("QUIC"), true)
            case _ => @Fail("QUIC stream 必须显式标记 Unavailable")
        }
        // 首选 QUIC，要求可靠有序 + 双向认证：回退到 TCP+TLS
        let req = ChannelSelectionRequest([ChannelKind.QuicStream, ChannelKind.TcpTls],
            CAP_RELIABLE_STREAM | CAP_ORDERED, AuthLevel.MutualTls)
        let sel = reg.select(req)
        @Expect(sel.kind, ChannelKind.TcpTls)
        @Expect(sel.authLevel, AuthLevel.MutualTls)
        @Expect(sel.usedFallback(), true)
        @Expect(sel.skipped.size, 1)
        @Expect(sel.skipped[0][0], ChannelKind.QuicStream)
    }

    @TestCase
    public func missingCapabilityOrWeakAuthFailsWithConfigPath(): Unit {
        let reg = ChannelRegistry.standard()
        // 明文 TCP 不满足双向认证：不能降级
        var rejected = false
        try {
            let _ = reg.select(ChannelSelectionRequest([ChannelKind.TcpPlain], CAP_RELIABLE_STREAM, AuthLevel.MutualTls))
        } catch (e: TransportCapabilityException) {
            rejected = e.message.contains("transport.links") && e.message.contains("认证等级")
        }
        @Expect(rejected, true)
        // 只有 QUIC datagram 能满足认证数据报：全部不可用时报出配置路径
        var unavailable = false
        try {
            let _ = reg.select(ChannelSelectionRequest([ChannelKind.QuicDatagram], CAP_AUTHENTICATED_DATAGRAM,
                AuthLevel.MutualTls))
        } catch (e: TransportCapabilityException) {
            unavailable = e.message.contains("transport.links") && e.message.contains("quic-datagram")
        }
        @Expect(unavailable, true)
        // 认证数据报通道满足 AUTHENTICATED_DATAGRAM（共享密钥级）
        let sel = reg.select(ChannelSelectionRequest([ChannelKind.AuthenticatedDatagram], CAP_AUTHENTICATED_DATAGRAM,
            AuthLevel.SharedKey))
        @Expect(sel.kind, ChannelKind.AuthenticatedDatagram)
        @Expect(sel.effectivePayload, 1150)
    }

    @TestCase
    public func availabilityOverrideReflectsWithoutPretending(): Unit {
        // 模拟"未来接入 QUIC"：只改能力表，选择逻辑照常
        let reg = ChannelRegistry.standard().withAvailability(ChannelKind.QuicStream, ChannelAvailability.Available)
        let sel = reg.select(ChannelSelectionRequest([ChannelKind.QuicStream, ChannelKind.TcpTls], CAP_RELIABLE_STREAM,
            AuthLevel.MutualTls))
        @Expect(sel.kind, ChannelKind.QuicStream)
        @Expect(sel.usedFallback(), false)
    }
}

@Test
public class MtuPolicyTest {
    @TestCase
    public func effectiveLimitIsMinOfThreeAndProbeFeedbackWorks(): Unit {
        let mtu = MtuPolicy(1500, 1200)
        @Expect(mtu.effectivePayload(), 1150)   // 初始保守路径估计
        // 探测成功缓慢上调（每次 <= 64），但**本地预算 1200 是硬上限**：不能越过
        @Expect(mtu.observeProbe(1300, true), 1200)
        @Expect(mtu.observeProbe(1300, true), 1200)
        let (down, up) = mtu.changeCounts()
        // 上调被本地预算挡住，但探测成功的事实仍被记录
        @Expect(up, 1)
        @Expect(down, 0)
        // 失败：回落到已知可用并记录下降
        let after = mtu.observeProbe(1600, false)
        @Expect(after <= 1200, true)
        // 超限抛异常，且不依赖 IP 分片
        var thrown = false
        try {
            mtu.check(after + 1)
        } catch (e: PayloadTooLargeException) {
            thrown = e.limit == after
        }
        @Expect(thrown, true)
    }

    @TestCase
    public func pathMtuChangeDowngradesAndLocalBudgetWins(): Unit {
        let mtu = MtuPolicy(1500, 900)
        // 本地预算 900 生效
        @Expect(mtu.effectivePayload(), 900)
        let tightened = MtuPolicy(1500, 2000)
        @Expect(tightened.observePathMtu(1000), 1000)
        let (down, _) = tightened.changeCounts()
        @Expect(down, 1)
        // 路径 MTU 变大不会自动上调（诚实：没有真实探测）
        @Expect(tightened.observePathMtu(1400), 1000)
    }
}

@Test
public class SendWindowTest {
    @TestCase
    public func dualLimitBytesAndMessages(): Unit {
        let w = SendWindow(100, 2, retryAfterMs: 7)
        let p1 = w.tryAcquire(60)
        @Expect(p1.isAdmitted(), true)
        let p2 = w.tryAcquire(30)
        @Expect(p2.isAdmitted(), true)
        // 消息数上限 2：再来一条被拒（即使字节够）
        match (w.tryAcquire(1)) {
            case WindowAdmission.RetryAfter(ms) => @Expect(ms, 7)
            case _ => @Fail("消息数超限应 RetryAfter")
        }
        let permit = match (p1) {
            case WindowAdmission.Admitted(id) => id
            case _ => 0
        }
        w.release(permit)
        // 释放后消息数回到 1、字节回到 30，仍可再进一条 60 字节
        @Expect(w.tryAcquire(60).isAdmitted(), true)
        // 现在在途 2 条消息 / 90 字节：再 20 字节超字节上限
        match (w.tryAcquire(20)) {
            case WindowAdmission.RetryAfter(_) => ()
            case _ => @Fail("字节超限应 RetryAfter")
        }
        @Expect(w.rejectedCount(), 2)
        @Expect(w.usage().inFlightMessages, 2)
        @Expect(w.usage().inFlightBytes, 90)
        w.reset()
        @Expect(w.usage().inFlightBytes, 0)
    }
}

@Test
public class OperationCancelTest {
    @TestCase
    public func cancelBeforeCommitPreventsSideEffect(): Unit {
        let reg = CancellationRegistry()
        let h = reg.begin("op-1")
        @Expect(h.cancel(), true)
        // 取消后提交被拒：调用方不得再执行副作用
        @Expect(h.tryCommit(), CommitOutcome.Aborted)
        @Expect(h.currentState(), OperationState.Cancelled)
        // 已取消再取消返回 false
        @Expect(h.cancel(), false)
    }

    @TestCase
    public func commitWinsAndReapCleansFinished(): Unit {
        let reg = CancellationRegistry()
        let a = reg.begin("a")
        @Expect(a.tryCommit(), CommitOutcome.Committed)
        // 幂等：再次提交返回 AlreadyCommitted，不重复执行
        @Expect(a.tryCommit(), CommitOutcome.AlreadyCommitted)
        // 已提交后取消失败（不能把已发生的事说成没发生）
        @Expect(a.cancel(), false)
        let b = reg.begin("b")
        let c = reg.begin("c")
        @Expect(reg.size(), 3)
        @Expect(reg.cancelAll(), 2)   // b、c 仍 Running
        @Expect(reg.reap(), 3)
        @Expect(reg.size(), 0)
    }
}

let W09_KEY_A: Array<UInt8> = Array<UInt8>(32, repeat: 0x21u8)
let W09_KEY_B: Array<UInt8> = Array<UInt8>(32, repeat: 0x42u8)

func w09Keys(): HashMap<String, Array<UInt8>> {
    let m = HashMap<String, Array<UInt8>>()
    m["node-a"] = W09_KEY_A
    m["node-b"] = W09_KEY_B
    m
}

@Test
public class AuthenticatedDatagramTest {
    @TestCase
    public func authenticatedHeartbeatIsDeliveredAndTamperingIsRejected(): Unit {
        let keys = w09Keys()
        let recvPort = UdpTransport(NetworkAddress("127.0.0.1", 0))
        let receiver = AuthenticatedDatagramChannel(recvPort, "node-a", keys, MtuPolicy(1200, 1200),
            SendWindow(1024 * 64, 64))
        let got = ArrayList<AuthenticatedDatagram>()
        let lock = Mutex()
        receiver.setHandler({ d =>
            synchronized(lock) { got.add(d) }
        })
        receiver.start()
        let senderPort = UdpTransport(NetworkAddress("127.0.0.1", 0))
        let sender = AuthenticatedDatagramChannel(senderPort, "node-b", keys, MtuPolicy(1200, 1200),
            SendWindow(1024 * 64, 64))
        sender.start()
        try {
            let target = receiver.localEndpoint()
            @Expect(sender.send(target, DatagramClass.Heartbeat, "hb1".toArray()).isAdmitted(), true)
            @Expect(sender.send(target, DatagramClass.Position, "pos".toArray()).isAdmitted(), true)
            @Expect(awaitCondition(Duration.second * 5, { => synchronized(lock) { got.size >= 2 } }), true)
            let first = synchronized(lock) { got[0] }
            @Expect(first.sender, "node-b")
            @Expect(first.cls, DatagramClass.Heartbeat)

            // 篡改：用另一个密钥签名（伪造来源）
            let forged = "node-b|heartbeat|999|${datagramWallClockMillis()}|${toHex("evil".toArray())}|" +
                toHex(hmacSha256(W09_KEY_A, "node-b|heartbeat|999|0|${toHex("evil".toArray())}".toArray()))
            senderPort.send(target, forged.toArray())
            // 业务类别：发送端就拒绝
            match (sender.send(target, DatagramClass.Business, "biz".toArray())) {
                case DatagramSendResult.Rejected(msg) => @Expect(msg.contains("可靠流"), true)
                case _ => @Fail("业务数据报应被拒绝")
            }
            // 超 MTU：返回 TooLarge，指示改走流
            match (sender.send(target, DatagramClass.Position, Array<UInt8>(5000, repeat: 1))) {
                case DatagramSendResult.TooLarge(limit) => @Expect(limit, 1150)
                case _ => @Fail("超 MTU 应返回 TooLarge")
            }
            @Expect(awaitCondition(Duration.second * 5, { => receiver.stats().rejectedUnauthenticated >= 1 }), true)
            @Expect(receiver.stats().rejectedBusiness, 0)   // 业务在发送端就被挡，没到接收端
            @Expect(awaitCondition(Duration.second * 3, { => synchronized(lock) { got.size == 2 } }), true)
        } finally {
            sender.stop()
            receiver.stop()
        }
    }

    @TestCase
    public func duplicateAndExpiredDatagramsAreDropped(): Unit {
        let keys = w09Keys()
        let recvPort = UdpTransport(NetworkAddress("127.0.0.1", 0))
        let receiver = AuthenticatedDatagramChannel(recvPort, "node-a", keys, MtuPolicy(1200, 1200),
            SendWindow(1024 * 64, 64), ttl: Duration.millisecond * 300)
        let got = ArrayList<AuthenticatedDatagram>()
        let lock = Mutex()
        receiver.setHandler({ d =>
            synchronized(lock) { got.add(d) }
        })
        receiver.start()
        let raw = UdpTransport(NetworkAddress("127.0.0.1", 0))
        raw.start()
        try {
            let target = receiver.localEndpoint()
            // 手工构造：同一序号两条（第二条重复），以及一条超时过期的
            let now = datagramWallClockMillis()
            let seq = 5
            let p = toHex("x".toArray())
            let body = "node-b|heartbeat|${seq}|${now}|${p}"
            let mac = toHex(hmacSha256(W09_KEY_B, body.toArray()))
            let env = "${body}|${mac}"
            raw.send(target, env.toArray())
            raw.send(target, env.toArray())
            let oldBody = "node-b|heartbeat|6|${now - 60000}|${p}"
            let oldMac = toHex(hmacSha256(W09_KEY_B, oldBody.toArray()))
            raw.send(target, "${oldBody}|${oldMac}".toArray())
            @Expect(awaitCondition(Duration.second * 5, { => synchronized(lock) { got.size >= 1 } }), true)
            @Expect(awaitCondition(Duration.second * 5, { => receiver.stats().rejectedDuplicate >= 1 }), true)
            @Expect(awaitCondition(Duration.second * 5, { => receiver.stats().rejectedExpired >= 1 }), true)
            // 只有一条真正交付
            @Expect(synchronized(lock) { got.size }, 1)
        } finally {
            raw.stop()
            receiver.stop()
        }
    }

    @TestCase
    public func pathMtuDowngradeRejectsLaterSends(): Unit {
        let keys = w09Keys()
        let sPort = UdpTransport(NetworkAddress("127.0.0.1", 0))
        let sinkPort = UdpTransport(NetworkAddress("127.0.0.1", 0))
        sinkPort.start()
        let channel = AuthenticatedDatagramChannel(sPort, "node-b", keys, MtuPolicy(1200, 1200),
            SendWindow(1024 * 64, 64))
        channel.start()
        try {
            let target = sinkPort.getLocalAddress()
            // 先确认 100 字节可发
            @Expect(channel.send(target, DatagramClass.Position, Array<UInt8>(100, repeat: 1)).isAdmitted(), true)
            // 路径 MTU 降到 80：编码开销后 100 字节载荷超限
            channel.observePathMtu(80)
            match (channel.send(target, DatagramClass.Position, Array<UInt8>(100, repeat: 1))) {
                case DatagramSendResult.TooLarge(limit) => @Expect(limit <= 80, true)
                case _ => @Fail("路径 MTU 下降后应拒绝")
            }
            @Expect(channel.stats().rejectedTooLarge >= 1, true)
        } finally {
            channel.stop()
            sinkPort.stop()
        }
    }
}
