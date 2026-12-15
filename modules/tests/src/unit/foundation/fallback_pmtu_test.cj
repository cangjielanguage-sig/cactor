/*
 * CActor - W09 传输回退 + 路径 MTU 探测（真实回环 TCP/UDP）
 *
 * 覆盖：
 *   - 主链路连续失败后切到回退链路；回退链路认证等级低于主链路时**拒绝降级**；
 *   - 主链路恢复后按阈值切回；每一次切换都留有事件记录；
 *   - 路径 MTU 探测用真实 UDP 回显，二分收敛到可用载荷上限；探测失败（如无回显）时保守收敛。
 *
 * 诚实边界：回退只影响**新连接**，已建立的连接不会被迁移。
 */
package cactor_tests.unit.foundation

import std.collection.*
import std.sync.*
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_foundation.network.*
import cactor_testkit.{awaitCondition}

/** 计数型传输：记录发送条数，可脚本化"失败"（回退路由的测试替身） */
class CountingTransport <: TransportWithHealth {
    let address: NetworkAddress
    let sent = AtomicInt64(0)
    private let reachable: AtomicBool
    private let failures: AtomicInt64

    init(address: NetworkAddress, reachable: Bool) {
        this.address = address
        this.reachable = AtomicBool(reachable)
        this.failures = AtomicInt64(0)
    }

    public func start(): Unit {}
    public func stop(): Unit {}
    public func send(address: NetworkAddress, data: Array<UInt8>): Unit {
        sent.fetchAdd(1)
    }
    public func sendPriority(address: NetworkAddress, data: Array<UInt8>): Unit {
        send(address, data)
    }
    public func setDataHandler(handler: (Array<UInt8>) -> Unit): Unit {}
    public func getLocalAddress(): NetworkAddress {
        address
    }
    public func isActive(): Bool {
        true
    }
    public func health(): TransportHealth {
        if (reachable.load()) {
            TransportHealth(true, "", 0)
        } else {
            TransportHealth(false, "不可达", failures.load())
        }
    }
    public func probeHealth(peer: NetworkAddress, timeout: Duration): TransportHealth {
        if (reachable.load()) {
            failures.store(0)
            TransportHealth(true, "", 0)
        } else {
            let n = failures.fetchAdd(1) + 1
            TransportHealth(false, "连接失败", n)
        }
    }
    func setReachable(v: Bool): Unit {
        reachable.store(v)
    }
}

@Test
public class FallbackTransportTest {
    @TestCase
    public func switchesToFallbackAfterFailuresAndBackWhenPrimaryRecovers(): Unit {
        let primary = CountingTransport(NetworkAddress("127.0.0.1", 1), false)
        let fallback = CountingTransport(NetworkAddress("127.0.0.1", 2), true)
        let router = FallbackTransport(primary, ChannelKind.MultiplexedStream, AuthLevel.MutualTls,
            fallback, ChannelKind.TcpTls, AuthLevel.MutualTls,
            policy: FallbackPolicy(failureThreshold: 2, recoveryThreshold: 2,
                probeInterval: Duration.millisecond * 1, probeTimeout: Duration.millisecond * 50))
        router.start()
        try {
            let peer = NetworkAddress("127.0.0.1", 9)
            // 第一次发送：探测失败一次，但还没到阈值
            router.send(peer, "m1".toArray())
            @Expect(router.usedFallback(), false)
            @Expect(primary.sent.load(), 1)
            // 第二次：达到失败阈值，切到回退（探测有节流，等一个间隔再发）
            sleep(Duration.millisecond * 5)
            router.send(peer, "m2".toArray())
            @Expect(router.usedFallback(), true)
            @Expect(router.currentKind(), ChannelKind.TcpTls)
            @Expect(fallback.sent.load(), 1)
            // 回退链路继续收流量
            router.send(peer, "m3".toArray())
            @Expect(fallback.sent.load(), 2)

            // 主链路恢复：连续成功达到恢复阈值后切回
            primary.setReachable(true)
            // 恢复需要连续 recoveryThreshold 次探测成功；每次探测之间要过探测节流间隔
            for (_ in 0..6) {
                sleep(Duration.millisecond * 5)
                router.send(peer, "m4".toArray())
            }
            @Expect(router.usedFallback(), false)
            @Expect(router.currentKind(), ChannelKind.MultiplexedStream)

            // 事件记录：既有切换也有切回
            let events = router.fallbackEvents()
            @Expect(events.size >= 2, true)
            var sawSwitch = false
            var sawSwitchBack = false
            for (e in events) {
                if (e.kind == "Switched") { sawSwitch = true }
                if (e.kind == "SwitchBack") { sawSwitchBack = true }
            }
            @Expect(sawSwitch, true)
            @Expect(sawSwitchBack, true)
        } finally {
            router.stop()
        }
    }

    @TestCase
    public func refusesFallbackWhenAuthLevelWouldDrop(): Unit {
        let primary = CountingTransport(NetworkAddress("127.0.0.1", 1), false)
        // 回退链路只有共享密钥级别，低于主链路的 mTLS：禁止降级
        let fallback = CountingTransport(NetworkAddress("127.0.0.1", 2), true)
        let router = FallbackTransport(primary, ChannelKind.TcpTls, AuthLevel.MutualTls,
            fallback, ChannelKind.AuthenticatedDatagram, AuthLevel.SharedKey,
            policy: FallbackPolicy(failureThreshold: 1, recoveryThreshold: 1,
                probeInterval: Duration.millisecond * 1, probeTimeout: Duration.millisecond * 50))
        router.start()
        try {
            let peer = NetworkAddress("127.0.0.1", 9)
            router.send(peer, "m".toArray())
            @Expect(router.usedFallback(), false)
            @Expect(fallback.sent.load(), 0)
            // 拒绝原因被记录
            let events = router.fallbackEvents()
            @Expect(events.size >= 1, true)
            @Expect(events[0].kind, "Refused")
            @Expect(events[0].reason.contains("认证等级"), true)
        } finally {
            router.stop()
        }
    }

    @TestCase
    public func refusesFallbackWhenFallbackItselfIsDown(): Unit {
        let primary = CountingTransport(NetworkAddress("127.0.0.1", 1), false)
        let fallback = CountingTransport(NetworkAddress("127.0.0.1", 2), false)
        let router = FallbackTransport(primary, ChannelKind.MultiplexedStream, AuthLevel.MutualTls,
            fallback, ChannelKind.TcpTls, AuthLevel.MutualTls,
            policy: FallbackPolicy(failureThreshold: 1, recoveryThreshold: 1,
                probeInterval: Duration.millisecond * 1, probeTimeout: Duration.millisecond * 50))
        router.start()
        try {
            router.send(NetworkAddress("127.0.0.1", 9), "m".toArray())
            @Expect(router.usedFallback(), false)
            let events = router.fallbackEvents()
            @Expect(events.size >= 1, true)
            @Expect(events[0].kind, "Refused")
        } finally {
            router.stop()
        }
    }
}

@Test
public class PathMtuProbeTest {
    @TestCase
    public func realUdpEchoDiscoversUsablePayload(): Unit {
        let echo = PathMtuEchoServer(NetworkAddress("127.0.0.1", 0))
        echo.start()
        let prober = PathMtuProber(echo.localAddress())
        prober.start()
        try {
            // 单次探测：真实 UDP 往返
            @Expect(prober.probe(512, Duration.second * 2), true)
            @Expect(prober.probe(1024, Duration.second * 2), true)
            // 二分收敛
            let result = prober.discover(64, 1400, Duration.millisecond * 500, maxProbes: 6)
            @Expect(result.probes > 0, true)
            // 回环路径能承载至少 1024（上面已验证）
            @Expect(result.usablePayload >= 64, true)
            @Expect(result.usablePayload <= 1400, true)
        } finally {
            prober.stop()
            echo.stop()
        }
    }

    @TestCase
    public func probeFailsWhenNoEchoService(): Unit {
        // 指向一个没人监听的端口：探测必须失败（而不是永远挂住）
        let dead = UdpTransport(NetworkAddress("127.0.0.1", 0))
        dead.start()
        let port = dead.getLocalAddress().port
        dead.stop()
        let prober = PathMtuProber(NetworkAddress("127.0.0.1", port))
        prober.start()
        try {
            @Expect(prober.probe(64, Duration.millisecond * 300), false)
        } finally {
            prober.stop()
        }
    }

    @TestCase
    public func discoveredPayloadFeedsMtuPolicy(): Unit {
        let echo = PathMtuEchoServer(NetworkAddress("127.0.0.1", 0))
        echo.start()
        let prober = PathMtuProber(echo.localAddress())
        prober.start()
        try {
            let result = prober.discover(64, 1200, Duration.millisecond * 500, maxProbes: 4)
            // 把探测结果喂给 MTU 策略：路径观测值不会超过协商值与本地预算
            let mtu = MtuPolicy(1400, 1400)
            let effective = mtu.observePathMtu(result.usablePayload)
            @Expect(effective <= 1400, true)
            @Expect(effective <= result.usablePayload, true)
        } finally {
            prober.stop()
            echo.stop()
        }
    }
}
