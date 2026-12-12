/*
 * 网络传输测试：基于本机回环地址的真实 TCP / UDP 收发
 */
package cactor_foundation.network

import std.sync.*
import std.time.*
import std.collection.*
import std.convert.*
import std.unittest.*
import std.unittest.testmacro.*

func waitUntil(timeout: Duration, cond: () -> Bool): Bool {
    let deadline = MonoTime.now() + timeout
    while (MonoTime.now() < deadline) {
        if (cond()) {
            return true
        }
        sleep(Duration.millisecond * 2)
    }
    cond()
}

func bytesOf(s: String): Array<UInt8> {
    s.toArray()
}

@Test
public class TransportTest {
    @TestCase
    func addressParsing(): Unit {
        let a = NetworkAddress.parse("10.0.0.5:2552")
        @Expect(a.host, "10.0.0.5")
        @Expect(a.port, 2552)
        @ExpectThrows[IllegalArgumentException](NetworkAddress.parse("no-port"))
        @ExpectThrows[IllegalArgumentException](NetworkAddress.parse("host:99999"))
    }

    @TestCase
    func frameEncoding(): Unit {
        let frame = encodeFrame(bytesOf("abc"))
        @Expect(frame.size, 7)
        @Expect(decodeLength(frame[0..4]), 3)
        @Expect(String.fromUtf8(frame[4..]), "abc")
    }

    @TestCase
    func tcpRoundTripAndLargeFrames(): Unit {
        let server = TcpTransport(NetworkAddress("127.0.0.1", 0))
        let received = ArrayList<Array<UInt8>>()
        let lock = Mutex()
        server.setDataHandler({ data => synchronized(lock) { received.add(data) } })
        server.start()
        let client = TcpTransport(NetworkAddress("127.0.0.1", 0))
        client.start()
        let target = server.getLocalAddress()
        @Expect(target.port > 0, true)

        client.send(target, bytesOf("hello"))
        client.send(target, Array<UInt8>())  // 空帧
        let big = Array<UInt8>(1024 * 1024, { i => UInt8(i % 251) })
        client.send(target, big)
        @Expect(waitUntil(Duration.second * 5, { => synchronized(lock) { received.size == 3 } }), true)
        let got = synchronized(lock) { received.toArray() }
        @Expect(String.fromUtf8(got[0]), "hello")
        @Expect(got[1].size, 0)
        @Expect(got[2].size, big.size)
        var same = true
        for (i in 0..big.size) {
            if (got[2][i] != big[i]) {
                same = false
                break
            }
        }
        @Expect(same, true)
        @Expect(server.getFramesReceived(), 3)
        client.stop()
        server.stop()
        @Expect(server.isActive(), false)
    }

    @TestCase
    func tcpConcurrentSendersPreserveFrames(): Unit {
        let server = TcpTransport(NetworkAddress("127.0.0.1", 0))
        let count = AtomicInt64(0)
        let bytes = AtomicInt64(0)
        server.setDataHandler({ data =>
            count.fetchAdd(1)
            bytes.fetchAdd(data.size)
        })
        server.start()
        let client = TcpTransport(NetworkAddress("127.0.0.1", 0))
        client.start()
        let target = server.getLocalAddress()
        let futures = ArrayList<Future<Unit>>()
        for (t in 0..8) {
            futures.add(spawn {
                for (i in 0..250) {
                    client.send(target, Array<UInt8>(100, repeat: UInt8(t)))
                }
            })
        }
        for (f in futures) {
            f.get()
        }
        @Expect(waitUntil(Duration.second * 10, { => count.load() == 2000 }), true)
        @Expect(bytes.load(), 200_000)
        client.stop()
        server.stop()
    }

    @TestCase
    func tcpCoalescesWritesAndKeepsPerSenderOrder(): Unit {
        let a = TcpTransport(NetworkAddress("127.0.0.1", 0))
        let b = TcpTransport(NetworkAddress("127.0.0.1", 0))
        let lock = Mutex()
        let got = ArrayList<String>()
        b.setDataHandler({ data =>
            let text = String.fromUtf8(data)
            synchronized(lock) { got.add(text) }
        })
        a.start()
        b.start()
        let senders = 4
        let perSender = 20000
        let futures = ArrayList<Future<Unit>>()
        for (t in 0..senders) {
            futures.add(spawn {
                for (i in 0..perSender) {
                    a.send(b.getLocalAddress(), bytesOf("${t}:${i}"))
                }
            })
        }
        for (f in futures) {
            f.get()
        }
        let total = senders * perSender
        @Expect(waitUntil(Duration.second * 20, { => synchronized(lock) { got.size } == total }), true)
        // 每个发送方的帧按发送顺序到达
        let next = Array<Int64>(senders, repeat: 0)
        var ordered = true
        for (text in synchronized(lock) { got.toArray() }) {
            let parts = text.split(":")
            let t = Int64.parse(parts[0])
            let i = Int64.parse(parts[1])
            if (i != next[t]) {
                ordered = false
            }
            next[t] = i + 1
        }
        @Expect(ordered, true)
        // 合并写：系统调用次数明显少于帧数
        @Expect(a.getSocketWrites() < a.getFramesSent(), true)
        a.stop()
        b.stop()
    }

    @TestCase
    func tcpReconnectsAfterPeerRestart(): Unit {
        let count = AtomicInt64(0)
        let server1 = TcpTransport(NetworkAddress("127.0.0.1", 0))
        server1.setDataHandler({ _ => count.fetchAdd(1) })
        server1.start()
        let port = server1.getLocalAddress().port
        let client = TcpTransport(NetworkAddress("127.0.0.1", 0))
        client.start()
        client.send(NetworkAddress("127.0.0.1", port), bytesOf("one"))
        @Expect(waitUntil(Duration.second * 5, { => count.load() == 1 }), true)
        server1.stop()
        sleep(Duration.millisecond * 50)

        // 同一端口重新启动对端，发送方应自动丢弃旧连接并重连
        let server2 = TcpTransport(NetworkAddress("127.0.0.1", port))
        server2.setDataHandler({ _ => count.fetchAdd(1) })
        server2.start()
        var delivered = false
        for (_ in 0..5) {
            try {
                client.send(NetworkAddress("127.0.0.1", port), bytesOf("two"))
                if (waitUntil(Duration.second, { => count.load() >= 2 })) {
                    delivered = true
                    break
                }
            } catch (_: Exception) {
                sleep(Duration.millisecond * 50)
            }
        }
        @Expect(delivered, true)
        client.stop()
        server2.stop()
    }

    @TestCase
    func tcpSendToClosedPortDropsWithoutThrowing(): Unit {
        let probe = TcpTransport(NetworkAddress("127.0.0.1", 0))
        probe.start()
        let deadPort = probe.getLocalAddress().port
        probe.stop()
        let client = TcpTransport(NetworkAddress("127.0.0.1", 0), Duration.millisecond * 500)
        client.start()
        // E40：send 只入队，连接失败在写线程里发生，帧被丢弃并计数，不抛异常（与 Akka 的 tell 一致）
        var threw = false
        try {
            client.send(NetworkAddress("127.0.0.1", deadPort), bytesOf("x"))
        } catch (_: Exception) {
            threw = true
        }
        @Expect(threw, false)
        @Expect(waitUntil(Duration.second * 5, { => client.getSendFailures() == 1 }), true)
        @Expect(client.getConnectFailures() >= 1, true)
        client.stop()
        // 未启动时发送直接失败
        @ExpectThrows[IllegalStateException](client.send(NetworkAddress("127.0.0.1", deadPort), bytesOf("x")))
    }

    @TestCase
    func udpSourcesAndRestart(): Unit {
        for (host in ["127.0.0.1", "::1"]) {
            let bind = NetworkAddress(host, 0)
            let server: DatagramPort = UdpTransport(bind)
            let first = UdpTransport(bind)
            let second = UdpTransport(bind)
            let legacy = AtomicInt64(0)
            let lock = Mutex()
            let packets = ArrayList<DatagramReceived>()
            server.setDataHandler({ _ => legacy.fetchAdd(1); () })
            server.setDatagramHandler({ packet => synchronized(lock) { packets.add(packet) } })
            try {
                server.start()
                server.start()
                first.start()
                second.start()
                let target = server.getLocalAddress()
                @Expect(target.host, host)
                @Expect(target.port > 0)
                let before = MonoTime.now()
                for (sender in [first, second]) {
                    let index = synchronized(lock) { packets.size }
                    sender.send(target, [42u8])
                    @Assert(waitUntil(Duration.second * 3, { => synchronized(lock) { packets.size > index } }))
                    let packet = synchronized(lock) { packets[index] }
                    @Expect(packet.remote.toString(), sender.getLocalAddress().toString())
                    @Expect(packet.local.toString(), target.toString())
                    @Expect(packet.receivedMono >= before)
                    @Expect(packet.payload[0], 42u8)
                    @Expect(packet.truncated.isNone())
                }
                @Expect(first.getLocalAddress().port != second.getLocalAddress().port)
                @ExpectThrows[IllegalArgumentException](first.send(target, Array<UInt8>()))
                first.send(target, [99u8])
                @Assert(waitUntil(Duration.second * 3, { => synchronized(lock) { packets.size == 3 } }))
                @Expect(synchronized(lock) { packets[2].payload[0] }, 99u8)
                @Expect(synchronized(lock) { packets[0].payload[0] }, 42u8)
                @Expect(legacy.load(), 0)
                server.stop()
                server.stop()
                @Expect(!server.isActive())
                @ExpectThrows[IllegalStateException](server.send(target, [1u8]))
                server.setDataHandler({ _ => server.stop(); legacy.fetchAdd(1); () })
                server.start()
                first.send(server.getLocalAddress(), [7u8])
                @Assert(waitUntil(Duration.second * 3, { => legacy.load() == 1 }))
                @Expect(synchronized(lock) { packets.size }, 3)
            } finally {
                server.stop()
                first.stop()
                second.stop()
            }
        }
    }

    @TestCase
    func udpBindRetry(): Unit {
        let owner = UdpTransport(NetworkAddress("127.0.0.1", 0))
        owner.start()
        let retry = UdpTransport(owner.getLocalAddress())
        try {
            @ExpectThrows[Exception](retry.start())
            @Expect(!retry.isActive())
            owner.stop()
            retry.start()
            @Expect(retry.isActive())
        } finally {
            owner.stop()
            retry.stop()
        }
    }

    @TestCase
    func udpDatagrams(): Unit {
        let server = UdpTransport(NetworkAddress("127.0.0.1", 0))
        let received = AtomicInt64(0)
        let lastSize = AtomicInt64(0)
        server.setDataHandler({ data =>
            lastSize.store(data.size)
            received.fetchAdd(1)
        })
        server.start()
        let client = UdpTransport(NetworkAddress("127.0.0.1", 0))
        client.start()
        // 回环地址上丢包概率极低，逐个发送并等待
        for (i in 0..20) {
            client.send(server.getLocalAddress(), Array<UInt8>(i + 1, repeat: 1))
            waitUntil(Duration.second, { => received.load() == i + 1 })
        }
        @Expect(received.load(), 20)
        @Expect(lastSize.load(), 20)
        @ExpectThrows[IllegalArgumentException](client.send(server.getLocalAddress(), Array<UInt8>(70000, repeat: 0)))
        client.stop()
        server.stop()
    }
}
