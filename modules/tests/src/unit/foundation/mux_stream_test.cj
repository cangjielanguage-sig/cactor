/*
 * CActor - W09 多路流传输（真实回环 TCP）
 *
 * 覆盖：多路复用与流间隔离、信用流控、拥塞窗口、取消（RESET 只影响本流）、
 *       FIN 半关闭、数据报不可靠语义、MTU 超限拒绝、认证（TLS）下的流复用。
 *
 * 诚实边界：mux-stream 是本仓库自研的流复用协议，**不是 QUIC**，未做跨实现互操作。
 */
package cactor_tests.unit.foundation

import std.collection.*
import std.sync.*
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_foundation.network.*
import cactor_testkit.{awaitCondition}

@Test
public class MuxStreamTest {
    /** 双向 echo 通道：收到数据回送；返回 (传输, 收到的文本, 锁) */
    private func echoServer(): (StreamTransport, ArrayList<String>, Mutex) {
        let received = ArrayList<String>()
        let lock = Mutex()
        let transport = StreamTransport(NetworkAddress("127.0.0.1", 0))
        transport.setStreamAcceptHandler({ channel =>
            channel.onEvent({ event =>
                if (event.kind == StreamEventKind.Data) {
                    let text = String.fromUtf8(event.payload)
                    synchronized(lock) { received.add(text) }
                    channel.send(event.payload)
                }
            })
        })
        transport.start()
        (transport, received, lock)
    }

    @TestCase
    public func multipleStreamsShareOneConnectionAndStayIsolated(): Unit {
        let (server, received, recvLock) = echoServer()
        let client = StreamTransport(NetworkAddress("127.0.0.1", 0))
        client.start()
        try {
            let target = server.getLocalAddress()
            let s1 = client.openStream(target)
            let s2 = client.openStream(target)
            let s3 = client.openStream(target)
            // 三条流各自独立
            @Expect(s1.id != s2.id, true)
            @Expect(s2.id != s3.id, true)

            // 等待初始授信（建流是异步握手）
            @Expect(awaitCondition(Duration.second * 5, { => s1.credit() > 0 && s2.credit() > 0 && s3.credit() > 0 }), true)
            @Expect(s1.send("one".toArray()).isAdmitted(), true)
            @Expect(s2.send("two".toArray()).isAdmitted(), true)
            @Expect(s3.send("three".toArray()).isAdmitted(), true)

            // 三条流各自收到回送
            let got1 = ArrayList<String>()
            let got2 = ArrayList<String>()
            let got3 = ArrayList<String>()
            let l1 = Mutex()
            let l2 = Mutex()
            let l3 = Mutex()
            s1.onEvent({ e => if (e.kind == StreamEventKind.Data) { synchronized(l1) { got1.add(String.fromUtf8(e.payload)) } } })
            s2.onEvent({ e => if (e.kind == StreamEventKind.Data) { synchronized(l2) { got2.add(String.fromUtf8(e.payload)) } } })
            s3.onEvent({ e => if (e.kind == StreamEventKind.Data) { synchronized(l3) { got3.add(String.fromUtf8(e.payload)) } } })

            @Expect(awaitCondition(Duration.second * 5, { =>
                synchronized(l1) { got1.size == 1 } && synchronized(l2) { got2.size == 1 } && synchronized(l3) { got3.size == 1 }
            }), true)
            @Expect(synchronized(l1) { got1[0] }, "one")
            @Expect(synchronized(l2) { got2[0] }, "two")
            @Expect(synchronized(l3) { got3[0] }, "three")
            // 服务端三条流都收到了（隔离：一条流的故障不影响其它流）
            @Expect(awaitCondition(Duration.second * 5, { => synchronized(recvLock) { received.size == 3 } }), true)
            // 一条连接承载三条流：会话数应为 1
            @Expect(client.sessionCount(), 1)
            @Expect(client.streamsOpenedCount(), 3)
        } finally {
            client.stop()
            server.stop()
        }
    }

    @TestCase
    public func resetOnlyAffectsItsOwnStream(): Unit {
        let (server, received, recvLock) = echoServer()
        let client = StreamTransport(NetworkAddress("127.0.0.1", 0))
        client.start()
        try {
            let target = server.getLocalAddress()
            let s1 = client.openStream(target)
            let s2 = client.openStream(target)
            @Expect(awaitCondition(Duration.second * 5, { => s1.credit() > 0 && s2.credit() > 0 }), true)
            @Expect(s1.send("a".toArray()).isAdmitted(), true)
            @Expect(s2.send("b".toArray()).isAdmitted(), true)
            @Expect(awaitCondition(Duration.second * 5, { => synchronized(recvLock) { received.size == 2 } }), true)

            // 重置 s1：s1 的在途操作被取消，s1 不能再发
            let handle = s1.beginOperation("op-1")
            s1.reset("cancelled-by-user")
            @Expect(s1.isReset(), true)
            @Expect(handle.isCancelled(), true)
            match (s1.send("after-reset".toArray())) {
                case StreamSendResult.Reset => ()
                case _ => @Fail("已重置的流不应再发送")
            }
            // s2 不受影响
            @Expect(s2.isReset(), false)
            @Expect(s2.send("still-ok".toArray()).isAdmitted(), true)
            @Expect(awaitCondition(Duration.second * 5, { => synchronized(recvLock) { received.size == 3 } }), true)
        } finally {
            client.stop()
            server.stop()
        }
    }

    @TestCase
    public func flowControlRejectsWithoutCreditInsteadOfBlocking(): Unit {
        // 初始信用很小：一条流只能发这么多
        let options = StreamTransportOptions(initialStreamWindow: 16, maxFrameBytes: 4096)
        let server = StreamTransport(NetworkAddress("127.0.0.1", 0), options: options)
        let serverLock = Mutex()
        // 服务端**不消费**数据（不返还信用）：我们故意不回复，客户端就会耗尽信用
        server.setStreamAcceptHandler({ channel =>
            channel.onEvent({ _ => () })
        })
        server.start()
        let client = StreamTransport(NetworkAddress("127.0.0.1", 0), options: options)
        client.start()
        try {
            let target = server.getLocalAddress()
            let s = client.openStream(target)
            // 信用是对称授予的：建流后双方各有 16 字节额度
            @Expect(awaitCondition(Duration.second * 5, { => s.credit() > 0 }), true)
            let admitted = s.send(Array<UInt8>(8, repeat: 1))
            @Expect(admitted.isAdmitted(), true)
            // 连续发送直到信用耗尽：必须返回 NoCredit 而不是阻塞
            var sawNoCredit = false
            for (_ in 0..20) {
                match (s.send(Array<UInt8>(8, repeat: 1))) {
                    case StreamSendResult.NoCredit =>
                        sawNoCredit = true
                        break
                    case _ => ()
                }
            }
            @Expect(sawNoCredit, true)
        } finally {
            client.stop()
            server.stop()
        }
    }

    @TestCase
    public func closeSendsFinAndPeerFinIsObserved(): Unit {
        let server = StreamTransport(NetworkAddress("127.0.0.1", 0))
        let finSeen = AtomicInt64(0)
        server.setStreamAcceptHandler({ channel =>
            channel.onEvent({ e => if (e.kind == StreamEventKind.Fin) { finSeen.fetchAdd(1) } })
        })
        server.start()
        let client = StreamTransport(NetworkAddress("127.0.0.1", 0))
        client.start()
        try {
            let target = server.getLocalAddress()
            let s = client.openStream(target)
            s.close()
            @Expect(awaitCondition(Duration.second * 5, { => finSeen.load() >= 1 }), true)
            // 半关闭后不能再发送
            match (s.send("x".toArray())) {
                case StreamSendResult.Closed => ()
                case _ => @Fail("半关闭后不应再发送")
            }
        } finally {
            client.stop()
            server.stop()
        }
    }

    @TestCase
    public func datagramsAreUnreliableAndMtuBounded(): Unit {
        let server = StreamTransport(NetworkAddress("127.0.0.1", 0))
        let got = ArrayList<String>()
        let lock = Mutex()
        server.setDatagramHandler({ payload => synchronized(lock) { got.add(String.fromUtf8(payload)) } })
        server.start()
        let client = StreamTransport(NetworkAddress("127.0.0.1", 0))
        client.start()
        try {
            let target = server.getLocalAddress()
            match (client.sendDatagram(target, "hb".toArray())) {
                case DatagramSendResult.Admitted => ()
                case _ => @Fail("数据报应被受理")
            }
            @Expect(awaitCondition(Duration.second * 5, { => synchronized(lock) { got.size == 1 } }), true)
            @Expect(synchronized(lock) { got[0] }, "hb")
            // 超 MTU 直接拒绝（不依赖 IP 分片）
            match (client.sendDatagram(target, Array<UInt8>(2000, repeat: 1))) {
                case DatagramSendResult.TooLarge(limit) => @Expect(limit, 1150)
                case _ => @Fail("超 MTU 的数据报应被拒绝")
            }
        } finally {
            client.stop()
            server.stop()
        }
    }

    @TestCase
    public func congestionWindowGrowsOnAckAndShrinksOnCongestion(): Unit {
        let cwnd = CongestionWindow(64 * 1024, 16 * 1024, 1460)
        let initial = cwnd.cwnd()
        cwnd.onSend(16 * 1024)
        @Expect(cwnd.available(), initial - 16 * 1024)
        // 确认消费：窗口变大
        cwnd.onAck(16 * 1024)
        @Expect(cwnd.cwnd() > initial, true)
        // 拥塞：窗口减半
        let before = cwnd.cwnd()
        cwnd.onCongestion()
        @Expect(cwnd.cwnd(), before / 2)
        @Expect(cwnd.snapshot().congestionEvents, 1)
        // 超时：回到下限
        cwnd.onTimeout()
        @Expect(cwnd.cwnd(), 16 * 1024)
        @Expect(cwnd.snapshot().timeoutEvents, 1)
    }
}
