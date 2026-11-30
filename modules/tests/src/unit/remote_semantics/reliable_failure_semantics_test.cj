/*
 * CActor Remote - 可靠投递的失败语义（P0-3 / P0-4）
 *
 * - 编码失败（载荷没注册 codec、编解码器抛异常）重试也不会成功：立即放弃这一条、计数，
 *   不占未确认预算、不重发到 giveUp、不隔离对端；
 * - 连接失败（传输抛异常）保持原有语义：留在未确认队列里由重发任务重试；
 * - 准入失败（通道数 / 每通道未确认 / 节点级预算满）调用方可经 tryTellReliable 感知。
 * 等待一律用 awaitCondition，不睡固定时长。
 */
package cactor_tests.unit.remote_semantics

import std.collection.*
import std.sync.*
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_core.message.*
import cactor_foundation.network.{NetworkAddress, NetworkTransport}
import cactor_remote.*
import cactor_testkit.*

/** 记录发出的帧；failing 为 true 时模拟连接失败（send 抛异常） */
class FailureSemanticsWire <: NetworkTransport {
    let active = AtomicBool(false)
    let failing = AtomicBool(false)
    let sentFrames = AtomicInt64(0)
    let frames = ArrayList<Array<UInt8>>()
    let framesLock = Mutex()
    public func start(): Unit { active.store(true) }
    public func stop(): Unit { active.store(false) }
    public func isActive(): Bool { active.load() }
    public func getLocalAddress(): NetworkAddress { NetworkAddress("127.0.0.1", 1) }
    public func setDataHandler(_: (Array<UInt8>) -> Unit): Unit { () }
    public func send(_: NetworkAddress, data: Array<UInt8>): Unit {
        if (failing.load()) {
            throw Exception("模拟连接失败")
        }
        synchronized(framesLock) { frames.add(data) }
        sentFrames.fetchAdd(1)
    }

    /** 解出已发帧里的可靠信封 (通道 ID, 序号, 载荷类型) */
    func envelopes(): Array<(String, Int64, String)> {
        let copy = synchronized(framesLock) { frames.toArray() }
        let out = ArrayList<(String, Int64, String)>()
        for (f in copy) {
            let nm = NetworkMessageSerializer().deserialize(f)
            if (let Some(e) <- (nm.message as ReliableEnvelope)) {
                out.add((e.channelId, e.seq, e.payload.messageType()))
            }
        }
        out.toArray()
    }
}

/** 没有注册编解码器的载荷：任何一次编码都会失败 */
class UnregisteredReliablePayload <: Message {
    public func messageType(): String { "test.UnregisteredReliablePayload" }
}

/** 第 failFrom 次及之后的编码失败（模拟对端换代后编码不再可行），用来构造通道中段的编码失败 */
class FlakyReliablePayload <: Message {
    let text: String
    init(text: String) { this.text = text }
    public func messageType(): String { "test.FlakyReliablePayload" }
}

class FlakyReliableCodec <: MessageCodec {
    let encodes = AtomicInt64(0)
    let failFrom: Int64
    init(failFrom: Int64) { this.failFrom = failFrom }
    public func encode(message: Message): Array<UInt8> {
        let n = encodes.fetchAdd(1) + 1
        if (n >= failFrom) {
            throw IllegalStateException("编码器内部错误（第 ${n} 次）")
        }
        (message as FlakyReliablePayload).getOrThrow().text.toArray()
    }
    public func decode(payload: Array<UInt8>): Message {
        FlakyReliablePayload(String.fromUtf8(payload))
    }
}

func failureSettings(): RemotingSettings {
    RemotingSettings(Duration.second, 10.0, Duration.second * 10, Duration.millisecond * 20,
        Duration.millisecond * 5)
}

@Test
public class ReliableFailureSemanticsTest {
    let peer = NetworkAddress("127.0.0.1", 2)

    /** P0-3：没有编解码器的载荷不入未确认队列、不重发、不隔离对端 */
    @TestCase
    public func unencodablePayloadIsDroppedImmediatelyWithoutRetry(): Unit {
        let wire = FailureSemanticsWire()
        let m = nodeWith(wire, failureSettings())
        try {
            let target = m.remoteActorOf(peer, "sink")
            m.tellReliable(target, UnregisteredReliablePayload())
            @Expect(m.reliableDeliveryStats().unacked, 0)
            @Expect(m.reliableDeliveryStats().serializationFailed, 1)
            @Expect(m.reliableBudgetUsage().unacked, 0)
            // 后续正常消息照常走同一通道，序号从 1 开始（失败的那条没有占号）
            m.tellReliable(target, StringMessage("ok"))
            @Expect(awaitCondition(T5S, { => wire.envelopes().size >= 1 }), true)
            @Expect(wire.envelopes()[0][1], 1)
            // 等过若干个重发周期：失败的那条不会被重发
            @Expect(awaitCondition(T5S, { => m.reliableDeliveryStats().resent >= 3 }), true)
            @Expect(m.reliableDeliveryStats().serializationFailed, 1)
            @Expect(m.isQuarantined(peer), false)
            for (e in wire.envelopes()) {
                @Expect(e[2], "StringMessage")
            }
        } finally { m.stop() }
    }

    /** 连接失败保持原语义：消息留在未确认队列里，由重发任务重试，不计为编码失败 */
    @TestCase
    public func transportFailureKeepsMessageForRetry(): Unit {
        let wire = FailureSemanticsWire()
        wire.failing.store(true)
        let m = nodeWith(wire, failureSettings())
        try {
            m.tellReliable(m.remoteActorOf(peer, "sink"), StringMessage("later"))
            @Expect(m.reliableDeliveryStats().unacked, 1)
            @Expect(awaitCondition(T5S, { => m.reliableDeliveryStats().resent >= 2 }), true)
            @Expect(m.reliableDeliveryStats().unacked, 1)
            @Expect(m.reliableDeliveryStats().serializationFailed, 0)
            wire.failing.store(false)
            @Expect(awaitCondition(T5S, { => wire.envelopes().size >= 1 }), true)
            @Expect(wire.envelopes()[0][2], "StringMessage")
        } finally { m.stop() }
    }

    /**
     * 重发时才编码失败（通道中段）：只放弃那一条；其余未确认消息换新一代通道连续编号重发，
     * 接收端不会因为序号缺口把后续消息永远缓存
     */
    @TestCase
    public func midChannelEncodeFailureRenumbersRemainingMessages(): Unit {
        // 第 1、2 次编码成功（首发 + 第一次重发里的 b），第 3 次起失败
        let codec = FlakyReliableCodec(3)
        MessageCodecRegistry.register("test.FlakyReliablePayload", codec)
        let wire = FailureSemanticsWire()
        let m = nodeWith(wire, failureSettings())
        try {
            let target = m.remoteActorOf(peer, "sink")
            m.tellReliable(target, StringMessage("a"))
            m.tellReliable(target, FlakyReliablePayload("b"))
            m.tellReliable(target, StringMessage("c"))
            @Expect(m.reliableDeliveryStats().unacked, 3)
            @Expect(awaitCondition(T5S, { => m.reliableDeliveryStats().serializationFailed == 1 }), true)
            @Expect(m.reliableDeliveryStats().unacked, 2)
            @Expect(m.reliableBudgetUsage().unacked, m.reliableBudgetUsage().retainedUnacked)
            // 新一代通道里 a、c 以 1、2 连续编号
            @Expect(awaitCondition(T5S, { =>
                let es = wire.envelopes()
                let first = es[0][0]
                var renumbered = 0
                for (e in es) {
                    if (e[0] != first && e[2] == "StringMessage") {
                        renumbered++
                    }
                }
                renumbered >= 2
            }), true)
            let es = wire.envelopes()
            let first = es[0][0]
            let seqs = HashSet<Int64>()
            for (e in es) {
                if (e[0] != first) {
                    @Expect(e[2], "StringMessage")
                    seqs.add(e[1])
                }
            }
            @Expect(seqs.size, 2)
            @Expect(seqs.contains(1) && seqs.contains(2), true)
            @Expect(m.isQuarantined(peer), false)
        } finally {
            m.stop()
            MessageCodecRegistry.unregister("test.FlakyReliablePayload")
        }
    }

    /** P0-4：准入失败对调用方可见；Accepted 之外的结果都不会重发 */
    @TestCase
    public func tryTellReliableReportsEveryRejection(): Unit {
        let wire = FailureSemanticsWire()
        let s = failureSettings().withLimits(2, Duration.hour).withChannelLimits(2, 2).withNodeBudget(3, 100)
        let m = nodeWith(wire, s)
        try {
            let a = m.remoteActorOf(peer, "a")
            @Expect(m.tryTellReliable(a, StringMessage("1")).isAccepted(), true)
            // 编码失败同样返回给调用方，且不占预算（准入在编码之前：预算满时先报预算）
            match (m.tryTellReliable(a, UnregisteredReliablePayload())) {
                case SerializationFailed(_) => ()
                case other => @Fail("应为 SerializationFailed，实际 ${other}")
            }
            @Expect(m.tryTellReliable(a, StringMessage("2")).isAccepted(), true)
            // 每通道未确认上限
            match (m.tryTellReliable(a, StringMessage("3"))) {
                case ChannelFull(n) => @Expect(n, 2)
                case other => @Fail("应为 ChannelFull，实际 ${other}")
            }
            let b = m.remoteActorOf(peer, "b")
            @Expect(m.tryTellReliable(b, StringMessage("4")).isAccepted(), true)
            // 节点级预算（3 条）
            match (m.tryTellReliable(b, StringMessage("5"))) {
                case NodeBudgetExhausted(n) => @Expect(n, 3)
                case other => @Fail("应为 NodeBudgetExhausted，实际 ${other}")
            }
            // 通道数量上限（已有 a、b 两个通道）
            match (m.tryTellReliable(m.remoteActorOf(peer, "c"), StringMessage("6"))) {
                case ChannelLimitReached(n) => @Expect(n, 2)
                case other => @Fail("应为 ChannelLimitReached，实际 ${other}")
            }
            let stats = m.reliableDeliveryStats()
            @Expect(stats.unacked, 3)
            @Expect(stats.overflowDropped, 3)
            @Expect(stats.nodeBudgetDropped, 1)
            @Expect(m.reliableBudgetUsage().unacked, 3)
        } finally { m.stop() }
    }

    /** Unit 版本保持兼容：编码失败与准入失败都不抛异常，只计数 */
    @TestCase
    public func tellReliableStaysNonThrowingOnRejection(): Unit {
        let m = nodeWith(FailureSemanticsWire(), failureSettings().withLimits(1, Duration.hour))
        try {
            let a = m.remoteActorOf(peer, "a")
            m.tellReliable(a, UnregisteredReliablePayload())
            m.tellReliable(a, StringMessage("1"))
            m.tellReliable(a, StringMessage("2"))
            @Expect(m.reliableDeliveryStats().serializationFailed, 1)
            @Expect(m.reliableDeliveryStats().overflowDropped, 1)
            @Expect(m.reliableDeliveryStats().unacked, 1)
        } finally { m.stop() }
    }
}
