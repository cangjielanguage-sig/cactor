/*
 * P1-17：远程丢消息默认进入系统死信
 *
 * 独立使用 remote（不启动 cluster）时，可靠消息被放弃此前只能靠日志/计数器发现。
 * 现在 runtime 启动时经 core.ProcessDeadLetterSink 注册进程级 sink，remote 无显式 onDropped 时
 * 把被放弃的消息交给它，进入本系统死信（subscribeDeadLetters 可见）。没有 sink 时退回限速 WARN。
 *
 * 注意：本用例依赖进程级注册点，启动真实 ActorSystem 会占用它；用 try/finally 关闭系统并在
 * 用例末尾调用 ProcessDeadLetterSink.reset()，避免影响同进程其他用例。
 */
package cactor_tests.unit.remote_semantics

import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_core.message.{Message, StringMessage, ProcessDeadLetterSink}
import cactor.api.{CActorSystem, CActorSystemFactory}
import cactor_foundation.network.{NetworkAddress, TransportProtocol}
import cactor_remote.*
import cactor_testkit.*

/** 没有注册任何 codec 的消息：编码阶段必然失败 */
class SinkNoCodecMessage <: Message {
    public func messageType(): String {
        "test.SinkNoCodecMessage"
    }
}

@Test
public class RemoteDeadLetterSinkTest {
    /** runtime 启动后注册进程级 sink：remote 无 onDropped 时，编码失败的可靠消息进入系统死信 */
    @TestCase
    public func droppedMessageReachesSystemDeadLettersByDefault(): Unit {
        // CActorSystem 构造即启动 runtime，后者注册了进程级死信 sink
        let system = CActorSystemFactory.create("dl-sink-default")
        let manager = SimpleRemoteManager(NetworkAddress("127.0.0.1", 0), TransportProtocol.TCP)
        manager.start()
        let seen = EventRecorder()
        try {
            system.subscribeDeadLetters({ m, path => seen.record(path) })
            // 不注册 onDropped：编码失败必然放弃，应经进程级 sink 进入系统死信
            let target = manager.remoteActorOf(NetworkAddress("127.0.0.1", 65001), "nowhere-sink")
            let result = manager.tryTellReliable(target, SinkNoCodecMessage())
            match (result) {
                case SerializationFailed(_) => ()
                case _ => @Fail("未注册 codec 的消息应返回 SerializationFailed")
            }
            @Expect(awaitCondition(Duration.second * 5, { =>
                var hit = false
                for (e in seen.snapshot()) {
                    if (e.contains("nowhere-sink")) {
                        hit = true
                    }
                }
                hit
            }), true)
        } finally {
            manager.stop()
            system.terminate()
            ProcessDeadLetterSink.reset()
        }
    }

    /** 显式 onDropped 优先于进程级 sink：注册后不再走系统死信，由监听者自行处理 */
    @TestCase
    public func explicitListenerTakesPrecedence(): Unit {
        let system = CActorSystemFactory.create("dl-sink-explicit")
        let manager = SimpleRemoteManager(NetworkAddress("127.0.0.1", 0), TransportProtocol.TCP)
        manager.start()
        let seen = EventRecorder()
        let explicit = EventRecorder()
        try {
            system.subscribeDeadLetters({ m, path => seen.record(path) })
            manager.onDropped({ ev => explicit.record(ev.target) })
            let target = manager.remoteActorOf(NetworkAddress("127.0.0.1", 65001), "nowhere-explicit")
            let result = manager.tryTellReliable(target, SinkNoCodecMessage())
            match (result) {
                case SerializationFailed(_) => ()
                case _ => @Fail("未注册 codec 的消息应返回 SerializationFailed")
            }
            @Expect(awaitCondition(Duration.second * 5, { => explicit.size() > 0 }), true)
            // 显式监听已消费，不应再进系统死信
            @Expect(seen.size(), 0)
        } finally {
            manager.stop()
            system.terminate()
            ProcessDeadLetterSink.reset()
        }
    }
}
