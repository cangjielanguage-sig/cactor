/*
 * CActor - 远程默认丢失可见（P1-17）
 *
 * remote 层拿不到 ActorSystem，无法自动接死信。独立使用 SimpleRemoteManager（不注册 onDropped）时，
 * 此前可靠消息被放弃只计数、没有任何日志。现在至少限速记 WARN，让部署能发现丢消息。
 * 这里验证：未订阅 onDropped 时，编码失败的可靠消息产生含"无死信订阅者"的 WARN。
 */
package cactor_tests.unit.remote_semantics

import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_core.message.{Message, StringMessage}
import cactor_foundation.logging.{LogLevel}
import cactor_foundation.network.{NetworkAddress, TransportProtocol}
import cactor_remote.*
import cactor_testkit.*

/** 没有注册任何 codec 的消息：编码阶段必然失败 */
class WarnNoCodecMessage <: Message {
    public func messageType(): String {
        "test.WarnNoCodecMessage"
    }
}

@Test
public class RemoteDropDefaultWarnTest {
    @TestCase
    public func droppedWithoutListenerLogsWarn(): Unit {
        let logs = LoggingTestKit.start(LogLevel.Warn)
        let manager = SimpleRemoteManager(NetworkAddress("127.0.0.1", 0), TransportProtocol.TCP)
        manager.start()
        try {
            // 未注册 onDropped；编码失败必然放弃，触发默认 WARN
            let target = manager.remoteActorOf(NetworkAddress("127.0.0.1", 65001), "nowhere")
            let result = manager.tryTellReliable(target, WarnNoCodecMessage())
            match (result) {
                case SerializationFailed(_) => ()
                case _ => @Fail("未注册 codec 的消息应返回 SerializationFailed")
            }
            logs.expectMessage(LogLevel.Warn, "无死信订阅者")
        } finally {
            manager.stop()
            logs.close()
        }
    }
}
