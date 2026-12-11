/*
 * Copyright (c) 2024. All rights reserved.
 * CActor - R8 测试：Prometheus 指标导出
 */
package cactor_tests.unit.observability

import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_core.actor.{Actor, ActorRef, ActorContext}
import cactor_core.message.{Message, MessageResult, StringMessage, TerminatedMessage}
import cactor_runtime.{escapePrometheusLabel}
import cactor_testkit.*

class Sink <: Actor {
    public prop name: String { get() { "sink" } }
    public prop description: String { get() { "sink" } }
    public func receive(message: Message, context: ActorContext): MessageResult {
        match (message) {
            case s: StringMessage where s.getContent() == "boom" => throw Exception("boom")
            case _: StringMessage => MessageResult.Handled
            case _ => MessageResult.Unhandled
        }
    }
}

func lineValue(text: String, prefix: String): Option<String> {
    for (line in text.split("\n")) {
        if (line.startsWith(prefix + " ")) {
            return Some(line[(prefix.size + 1)..])
        }
    }
    None<String>
}

@Test
public class PrometheusTest {
    @TestCase
    public func testRuntimeAndPerActorMetrics(): Unit {
        let kit = ActorTestKit("prom")
        let a = kit.actorOf({ => Sink() }, "sink")
        for (_ in 0..5) {
            a << StringMessage("x")
        }
        let key = "cactor_actor_processed_total{system=\"prom\",path=\"/user/sink\"}"
        @Expect(awaitCondition(Duration.second * 3, { => lineValue(kit.system.metricsText(true), key) == Some("5") }), true)
        let text = kit.system.metricsText(true)
        @Expect(text.contains("# TYPE cactor_actors_live gauge"), true)
        @Expect(text.contains("# TYPE cactor_dead_letters_total counter"), true)
        @Expect(lineValue(text, "cactor_actor_processed_total{system=\"prom\",path=\"/user/sink\"}") ?? "", "5")
        @Expect(lineValue(text, "cactor_actor_mailbox_size{system=\"prom\",path=\"/user/sink\"}") ?? "", "0")
        // 每个样本行都符合 name{labels} value 或 name value 格式
        for (line in text.split("\n")) {
            if (line.isEmpty() || line.startsWith("#")) {
                continue
            }
            @Expect(line.split(" ").size >= 2, true)
        }
        let compact = kit.system.metricsText(false)
        @Expect(compact.contains("cactor_actor_processed_total"), false)
        kit.shutdown()
    }

    @TestCase
    public func testLabelEscaping(): Unit {
        @Expect(escapePrometheusLabel("a\"b\\c\nd"), "a\\\"b\\\\c\\nd")
    }

    /**
     * P2-18：runtime 侧死信 / 未处理消息有 Prometheus 出口。
     * publishDeadLetter → 死信计数；Actor 返回 Unhandled → 未处理消息计数；两者都出现在指标文本里。
     */
    @TestCase
    public func testDeadLetterAndUnhandledMetrics(): Unit {
        let kit = ActorTestKit("prom-dl")
        let before = kit.system.deadLetterCount()
        kit.system.publishDeadLetter(StringMessage("lost"), "/user/nowhere")
        @Expect(awaitCondition(Duration.second * 3, { => kit.system.deadLetterCount() > before }), true)
        // 触发 unhandled：发送一个 Sink 不处理的消息类型（非 StringMessage 的 Message）
        let a = kit.actorOf({ => Sink() }, "sink")
        a << TerminatedMessage("/user/sink", "test")
        @Expect(awaitCondition(Duration.second * 3, { => kit.system.unhandledCount() > 0 }), true)
        let text = kit.system.metricsText(true)
        @Expect(text.contains("# TYPE cactor_dead_letters_total counter"), true)
        @Expect(text.contains("# TYPE cactor_unhandled_messages_total counter"), true)
        @Expect(lineValue(text, "cactor_dead_letters_total") ?? "", "${before + 1}")
        kit.shutdown()
    }
}
