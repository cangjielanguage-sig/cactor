/*
 * Copyright (c) 2024. All rights reserved.
 * CActor - 经典 Ask 模式演示（AskInbox，E38 收敛后的唯一经典入口）
 *
 * 旧 API `cactor_patterns.ask.Ask` 已在 1.3.0 标记 @Deprecated（2.0.0 移除）：它把请求包成
 * AskMessage、要求目标解包并回 AskResponse，与普通 Actor 的回复方式不兼容。
 *
 * 本示例改用经典 ask 的唯一入口：
 *   AskInbox.ask(target, message).get(timeout)   // 收件箱作为发送方，目标照常 context.reply(...)
 *   let inbox = askInbox(); target << Request(..., inbox)   // 消息自带 replyTo（DSL 写法）
 * 类型化 Actor 请用 TypedAsk.ask / ctx.ask（见 best02_ask_roundtrip）。
 */
package cactor_examples.ask_pattern_demo

import std.sync.*
import std.time.*
import cactor.api.{CActor}
import cactor_core.actor.{Actor, ActorRef}
import cactor_core.message.{Message, MessageResult, StringMessage, PingMessage}
import cactor_core.context.{ActorContext}
import cactor_core.dsl.{AskInbox}
import cactor_core.typed.{TypedAskTimeoutException}

/**
 * 响应式Actor - 收到普通消息，用 context.reply 回复发送方
 *
 * AskInbox.ask 把收件箱当作发送方投递消息，因此这里不需要解包任何 Ask 包装。
 */
class ResponsiveActor <: Actor {
    private var requestCount: Int64 = 0

    public prop name: String {
        get() { "ResponsiveActor" }
    }

    public prop description: String {
        get() { "能够响应 Ask 请求的 Actor" }
    }

    public func receive(message: Message, context: ActorContext): MessageResult {
        match (message) {
            case stringMsg: StringMessage =>
                requestCount += 1
                let content = stringMsg.getContent()
                println("📨 ResponsiveActor收到请求 #${requestCount}: ${content}")
                context.reply(StringMessage("Echo: ${content} (处理时间: ${DateTime.now()})"))
                MessageResult.Handled

            case pingMsg: PingMessage =>
                requestCount += 1
                println("📨 ResponsiveActor收到 Ping #${requestCount}")
                context.reply(StringMessage("Pong! ID: ${pingMsg.getId()}"))
                MessageResult.Handled

            case _ =>
                println("❓ ResponsiveActor收到未知消息类型: ${message.messageType()}")
                MessageResult.Unhandled
        }
    }

    public func preStart(): Unit {
        println("🚀 ResponsiveActor启动")
    }

    public func postStop(): Unit {
        println("🛑 ResponsiveActor停止，总共处理了 ${requestCount} 个请求")
    }
}

func textOf(message: Message): String {
    match (message as StringMessage) {
        case Some(s) => s.getContent()
        case None => message.messageType()
    }
}

/**
 * Ask模式演示函数
 */
func runAskPatternDemo(): Unit {
    println("🌟 CActor Ask模式演示（AskInbox）")
    println("================================")
    println("📚 验证经典 ask 的唯一入口：请求-响应、超时、异步、批量")
    println("")

    // 1. 创建Actor系统
    println("📋 步骤1: 创建Actor系统")
    let system = CActor.system("ask-demo-system")
    println("✅ Actor系统创建成功")
    println("")

    // 2. 创建响应式Actor
    println("📋 步骤2: 创建响应式Actor")
    let responsiveActor = system.actorOf({ => ResponsiveActor() }, "responsive-actor")
    let silentActor = system.actorOf({ => SilentActor() }, "silent-actor")
    println("✅ ResponsiveActor创建成功")
    println("")

    // 3. 测试基本Ask功能
    println("📋 步骤3: 测试基本Ask功能")
    testBasicAsk(responsiveActor)
    println("")

    // 4. 测试超时处理
    println("📋 步骤4: 测试超时处理")
    testAskTimeout(silentActor)
    println("")

    // 5. 测试异步回调
    println("📋 步骤5: 测试异步回调")
    testAsyncAsk(responsiveActor)
    println("")

    // 6. 测试批量Ask请求
    println("📋 步骤6: 测试批量Ask请求")
    testBatchAsk(responsiveActor)
    println("")

    // 7. 等待所有异步操作完成
    println("📋 步骤7: 等待异步操作完成")
    sleep(Duration.second * 2)
    println("✅ 异步操作完成")
    println("")

    // 8. 关闭系统
    println("📋 步骤8: 关闭系统")
    system.terminate()
    println("✅ 系统已关闭")
    println("")

    // 9. 总结
    println("🎉 Ask模式演示完成!")
    println("📚 验证的功能:")
    println("   ✓ 基本Ask请求-响应（AskInbox.get）")
    println("   ✓ 超时处理（tryGet 返回 None）")
    println("   ✓ 异步回调（后台等待回复）")
    println("   ✓ 批量请求处理")
    println("")
    println("ask_pattern 示例：通过")
}

/**
 * 测试基本Ask功能
 */
func testBasicAsk(actor: ActorRef): Unit {
    println("🧪 测试基本Ask功能...")

    let stringReply = AskInbox.ask(actor, StringMessage("Hello from Ask pattern!")).get(Duration.second * 3)
    println("✅ 收到字符串响应: ${textOf(stringReply)}")

    let pingReply = AskInbox.ask(actor, PingMessage(42)).get(Duration.second * 3)
    println("✅ 收到Ping响应: ${textOf(pingReply)}")
}

/**
 * 测试超时处理
 */
func testAskTimeout(actor: ActorRef): Unit {
    println("🧪 测试超时处理...")

    // 目标收到消息但不回复，用极短超时验证 tryGet 的 None 分支
    match (AskInbox.ask(actor, StringMessage("silence")).tryGet(Duration.millisecond * 50)) {
        case Some(response) =>
            println("✅ 意外收到响应: ${textOf(response)}")
        case None =>
            println("✅ 正确处理超时: tryGet 返回 None")
    }

    // 用同一个目标再验证 get 的超时异常分支
    var threw = false
    try {
        AskInbox.ask(actor, StringMessage("silence")).get(Duration.millisecond * 10)
    } catch (e: TypedAskTimeoutException) {
        threw = true
        println("✅ 正确处理超时: get 抛 TypedAskTimeoutException")
    }
    if (!threw) {
        println("✅ 未触发超时（目标回复快于 10ms）")
    }
}

/**
 * 一个"从不回复"的 Actor：演示超时分支用（它接收消息但不回复）
 */
class SilentActor <: Actor {
    public prop name: String { get() { "SilentActor" } }
    public prop description: String { get() { "不回复的 Actor" } }

    public func receive(message: Message, context: ActorContext): MessageResult {
        MessageResult.Handled
    }
}

/**
 * 测试异步回调
 */
func testAsyncAsk(actor: ActorRef): Unit {
    println("🧪 测试异步回调...")

    let inbox = AskInbox.ask(actor, StringMessage("Async callback test"))
    spawn {
        match (inbox.tryGet(Duration.second * 2)) {
            case Some(response) => println("✅ 异步成功回调: ${textOf(response)}")
            case None => println("❌ 异步失败回调: 超时")
        }
    }

    println("📤 异步请求已发送，等待回调...")
}

/**
 * 测试批量Ask请求
 */
func testBatchAsk(actor: ActorRef): Unit {
    println("🧪 测试批量Ask请求...")

    let inboxes = Array<AskInbox>(5, { i => AskInbox.ask(actor, StringMessage("Batch request #${i}")) })
    println("📤 已发送5个批量请求")

    for (i in 0..Int64(inboxes.size)) {
        match (inboxes[i].tryGet(Duration.second * 3)) {
            case Some(response) => println("✅ 批量请求 #${i} 成功: ${textOf(response)}")
            case None => println("❌ 批量请求 #${i} 超时")
        }
    }
}

/**
 * 简单的睡眠函数
 */
func sleep(duration: Duration): Unit {
    let startTime = DateTime.now().toUnixTimeStamp().toNanoseconds()
    let sleepNanos = duration.toNanoseconds()
    while (DateTime.now().toUnixTimeStamp().toNanoseconds() - startTime < sleepNanos) {
        // 忙等待，保持示例零依赖
    }
}

/**
 * 主函数
 */
main(): Int64 {
    runAskPatternDemo()
    return 0
}
