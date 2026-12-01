/*
 * CActor - P2-6c 同步测试上下文的 watch/unwatch 记录成 Effect
 *
 * 此前 TestActorContext.watch/unwatch 直接抛异常；现在与 BehaviorTestKit 一致，记录 Watched/Unwatched Effect。
 */
package cactor_tests.unit.runtime.typed_testkit

import std.unittest.*
import std.unittest.testmacro.*
import std.time.*
import cactor_core.actor.{Actor, ActorRef, ActorContext}
import cactor_core.message.{Message, MessageResult}
import cactor_testkit.*

class EffectTrigger <: Message {
    public func messageType(): String {
        "EffectTrigger"
    }
}

class EffectTargetActor <: Actor {
    public prop name: String {
        get() { "EffectTargetActor" }
    }

    public prop description: String {
        get() { "Effect 测试目标" }
    }

    public func receive(message: Message, context: ActorContext): MessageResult {
        MessageResult.Handled
    }
}

// 收到消息时对目标执行一次 watch + unwatch
class WatchOpActor <: Actor {
    let target: ActorRef

    init(target: ActorRef) {
        this.target = target
    }

    public prop name: String {
        get() { "WatchOpActor" }
    }

    public prop description: String {
        get() { "记录 watch/unwatch 的测试 Actor" }
    }

    public func receive(message: Message, context: ActorContext): MessageResult {
        context.watch(target)
        context.unwatch(target)
        MessageResult.Handled
    }
}

@Test
public class SyncTestkitEffectsTest {
    @TestCase
    public func testWatchUnwatchRecordedAsEffects(): Unit {
        let kit = ActorTestKit("testkit-effects")
        let target = kit.system.actorOf({ => EffectTargetActor() }, "effects-target")
        let targetPath = target.path.toString()
        // 1) 直接调用同步上下文
        let ctx = TestActorContext(kit.system)
        WatchOpActor(target).receive(EffectTrigger(), ctx)
        let effects = ctx.recordedEffects()
        @Expect(effects.size, 2)
        @Expect(effects[0], Effect.Watched(targetPath))
        @Expect(effects[1], Effect.Unwatched(targetPath))
        // 2) 经 TestActorRef.tellAndWait，同步上下文可由 getLastContext 取到
        let tref = TestActorRefFactory.createWithName(WatchOpActor(target), "effects-ref", kit.system)
        tref.tellAndWait(EffectTrigger())
        match (tref.getLastContext()) {
            case Some(c) =>
                let es = c.recordedEffects()
                @Expect(es.size, 2)
                @Expect(es[0], Effect.Watched(targetPath))
                @Expect(es[1], Effect.Unwatched(targetPath))
            case None => @Fail("tellAndWait 之后应保留同步上下文")
        }
        kit.shutdown()
    }
}
