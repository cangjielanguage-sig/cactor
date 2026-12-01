/*
 * CActor Streams - 物化器岛 Actor 部署参数（P2-10）
 *
 * 回归：`Materializer.create(TypedActorSystem)` 曾丢弃 `islandProps`，导致 `withSettings` 指定的
 * 调度器不生效。这里用 ThreadPerActor 调度模式的专属线程计数做断言——只有 props 真正传到
 * 岛 Actor 上，才会为它创建专属线程。
 */
package cactor_streams

import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor.api.CActor
import cactor_core.actor.{DispatcherMode}
import cactor_core.typed.{TypedProps}
import cactor_runtime.{DispatcherDiagnostics}

@Test
public class MaterializerIslandPropsTest {
    @TestCase
    public func typedSystemMaterializerAppliesIslandProps(): Unit {
        let system = CActor.system("streams-island-props")
        let typed = system.typed()
        let before = DispatcherDiagnostics.threadPerActorCreated()
        let settings = StreamSettings().withIslandProps(TypedProps().withDispatcherMode(DispatcherMode.ThreadPerActor))
        let materializer = Materializer.create(typed).withSettings(settings)
        let result = Sources.single(7).runWith(Sinks.head<Int64>(), materializer)
        @Expect(result.get(Duration.second * 5), 7)
        let after = DispatcherDiagnostics.threadPerActorCreated()
        // islandProps 被应用：为岛创建了 thread-per-actor 专属线程
        @Expect(after > before, true)
        system.terminate()
    }

    @TestCase
    public func typedSystemMaterializerWithDefaultPropsStillWorks(): Unit {
        let system = CActor.system("streams-island-default")
        let typed = system.typed()
        let materializer = Materializer.create(typed)
        let result = Sources.range(1, 3).runWith(Sinks.seq<Int64>(), materializer)
        @Expect(result.get(Duration.second * 5), [1, 2, 3])
        system.terminate()
    }

    /**
     * 红灯证据：直接把修复前的 spawner（丢弃 props，走 2 参 actorOf）喂给物化器，
     * 断言 ThreadPerActor 计数**不增长**——说明上面的主用例对该缺陷是敏感的（旧实现会红）。
     */
    @TestCase
    public func droppedIslandPropsWouldNotCreateThreadPerActorSlot(): Unit {
        let system = CActor.system("streams-island-props-bug")
        let typed = system.typed()
        let settings = StreamSettings().withIslandProps(TypedProps().withDispatcherMode(DispatcherMode.ThreadPerActor))
        let before = DispatcherDiagnostics.threadPerActorCreated()
        let buggy = Materializer({ b, n, _ => typed.actorOf<IslandCmd>(b, n) }, settings)
        let result = Sources.single(7).runWith(Sinks.head<Int64>(), buggy)
        @Expect(result.get(Duration.second * 5), 7)
        @Expect(DispatcherDiagnostics.threadPerActorCreated() == before, true)
        system.terminate()
    }
}
