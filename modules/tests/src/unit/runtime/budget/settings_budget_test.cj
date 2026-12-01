/*
 * CActor - G1-7：ActorSystemSettings.maxActors 经设置入口创建的系统同样生效
 *
 * 既有的 actor_budget_test 用 CActorRuntimeConfig.withMaxActors 验证；这里补上**门面推荐入口**
 * CActorSystemFactory.create(settings) 的路径，证明 ActorSystemSettings.maxActors 确实被强制：
 * 超限创建抛 ActorBudgetExceededException，而不只是保存到设置里。
 */
package cactor_tests.unit.runtime.budget

import std.sync.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor.api.{CActorSystem, CActorSystemFactory, ActorSystemSettings}
import cactor_runtime.budget.{ActorBudgetExceededException}

@Test
public class SettingsBudgetTest {
    @TestCase
    public func actorSystemSettingsMaxActorsIsEnforced(): Unit {
        let settings = ActorSystemSettings.default("settings-budget").withMaxActors(3)
        let system = CActorSystemFactory.create(settings)
        try {
            let handled = AtomicInt64(0)
            var created = 0
            var rejected = 0
            for (i in 0..10) {
                try {
                    system.actorOf({ => BudgetCounter(handled) }, "s${i}")
                    created++
                } catch (e: ActorBudgetExceededException) {
                    rejected++
                }
            }
            @Expect(created, 3)
            @Expect(rejected, 7)
        } finally {
            system.terminate()
        }
    }
}
