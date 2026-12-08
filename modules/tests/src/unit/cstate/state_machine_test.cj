/*
 * CActor CState - 状态机核心（2026-12-08 P0-1/P0-2 收敛后的回归测试）
 *
 * cstate 此前零测试覆盖，且 StateMachineActor 的 receive 只记日志不驱动状态转换。
 * 本文件覆盖三件事：
 *   1. 定义层：StateMachineBuilder 装配出的定义自洽，缺失状态/非法转换能被 validate 抓到；
 *   2. 引擎层：PatternTransitionEngine 按事件类型与优先级选转换；
 *   3. Actor 层：StateMachineActor 真正驱动状态转换并把结果回发给发送方（原先只打日志）。
 */
package cactor_tests.unit.cstate

import std.collection.*
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor.api.{CActorSystemFactory}
import cactor_core.message.{Message}
import cactor_testkit.*
import cactor_cstate.core.actor.{
    StateMachineActorFactory,
    ProcessEventMessage,
    GetCurrentStateMessage,
    CurrentStateResponse,
    StateChangedResponse,
    TransitionFailedResponse
}
import cactor_cstate.core.engine.{PatternTransitionEngine}
import cactor_cstate.core.machine.{StateMachineDefinition, StateMachineBuilder, StateNode}
import cactor_cstate.core.types.{TransitionBuilder, BaseStateMachineEvent}

/** 构造一个 idle -> running -> idle 的状态机定义 */
func buildToggleMachine(): StateMachineDefinition {
    var tb = TransitionBuilder()
    tb.from("idle")
    tb.to("running")
    tb.on("start")
    tb.withPriority(1)
    let idleToRunning = tb.build()

    tb = TransitionBuilder()
    tb.from("running")
    tb.to("idle")
    tb.on("stop")
    tb.withPriority(1)
    let runningToIdle = tb.build()

    var b = StateMachineBuilder()
    b.withId("toggle")
    b.withInitialState("idle")
    b.addState(StateNode.create("idle"))
    b.addState(StateNode.create("running"))
    b.addTransition(idleToRunning)
    b.addTransition(runningToIdle)
    b.build()
}

@Test
public class CStateDefinitionTest {
    @TestCase
    public func validDefinitionHasNoErrors(): Unit {
        let definition = buildToggleMachine()
        @Expect(definition.validate().size, 0)
        @Expect(definition.getStateIds().size, 2)
        @Expect(definition.hasState("running"), true)
    }

    @TestCase
    public func missingInitialStateIsReported(): Unit {
        var b = StateMachineBuilder()
        b.withId("broken")
        b.withInitialState("nonexistent")
        b.addState(StateNode.create("idle"))
        let errors = b.build().validate()
        @Expect(errors.size, 1)
        @Expect(errors[0].contains("nonexistent"), true)
    }

    @TestCase
    public func transitionToUnknownStateIsReported(): Unit {
        var tb = TransitionBuilder()
        tb.from("idle")
        tb.to("ghost")
        tb.on("start")
        let bad = tb.build()

        var b = StateMachineBuilder()
        b.withId("broken")
        b.withInitialState("idle")
        b.addState(StateNode.create("idle"))
        b.addTransition(bad)
        let errors = b.build().validate()
        @Expect(errors.size, 1)
        @Expect(errors[0].contains("ghost"), true)
    }
}

@Test
public class CStateTransitionEngineTest {
    @TestCase
    public func engineSelectsTransitionByEventType(): Unit {
        let engine = PatternTransitionEngine(buildToggleMachine())
        let result = engine.processTransition("idle", BaseStateMachineEvent("start"))
        @Expect(result.isSuccess(), true)
        @Expect(result.targetStateId, "running")
    }

    @TestCase
    public func engineReportsFailureForUnknownEvent(): Unit {
        let engine = PatternTransitionEngine(buildToggleMachine())
        let result = engine.processTransition("idle", BaseStateMachineEvent("nope"))
        @Expect(result.isSuccess(), false)
        @Expect(result.errorMessage.isEmpty(), false)
    }
}

@Test
public class CStateActorTest {
    @TestCase
    public func actorDrivesTransitionAndRepliesToSender(): Unit {
        let system = CActorSystemFactory.create("cstate-actor-${MonoTime.now().hashCode()}")
        try {
            let probe = TestProbe(system, "probe")
            let sm = StateMachineActorFactory.create(system, buildToggleMachine(), "sm")

            // 以探针为发送方：Actor 的 context.reply 必须回到探针
            sm.tell(ProcessEventMessage(BaseStateMachineEvent("start")), probe.ref)

            let changed = probe.expectMsgType<StateChangedResponse>(Duration.second * 5)
            @Expect(changed.oldState, "idle")
            @Expect(changed.newState, "running")

            // 状态真的变了：GetCurrentState 回发的就是新状态
            sm.tell(GetCurrentStateMessage(), probe.ref)
            let current = probe.expectMsgType<CurrentStateResponse>(Duration.second * 5)
            @Expect(current.stateId, "running")
        } finally {
            system.terminate()
        }
    }

    @TestCase
    public func actorRepliesFailureForUnknownEvent(): Unit {
        let system = CActorSystemFactory.create("cstate-fail-${MonoTime.now().hashCode()}")
        try {
            let probe = TestProbe(system, "probe")
            let sm = StateMachineActorFactory.create(system, buildToggleMachine(), "sm")

            sm.tell(ProcessEventMessage(BaseStateMachineEvent("nope")), probe.ref)

            let failed = probe.expectMsgType<TransitionFailedResponse>(Duration.second * 5)
            @Expect(failed.reason.isEmpty(), false)
        } finally {
            system.terminate()
        }
    }
}
