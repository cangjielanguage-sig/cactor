/*
 * CActor - G1-7：trace 在 ask 路径上的传播（外部 TypedAsk.ask 与 Actor 内 ctx.ask）
 *
 * tell 的本地传播已由 local_trace_test 覆盖；ask 走的是同一条 tell/enqueue 路径，
 * 但此前没有 ask 的用例。这里断言：
 *   - 调用线程处于追踪作用域时，TypedAsk.ask 的请求让目标 receive 看到同一个 traceId；
 *   - Actor 在一次被追踪的 receive 中执行 ctx.ask，目标 receive 仍看到同一个 traceId。
 */
package cactor_tests.unit.runtime.trace

import std.collection.*
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_core.typed.*
import cactor_foundation.logging.{Mdc}
import cactor_foundation.monitoring.{TraceContext, generateSpanId, generateTraceId, withTraceMdc}
import cactor_testkit.*

enum TraceProbeCmd {
    | Ask(TypedActorRef<String>)
}

enum TraceCallerCmd {
    | Go
    | Done
}

/** 回复本次 receive 期间 MDC 里的 traceId */
func traceProbe(): TypedBehavior<TraceProbeCmd> {
    TypedBehaviors.receive<TraceProbeCmd>({ _, m =>
        match (m) {
            case TraceProbeCmd.Ask(reply) => reply.tell(Mdc.get("traceId") ?? "")
        }
        TypedBehaviors.same<TraceProbeCmd>()
    })
}

/** 收到 Go 后对 probe 发 ctx.ask，把结果记到 rec */
func traceCaller(probe: TypedActorRef<TraceProbeCmd>, rec: EventRecorder): TypedBehavior<TraceCallerCmd> {
    TypedBehaviors.receive<TraceCallerCmd>({ ctx, m =>
        match (m) {
            case TraceCallerCmd.Go =>
                ctx.ask<TraceProbeCmd, String>(probe, { r => TraceProbeCmd.Ask(r) }, Duration.second * 5, { o =>
                    match (o) {
                        case AskOutcome.Replied(v) =>
                            rec.record(v)
                            TraceCallerCmd.Done
                        case AskOutcome.Failed(e) =>
                            rec.record("failed:${e.message}")
                            TraceCallerCmd.Done
                    }
                })
            case TraceCallerCmd.Done => ()
        }
        TypedBehaviors.same<TraceCallerCmd>()
    })
}

@Test
public class AskTraceTest {
    @TestCase
    public func typedAskPropagatesTraceToTarget(): Unit {
        let kit = ActorTestKit("ask-trace-external")
        try {
            let sys = kit.system.typed()
            let probe = sys.actorOf(traceProbe(), "probe")
            let ctx = TraceContext(generateTraceId(), generateSpanId(), None<String>, HashMap<String, String>())
            let got = withTraceMdc(ctx, { =>
                TypedAsk.ask<TraceProbeCmd, String>(probe,
                    { r => TraceProbeCmd.Ask(r) }, Duration.second * 5).get(Duration.second * 5)
            })
            @Expect(got, ctx.traceId)
        } finally {
            kit.shutdown()
        }
    }

    @TestCase
    public func ctxAskPropagatesTraceToTarget(): Unit {
        let kit = ActorTestKit("ask-trace-ctx")
        try {
            let sys = kit.system.typed()
            let probe = sys.actorOf(traceProbe(), "probe-ctx")
            let rec = EventRecorder()
            let caller = sys.actorOf(traceCaller(probe, rec), "caller")
            let ctx = TraceContext(generateTraceId(), generateSpanId(), None<String>, HashMap<String, String>())
            // 用追踪作用域发送 Go：caller 的 receive 在追踪作用域内执行，ctx.ask 应延续同一 traceId
            withTraceMdc(ctx, { => caller.tell(TraceCallerCmd.Go) })
            @Expect(rec.await(ctx.traceId, Duration.second * 5), true)
        } finally {
            kit.shutdown()
        }
    }
}
