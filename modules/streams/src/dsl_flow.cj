/*
 * CActor Streams - DSL（P2-20 拆分文件）
 *
 * 原 dsl.cj（1016 行）按分区注释拆为同包多个文件，公开 API 不变：
 * - dsl.cj            Source 与工厂入口
 * - dsl_ops.cj        算子构建器（map / take / mapAsync / throttle 等，Source 与 Flow 共用）
 * - dsl_flow.cj       Flow 与 Sink / RunnableGraph
 */
package cactor_streams
import std.time.*
import std.collection.*
import std.sync.*
import cactor_core.typed.*
import cactor_streams.reactive.*
import cactor.api.CActorSystem

// ========== Flow ==========

/**
 * 一进一出的蓝图。
 */
public class Flow<In, Out, Mat> {
    let buildFn: (GraphBuilder, Conn<In>) -> (Conn<Out>, Mat)

    init(buildFn: (GraphBuilder, Conn<In>) -> (Conn<Out>, Mat)) {
        this.buildFn = buildFn
    }

    func andThen<U>(op: (GraphBuilder, Conn<Out>) -> Conn<U>): Flow<In, U, Mat> {
        let inner = buildFn
        Flow<In, U, Mat>({ b, c0 =>
            let (c, m) = inner(b, c0)
            (op(b, c), m)
        })
    }

    // ---------- 组合 ----------

    public func via<U, M2>(flow: Flow<Out, U, M2>): Flow<In, U, Mat> {
        viaMat<U, M2, Mat>(flow, { l, _ => l })
    }

    public func viaMat<U, M2, M3>(flow: Flow<Out, U, M2>, combine: (Mat, M2) -> M3): Flow<In, U, M3> {
        let inner = buildFn
        let fb = flow.buildFn
        Flow<In, U, M3>({ b, c0 =>
            let (c, m) = inner(b, c0)
            let (c2, m2) = fb(b, c)
            (c2, combine(m, m2))
        })
    }

    /** 接上汇得到新的汇，保留本 Flow 的物化值 */
    public func to<M2>(sink: Sink<Out, M2>): Sink<In, Mat> {
        toMat<M2, Mat>(sink, { l, _ => l })
    }

    public func toMat<M2, M3>(sink: Sink<Out, M2>, combine: (Mat, M2) -> M3): Sink<In, M3> {
        let inner = buildFn
        let sb = sink.buildFn
        Sink<In, M3>({ b, c0 =>
            let (c, m) = inner(b, c0)
            combine(m, sb(b, c))
        })
    }

    public func mapMaterializedValue<M2>(f: (Mat) -> M2): Flow<In, Out, M2> {
        let inner = buildFn
        Flow<In, Out, M2>({ b, c0 =>
            let (c, m) = inner(b, c0)
            (c, f(m))
        })
    }

    /**
     * 物化为 Reactive Streams Processor：订阅者一侧接收输入，发布者一侧（只允许一个订阅者）输出。
     */
    public func toProcessor(materializer: Materializer): Processor<In, Out> {
        let graph = Sources.asSubscriber<In>()
            .viaMat<Out, Mat, Subscriber<In>>(this, { s, _ => s })
            .toMat<Publisher<Out>, (Subscriber<In>, Publisher<Out>)>(Sinks.asPublisher<Out>(), { s, p => (s, p) })
        let (sub, pub) = graph.run(materializer)
        FlowProcessor<In, Out>(sub, pub)
    }

    // ---------- 属性 ----------

    public func async(): Flow<In, Out, Mat> {
        andThen<Out>(opAsync<Out>(None<Int64>))
    }

    public func async(bufferSize: Int64): Flow<In, Out, Mat> {
        andThen<Out>(opAsync<Out>(Some(bufferSize)))
    }

    public func withSupervision(decider: Decider): Flow<In, Out, Mat> {
        let inner = buildFn
        Flow<In, Out, Mat>({ b, c0 =>
            b.pushDecider(decider)
            try {
                inner(b, c0)
            } finally {
                b.popDecider()
            }
        })
    }

    // ---------- 算子（语义同 Source） ----------

    public func map<U>(f: (Out) -> U): Flow<In, U, Mat> {
        andThen<U>(opMap<Out, U>(f))
    }

    public func filter(p: (Out) -> Bool): Flow<In, Out, Mat> {
        andThen<Out>(opCollect<Out, Out>({ e => if (p(e)) { Some(e) } else { None<Out> } }))
    }

    public func filterNot(p: (Out) -> Bool): Flow<In, Out, Mat> {
        andThen<Out>(opCollect<Out, Out>({ e => if (p(e)) { None<Out> } else { Some(e) } }))
    }

    public func collect<U>(f: (Out) -> Option<U>): Flow<In, U, Mat> {
        andThen<U>(opCollect<Out, U>(f))
    }

    public func mapConcat<U>(f: (Out) -> Iterable<U>): Flow<In, U, Mat> {
        andThen<U>(opMapConcat<Out, U>(f))
    }

    public func take(n: Int64): Flow<In, Out, Mat> {
        andThen<Out>(opTake<Out>(n))
    }

    public func takeWhile(p: (Out) -> Bool): Flow<In, Out, Mat> {
        andThen<Out>(opTakeWhile<Out>(p, false))
    }

    public func takeWhile(p: (Out) -> Bool, inclusive: Bool): Flow<In, Out, Mat> {
        andThen<Out>(opTakeWhile<Out>(p, inclusive))
    }

    public func drop(n: Int64): Flow<In, Out, Mat> {
        andThen<Out>(opDrop<Out>(n))
    }

    public func dropWhile(p: (Out) -> Bool): Flow<In, Out, Mat> {
        andThen<Out>(opDropWhile<Out>(p))
    }

    public func scan<U>(zero: U, f: (U, Out) -> U): Flow<In, U, Mat> {
        andThen<U>(opScan<Out, U>(zero, f))
    }

    public func fold<U>(zero: U, f: (U, Out) -> U): Flow<In, U, Mat> {
        andThen<U>(opFold<Out, U>(zero, f))
    }

    public func mapAsync<U>(parallelism: Int64, f: (Out) -> TypedPromise<U>): Flow<In, U, Mat> {
        andThen<U>(opMapAsync<Out, U>(parallelism, f, true))
    }

    public func mapAsyncUnordered<U>(parallelism: Int64, f: (Out) -> TypedPromise<U>): Flow<In, U, Mat> {
        andThen<U>(opMapAsync<Out, U>(parallelism, f, false))
    }

    public func ask<Req, Res>(parallelism: Int64, target: TypedActorRef<Req>,
        createRequest: (Out, TypedActorRef<Res>) -> Req, timeout: Duration): Flow<In, Res, Mat> {
        andThen<Res>(opAsk<Out, Req, Res>(parallelism, target, createRequest, timeout))
    }

    public func throttle(elements: Int64, per: Duration): Flow<In, Out, Mat> {
        andThen<Out>(opThrottle<Out>(elements, per, elements))
    }

    public func throttle(elements: Int64, per: Duration, maximumBurst: Int64): Flow<In, Out, Mat> {
        andThen<Out>(opThrottle<Out>(elements, per, maximumBurst))
    }

    public func buffer(size: Int64, strategy: OverflowStrategy): Flow<In, Out, Mat> {
        andThen<Out>(opBuffer<Out>(size, strategy))
    }

    public func recover(f: (Exception) -> Option<Out>): Flow<In, Out, Mat> {
        andThen<Out>(opRecover<Out>(f))
    }

    public func recoverWithRetries(attempts: Int64, f: (Exception) -> Option<Source<Out, Unit>>): Flow<In, Out, Mat> {
        andThen<Out>(opRecoverWith<Out>(attempts, f))
    }

    public func flatMapConcat<U>(f: (Out) -> Source<U, Unit>): Flow<In, U, Mat> {
        andThen<U>(opFlatMapConcat<Out, U>(f))
    }

    public func watchTermination(): Flow<In, Out, TypedPromise<Unit>> {
        watchTermination<TypedPromise<Unit>>({ _, p => p })
    }

    public func watchTermination<M2>(combine: (Mat, TypedPromise<Unit>) -> M2): Flow<In, Out, M2> {
        let inner = buildFn
        Flow<In, Out, M2>({ b, c0 =>
            let (c, m) = inner(b, c0)
            let (c2, p) = watchTerminationOp<Out>(b, c)
            (c2, combine(m, p))
        })
    }
}

// ========== Sink ==========

/**
 * 有一个输入的蓝图。
 */
public class Sink<In, Mat> {
    let buildFn: (GraphBuilder, Conn<In>) -> Mat

    init(buildFn: (GraphBuilder, Conn<In>) -> Mat) {
        this.buildFn = buildFn
    }

    /** 先用 f 变换输入再交给本汇 */
    public func contramap<U>(f: (U) -> In): Sink<U, Mat> {
        Flows.create<U>().map<In>(f).toMat<Mat, Mat>(this, { _, r => r })
    }

    public func mapMaterializedValue<M2>(f: (Mat) -> M2): Sink<In, M2> {
        let inner = buildFn
        Sink<In, M2>({ b, c => f(inner(b, c)) })
    }

    /** 本汇之前插入异步边界：汇在独立的 Actor 里执行 */
    public func async(): Sink<In, Mat> {
        let inner = buildFn
        Sink<In, Mat>({ b, c => inner(b, b.asyncBoundary<In>(c, b.materializer.settings.inputBufferSize)) })
    }

    public func withSupervision(decider: Decider): Sink<In, Mat> {
        let inner = buildFn
        Sink<In, Mat>({ b, c =>
            b.pushDecider(decider)
            try {
                inner(b, c)
            } finally {
                b.popDecider()
            }
        })
    }
}

// ========== RunnableGraph ==========

/**
 * 两端都已封闭、可以运行的图。
 */
public class RunnableGraph<Mat> {
    let buildFn: (GraphBuilder) -> Mat

    init(buildFn: (GraphBuilder) -> Mat) {
        this.buildFn = buildFn
    }

    /** 物化并启动，返回物化值。每次调用都是一条独立的流 */
    public func run(materializer: Materializer): Mat {
        materializer.materialize<Mat>(buildFn)
    }

    public func run(system: CActorSystem): Mat {
        run(Materializer.create(system))
    }

    public func mapMaterializedValue<M2>(f: (Mat) -> M2): RunnableGraph<M2> {
        let inner = buildFn
        RunnableGraph<M2>({ b => f(inner(b)) })
    }
}

