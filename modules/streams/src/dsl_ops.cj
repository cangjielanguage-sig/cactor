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

// ========== 算子构建器（Source 与 Flow 共用） ==========

func opMap<A, B>(f: (A) -> B): (GraphBuilder, Conn<A>) -> Conn<B> {
    { b, c =>
        let l = MapLogic<A, B>(b.current, c, f, b.decider())
        b.add(l)
        l.outlet
    }
}

func opCollect<A, B>(f: (A) -> Option<B>): (GraphBuilder, Conn<A>) -> Conn<B> {
    { b, c =>
        let l = CollectLogic<A, B>(b.current, c, f, b.decider())
        b.add(l)
        l.outlet
    }
}

func opMapConcat<A, B>(f: (A) -> Iterable<B>): (GraphBuilder, Conn<A>) -> Conn<B> {
    { b, c =>
        let l = MapConcatLogic<A, B>(b.current, c, f, b.decider())
        b.add(l)
        l.outlet
    }
}

func opTake<A>(n: Int64): (GraphBuilder, Conn<A>) -> Conn<A> {
    { b, c =>
        let l = TakeLogic<A>(b.current, c, n)
        b.add(l)
        l.outlet
    }
}

func opTakeWhile<A>(p: (A) -> Bool, inclusive: Bool): (GraphBuilder, Conn<A>) -> Conn<A> {
    { b, c =>
        let l = TakeWhileLogic<A>(b.current, c, p, inclusive, b.decider())
        b.add(l)
        l.outlet
    }
}

func opDrop<A>(n: Int64): (GraphBuilder, Conn<A>) -> Conn<A> {
    { b, c =>
        let l = DropLogic<A>(b.current, c, n)
        b.add(l)
        l.outlet
    }
}

func opDropWhile<A>(p: (A) -> Bool): (GraphBuilder, Conn<A>) -> Conn<A> {
    { b, c =>
        let l = DropWhileLogic<A>(b.current, c, p, b.decider())
        b.add(l)
        l.outlet
    }
}

func opGrouped<A>(n: Int64): (GraphBuilder, Conn<A>) -> Conn<Array<A>> {
    if (n <= 0) {
        throw IllegalArgumentException("grouped 的大小必须为正数，收到 ${n}")
    }
    { b, c =>
        let l = GroupedLogic<A>(b.current, c, n)
        b.add(l)
        l.outlet
    }
}

func opScan<A, B>(zero: B, f: (B, A) -> B): (GraphBuilder, Conn<A>) -> Conn<B> {
    { b, c =>
        let l = ScanLogic<A, B>(b.current, c, zero, f, b.decider())
        b.add(l)
        l.outlet
    }
}

func opFold<A, B>(zero: B, f: (B, A) -> B): (GraphBuilder, Conn<A>) -> Conn<B> {
    { b, c =>
        let l = FoldLogic<A, B>(b.current, c, zero, f, b.decider())
        b.add(l)
        l.outlet
    }
}

func opMapAsync<A, B>(parallelism: Int64, f: (A) -> TypedPromise<B>, ordered: Bool): (GraphBuilder, Conn<A>) -> Conn<B> {
    if (parallelism <= 0) {
        throw IllegalArgumentException("mapAsync 的 parallelism 必须为正数，收到 ${parallelism}")
    }
    { b, c =>
        let l = MapAsyncLogic<A, B>(b.current, c, parallelism, f, b.decider(), ordered, None<AskCancellationToken>)
        b.add(l)
        l.outlet
    }
}

func opAsk<A, Req, Res>(parallelism: Int64, target: TypedActorRef<Req>, createRequest: (A, TypedActorRef<Res>) -> Req,
    timeout: Duration): (GraphBuilder, Conn<A>) -> Conn<Res> {
    if (parallelism <= 0) {
        throw IllegalArgumentException("ask 的 parallelism 必须为正数，收到 ${parallelism}")
    }
    if (timeout <= Duration.Zero) {
        throw IllegalArgumentException("ask 的 timeout 必须为正数")
    }
    { b, c =>
        // 每次物化一个取消令牌：阶段结束（完成、失败、取消）时撤掉尚未回复的 ask
        let token = AskCancellationToken()
        // 远端 TypedActorRef 的回复引用过不了线：走 askRemote（回复引用走信封 sender）。
        // createRequest 在远端路径上必须返回自包含的可过线请求，第二个参数是占位引用——
        // 把它塞进请求体会在编码时大声失败，而不是悄悄丢包。
        let remote = TypedActorRefs.isRemote(target)
        let f: (A) -> TypedPromise<Res> = if (remote) {
            { e: A =>
                TypedAsk.askRemote<Req, Res>(target, createRequest(e, RemoteAskPlaceholder<Res>()), timeout,
                    cancellation: Some(token))
            }
        } else {
            { e: A =>
                TypedAsk.ask<Req, Res>(target, { r => createRequest(e, r) }, timeout, cancellation: Some(token))
            }
        }
        let l = MapAsyncLogic<A, Res>(b.current, c, parallelism, f, b.decider(), true, Some(token))
        b.add(l)
        l.outlet
    }
}

/**
 * 跨节点 ask 的占位回复引用。
 *
 * askRemote 的回复引用走网络信封的 sender，不在请求消息体里；本地 ask 把 PromiseRef 塞进请求。
 * 两个入口共用同一个公开 API 形状，所以远端路径仍然把"第二个参数"传给 createRequest，
 * 但它不可能是有效的回复目标：使用它（tell 或写进消息被编码）都会明确失败。
 */
class RemoteAskPlaceholder<Res> <: TypedActorRef<Res> {
    public func tell(message: Res): Unit {
        throw IllegalArgumentException(
            "跨节点 ask 的 createRequest 不能使用回复引用：远端回复经信封 sender 返回，请忽略第二个参数并返回自包含的请求消息")
    }

    public func pathString(): String {
        "/temp/streams-remote-ask-placeholder"
    }

    public func equals(other: TypedActorRef<Res>): Bool {
        other.pathString() == pathString()
    }
}

func opThrottle<A>(elements: Int64, per: Duration, maximumBurst: Int64): (GraphBuilder, Conn<A>) -> Conn<A> {
    if (elements <= 0 || per <= Duration.Zero) {
        throw IllegalArgumentException("throttle 需要正的 elements 与 per")
    }
    if (maximumBurst <= 0) {
        throw IllegalArgumentException("throttle 的 maximumBurst 必须为正数")
    }
    { b, c =>
        let l = ThrottleLogic<A>(b.current, c, elements, per.toNanoseconds(), maximumBurst)
        b.add(l)
        l.outlet
    }
}

func opBuffer<A>(size: Int64, strategy: OverflowStrategy): (GraphBuilder, Conn<A>) -> Conn<A> {
    if (size <= 0) {
        throw IllegalArgumentException("buffer 的大小必须为正数，收到 ${size}")
    }
    { b, c =>
        let l = BufferLogic<A>(b.current, c, size, strategy)
        b.add(l)
        l.outlet
    }
}

func opRecover<A>(f: (Exception) -> Option<A>): (GraphBuilder, Conn<A>) -> Conn<A> {
    { b, c =>
        let l = RecoverLogic<A>(b.current, c, f)
        b.add(l)
        l.outlet
    }
}

func opRecoverWith<A>(attempts: Int64, f: (Exception) -> Option<Source<A, Unit>>): (GraphBuilder, Conn<A>) -> Conn<A> {
    { b, c =>
        let l = RecoverWithLogic<A>(b.current, c, attempts, f)
        b.add(l)
        l.outlet
    }
}

func opFlatMapConcat<A, B>(f: (A) -> Source<B, Unit>): (GraphBuilder, Conn<A>) -> Conn<B> {
    { b, c =>
        let l = FlatMapConcatLogic<A, B>(b.current, c, f, b.decider())
        b.add(l)
        l.outlet
    }
}

func opAsync<A>(bufferSize: Option<Int64>): (GraphBuilder, Conn<A>) -> Conn<A> {
    if (let Some(n) <- bufferSize) {
        if (n <= 0) {
            throw IllegalArgumentException("async 的 bufferSize 必须为正数，收到 ${n}")
        }
    }
    { b, c => b.asyncBoundary<A>(c, bufferSize ?? b.materializer.settings.inputBufferSize) }
}

func watchTerminationOp<A>(b: GraphBuilder, c: Conn<A>): (Conn<A>, TypedPromise<Unit>) {
    let p = TypedPromise<Unit>()
    let l = WatchTerminationLogic<A>(b.current, c, p)
    b.add(l)
    (l.outlet, p)
}

