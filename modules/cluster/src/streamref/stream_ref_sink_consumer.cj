/*
 * CActor Cluster.StreamRef - 流引用 sink（P2-20 拆分文件）
 *
 * 原 stream_ref_sink.cj（1006 行）按分区注释拆为同包多个文件，公开 API 不变：
 * - stream_ref_sink.cj         SinkRef
 * - stream_ref_sink_consumer.cj 本地消费句柄（StreamConsumer）
 * - stream_ref_sink_stage.cj   sink 阶段（TypedBehavior）
 * - stream_ref_sink_producer.cj 生产方（远端把元素推进来）
 */
package cactor_cluster.streamref
import std.collection.*
import std.sync.*
import cactor_core.actor.{ActorRef}
import cactor_core.message.{SerializationException, DeserializationException}
import cactor_core.typed.*
import cactor_foundation.reactive.{Subscriber, Subscription}
import cactor_remote.{RemoteActorRef}

// ================= 本地消费句柄 =================

enum PullRegistration {
    | Accepted
    | Busy
    | Terminated(StreamTermination, Option<StreamRefException>)
}

enum DeliverResult {
    | Delivered
    | NoWaiter
    | TypeMismatch
}

/**
 * sink 阶段与本地消费句柄共享的状态。
 * pull 来自任意线程，交付发生在阶段 Actor 线程：锁只保护"挂起 promise"的所有权转移，
 * promise 的完成一律在锁外执行（回调里可能再次 pull）。
 */
class ConsumerShared<T> {
    let lock = Mutex()
    /**
     * 元素还原为 T 的闭包在 sinkRef<T>（泛型入口）里创建：阶段 Actor 的行为是闭包，
     * 在这里做 `value as T` 时运行时拿不到 T 的具体类型信息（会误判为类型不符）；
     * 入口处生成的闭包与 castElement<T> 一样能拿到调用方的具体类型。
     */
    let castF: (Any) -> Option<T>
    var pendingPull: Option<TypedPromise<Option<T>>> = None<TypedPromise<Option<T>>>
    var terminal: Option<StreamTermination> = None<StreamTermination>
    var terminalError: Option<StreamRefException> = None<StreamRefException>
    let terminationPromise = TypedPromise<StreamTermination>()
    let received = AtomicInt64(0)
    let delivered = AtomicInt64(0)
    let maxBufferedValue = AtomicInt64(0)
    let granted = AtomicInt64(0)
    let attached = AtomicBool(false)

    init(castF: (Any) -> Option<T>) {
        this.castF = castF
    }

    func registerPull(p: TypedPromise<Option<T>>): PullRegistration {
        synchronized(lock) {
            if (let Some(t) <- terminal) {
                PullRegistration.Terminated(t, terminalError)
            } else if (pendingPull.isSome()) {
                PullRegistration.Busy
            } else {
                pendingPull = Some(p)
                PullRegistration.Accepted
            }
        }
    }

    func hasPendingPull(): Bool {
        synchronized(lock) {
            pendingPull.isSome()
        }
    }

    /** 阶段线程：把元素交给等着的 pull；没人等则保留在阶段缓冲里 */
    func deliverAny(value: Any): DeliverResult {
        let p = synchronized(lock) {
            let x = pendingPull
            pendingPull = None<TypedPromise<Option<T>>>
            x
        }
        match (p) {
            case Some(pp) =>
                match (castF(value)) {
                    case Some(v) =>
                        pp.trySuccess(Some<T>(v))
                        DeliverResult.Delivered
                    case None =>
                        pp.tryFailure(StreamRefProtocolException("SinkRef 元素类型与声明的类型不符"))
                        DeliverResult.TypeMismatch
                }
            case None => DeliverResult.NoWaiter
        }
    }

    /** 恰好一次：记录终止并完成挂起的 pull（完成/取消 → None，失败 → 异常） */
    func finish(t: StreamTermination, err: Option<StreamRefException>): Bool {
        let (first, pending) = synchronized(lock) {
            if (terminal.isSome()) {
                return false
            }
            terminal = Some(t)
            terminalError = err
            let p = pendingPull
            pendingPull = None<TypedPromise<Option<T>>>
            (true, p)
        }
        if (first) {
            terminationPromise.trySuccess(t)
            if (let Some(pp) <- pending) {
                settlePull<T>(pp, t, err)
            }
        }
        first
    }
}

func settlePull<T>(p: TypedPromise<Option<T>>, t: StreamTermination, err: Option<StreamRefException>): Unit {
    match (t) {
        case StreamTermination.Failed(reason) =>
            match (err) {
                case Some(e) => p.tryFailure(e)
                case None => p.tryFailure(StreamRefRemoteFailureException(reason))
            }
        case _ => p.trySuccess(None<T>)
    }
}

/**
 * sink 侧的本地消费句柄（线程安全，任意线程可 pull）。
 *
 * pull 一次只取一个元素：本地缓冲空着时 Promise 挂起，元素到达后完成；流完成得到 None，
 * 失败得到对应异常。与 SinkQueue 一样，同一时刻只允许一个未完成的 pull——
 * 这既是背压的来源（不 pull = 缓冲填满 = 停止向远端授信），也让"已交付"计数没有歧义。
 *
 * ```
 * let (sinkRef, consumer) = refs.sinkRef<String>()
 * consumer.pull().onComplete { o => match (o) { ... } }
 * consumer.cancel()   // 远端生产方 termination() 变为 Cancelled
 * ```
 */
public class StreamConsumer<T> {
    let shared: ConsumerShared<T>
    private let lock = Mutex()
    private var stage: Option<TypedActorRef<StreamRefMsg>> = None<TypedActorRef<StreamRefMsg>>
    private let early = ArrayList<StreamRefMsg>()
    let cancelledFlag = AtomicBool(false)
    public let streamId: String

    init(streamId: String, shared: ConsumerShared<T>) {
        this.streamId = streamId
        this.shared = shared
    }

    /** 绑定阶段引用；绑定前的 pull/cancel 暂存，绑定时按序补发 */
    func bind(ref: TypedActorRef<StreamRefMsg>): Unit {
        let queued = synchronized(lock) {
            if (stage.isSome()) {
                return
            }
            stage = Some(ref)
            let q = early.toArray()
            early.clear()
            q
        }
        for (m in queued) {
            ref.tell(m)
        }
    }

    private func send(m: StreamRefMsg): Unit {
        let target = synchronized(lock) {
            match (stage) {
                case Some(s) => Some(s)
                case None =>
                    early.add(m)
                    None<TypedActorRef<StreamRefMsg>>
            }
        }
        if (let Some(s) <- target) {
            s.tell(m)
        }
    }

    /** 取下一个元素：Some 为元素，None 为正常完成/取消；失败时 Promise 以异常结束 */
    public func pull(): TypedPromise<Option<T>> {
        let p = TypedPromise<Option<T>>()
        match (shared.registerPull(p)) {
            case PullRegistration.Accepted => send(StreamRefMsg.ConsumerPull)
            case PullRegistration.Busy =>
                p.tryFailure(IllegalStateException("StreamConsumer 一次只允许一个未完成的 pull"))
            case PullRegistration.Terminated(t, err) => settlePull<T>(p, t, err)
        }
        p
    }

    /** 取消：远端生产方 termination() 变为 Cancelled；之后的 pull 得到 None */
    public func cancel(): Unit {
        cancel("消费方取消")
    }

    public func cancel(reason: String): Unit {
        if (cancelledFlag.compareAndSwap(false, true)) {
            send(StreamRefMsg.SubscriberCancel(reason))
        }
    }

    /** 流的结局，恰好完成一次：Completed / Cancelled / Failed */
    public func termination(): TypedPromise<StreamTermination> {
        shared.terminationPromise
    }

    public func isCancelled(): Bool {
        cancelledFlag.load()
    }

    /** 是否已有生产方挂接 */
    public func isAttached(): Bool {
        shared.attached.load()
    }

    /** 已从生产方收到的元素数（= 最后序号） */
    public func receivedCount(): Int64 {
        shared.received.load()
    }

    /** 已交付给本地 pull 的元素数 */
    public func deliveredCount(): Int64 {
        shared.delivered.load()
    }

    /** 已授予生产方的累计需求（允许发送的最大序号） */
    public func grantedDemand(): Int64 {
        shared.granted.load()
    }

    /** 观测到的最大"已收到未交付"数量：恒 ≤ bufferSize */
    public func maxBuffered(): Int64 {
        shared.maxBufferedValue.load()
    }

    /** 当前本地缓冲中的元素数 */
    public func bufferedCount(): Int64 {
        let n = shared.received.load() - shared.delivered.load()
        if (n < 0) { 0 } else { n }
    }
}

