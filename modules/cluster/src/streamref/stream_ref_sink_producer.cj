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

// ================= 生产方（远端把元素推进来） =================

/** 生产方阶段的可变状态：只在阶段 Actor 线程访问 */
class SinkProducerState {
    let streamId: String
    let exposedName: String
    let settings: StreamRefSettings
    let shared: ProducerShared
    let env: StreamRefEnv
    let sink: StreamPeer
    let owner: Option<ActorRef>
    let pending = ArrayList<Any>()
    var attached: Bool = false
    var sentSeq: Int64 = 0
    var grantedUpTo: Int64 = 0
    var completing: Bool = false
    var terminal: Bool = false
    var cleaned: Bool = false

    init(streamId: String, exposedName: String, settings: StreamRefSettings, shared: ProducerShared,
        env: StreamRefEnv, sink: StreamPeer, owner: Option<ActorRef>) {
        this.streamId = streamId
        this.exposedName = exposedName
        this.settings = settings
        this.shared = shared
        this.env = env
        this.sink = sink
        this.owner = owner
    }
}

/**
 * SinkRef 的生产方句柄：既可以直接 offer（逐 token 推送），也可以直接作为 Reactive Streams
 * Subscriber 交给 `Sinks.fromSubscriber`（它只在本端有空位时向上游请求一个元素）。
 *
 * ```
 * let producer = refs.asSink<String>(sinkRef)     // 立即向远端 sink 挂接
 * producer.offer("Hello")                         // Enqueued / Backpressured / Closed
 * Sources.from(...).runWith(Sinks.fromSubscriber<String>(producer), system)
 * producer.termination().onComplete { t => ... }  // Cancelled：sink 取消/失败/属主停止
 * ```
 */
public class SinkRefProducer<T> <: StreamWriter<T> & Subscriber<T> {
    let shared: ProducerShared
    let stage: TypedActorRef<StreamRefMsg>
    private var adapter: Option<ProducerSubscriber<T>> = None<ProducerSubscriber<T>>

    init(shared: ProducerShared, stage: TypedActorRef<StreamRefMsg>, env: StreamRefEnv) {
        this.shared = shared
        this.stage = stage
        attachAdapter(env)
    }

    private func attachAdapter(env: StreamRefEnv): Unit {
        let a = ProducerSubscriber<T>(this)
        let pump = env.system.typedActorOf<RefPump>(producerSubscriberBehavior<T>(a),
            "streamref-pump-${env.nextStreamId()}")
        a.bind(pump)
        adapter = Some(a)
    }

    /** 非阻塞投递：Enqueued / Backpressured（缓冲满）/ Closed（流已结束） */
    public func offer(element: T): OfferResult {
        let r = shared.tryReserve()
        if (r.isEnqueued()) {
            stage.tell(StreamRefMsg.Offer(element))
        }
        r
    }

    /** 有空位时完成为 true；流已结束时完成为 false */
    public func whenReady(): TypedPromise<Bool> {
        shared.whenReady()
    }

    /** 已投递的元素全部发出后发送 Completed */
    public func complete(): Unit {
        stage.tell(StreamRefMsg.ProducerComplete)
    }

    /** 立即以 Failed(reason) 结束（未发出的元素丢弃），sink 侧收到 onError */
    public func fail(reason: String): Unit {
        stage.tell(StreamRefMsg.ProducerFail(reason))
    }

    /** 流的结局，恰好完成一次：Completed / Cancelled（sink 取消、失败或属主停止）/ Failed */
    public func termination(): TypedPromise<StreamTermination> {
        shared.terminationPromise
    }

    public func isClosed(): Bool {
        shared.isClosed()
    }

    /** 是否已被 sink 接受挂接 */
    public func isAttached(): Bool {
        shared.attached.load()
    }

    /** 已发到线上的元素数（= 最后序号） */
    public func sentCount(): Int64 {
        shared.sent.load()
    }

    /** sink 授予的累计需求（允许发送的最大序号） */
    public func grantedDemand(): Int64 {
        shared.granted.load()
    }

    /** 已 offer、尚未发上线的元素数（≤ bufferSize） */
    public func bufferedCount(): Int64 {
        shared.bufferedCount()
    }

    /** 发送时观测到的最大超发量 max(seq - grantedUpTo)：构造上恒为 0 */
    public func maxOverGrant(): Int64 {
        shared.maxOutstanding.load()
    }

    public func stageRef(): TypedActorRef<StreamRefMsg> {
        stage
    }

    // ---------- Reactive Streams Subscriber ----------
    // 委托给 ProducerSubscriber：只有本端有空位时才向上游 request(1)，不无界预读。

    public func onSubscribe(subscription: Subscription): Unit {
        adapter.getOrThrow().onSubscribe(subscription)
    }

    public func onNext(element: T): Unit {
        adapter.getOrThrow().onNext(element)
    }

    public func onError(cause: Exception): Unit {
        adapter.getOrThrow().onError(cause)
    }

    public func onComplete(): Unit {
        adapter.getOrThrow().onComplete()
    }
}

func sinkProducerStage(st: SinkProducerState): TypedBehavior<StreamRefMsg> {
    TypedBehaviors.setup<StreamRefMsg>({ ctx =>
        ctx.timers.startSingleTimer(KEY_SUBSCRIPTION_TIMEOUT, StreamRefMsg.SubscriptionTimeout,
            st.settings.subscriptionTimeout)
        if (let Some(o) <- st.owner) {
            if (let Some(c) <- ctx.toClassic()) {
                c.watch(o)
            }
        }
        // 先监视并暴露自己，再挂接：sink 的 OnSubscribe/Demand 要能回送到这里
        st.env.watchPeer(ctx, st.sink)
        var selfLocation = ""
        if (st.sink.isRemote()) {
            try {
                selfLocation = st.env.expose(st.exposedName, ctx.self)
            } catch (e: Exception) {
                return sinkProducerTerminate(st, ctx,
                    StreamTermination.Failed("SinkRef 生产方暴露失败：${e.message}"), false)
            }
        }
        let behavior = TypedBehaviors.receive<StreamRefMsg>({ c, msg => sinkProducerOnMessage(st, c, msg) })
            .receiveSignal({ c, sig => sinkProducerOnSignal(st, c, sig) })
        let attach = if (st.sink.isRemote()) {
            StreamRefMsg.Subscribe(st.streamId, selfLocation, STREAM_REF_PROTOCOL_VERSION)
        } else {
            StreamRefMsg.SubscribeLocal(st.streamId, ctx.self, STREAM_REF_PROTOCOL_VERSION)
        }
        try {
            st.sink.ref.tell(attach)
        } catch (e: Exception) {
            return sinkProducerTerminate(st, ctx,
                StreamTermination.Failed("无法向 SinkRef 发送挂接请求：${e.message}"), false)
        }
        behavior
    })
}

func sinkProducerOnMessage(st: SinkProducerState, ctx: TypedActorContext<StreamRefMsg>,
    msg: StreamRefMsg): TypedBehavior<StreamRefMsg> {
    if (st.terminal) {
        return TypedBehaviors.same<StreamRefMsg>()
    }
    let sid = msg.streamIdOrEmpty()
    if (!sid.isEmpty() && sid != st.streamId) {
        return TypedBehaviors.same<StreamRefMsg>()
    }
    match (msg) {
        case StreamRefMsg.OnSubscribe(_) =>
            if (!st.attached) {
                st.attached = true
                st.shared.attached.store(true)
                ctx.timers.cancel(KEY_SUBSCRIPTION_TIMEOUT)
                sinkProducerFlush(st, ctx)
            }
            TypedBehaviors.same<StreamRefMsg>()
        case StreamRefMsg.Rejected(_, reason) =>
            sinkProducerTerminate(st, ctx, StreamTermination.Failed("挂接被拒绝：${reason}"), false)
        case StreamRefMsg.Demand(_, upTo) =>
            if (st.attached && upTo > st.grantedUpTo) {
                st.grantedUpTo = upTo
                st.shared.granted.store(upTo)
                return sinkProducerFlush(st, ctx)
            }
            TypedBehaviors.same<StreamRefMsg>()
        case StreamRefMsg.Cancel(_, reason) =>
            sinkProducerTerminate(st, ctx, StreamTermination.Cancelled(reason), false)
        case StreamRefMsg.Offer(value) =>
            st.pending.add(value)
            sinkProducerFlush(st, ctx)
        case StreamRefMsg.ProducerComplete =>
            st.completing = true
            sinkProducerFlush(st, ctx)
        case StreamRefMsg.ProducerFail(reason) =>
            sinkProducerTerminate(st, ctx, StreamTermination.Failed(reason), true)
        case StreamRefMsg.SubscriptionTimeout =>
            if (!st.attached) {
                sinkProducerTerminate(st, ctx, StreamTermination.Failed(
                    "subscription timeout：${st.settings.subscriptionTimeout} 内没有收到 sink 的挂接确认"), false)
            } else {
                TypedBehaviors.same<StreamRefMsg>()
            }
        case StreamRefMsg.TerminationDeadline =>
            sinkProducerTerminate(st, ctx, StreamTermination.Cancelled("sink 已终止且没有发出终止信号"), false)
        case _ => TypedBehaviors.same<StreamRefMsg>()
    }
}

/** 在已授予需求内把排队元素发上线；完成请求且队列清空时发 Completed */
func sinkProducerFlush(st: SinkProducerState, ctx: TypedActorContext<StreamRefMsg>): TypedBehavior<StreamRefMsg> {
    if (!st.attached) {
        return TypedBehaviors.same<StreamRefMsg>()
    }
    var released: Int64 = 0
    while (!st.pending.isEmpty() && st.sentSeq < st.grantedUpTo) {
        let value = st.pending.remove(at: 0)
        released++
        let seq = st.sentSeq + 1
        try {
            st.sink.ref.tell(StreamRefMsg.Element(st.streamId, seq, value))
        } catch (e: Exception) {
            // 元素编码失败在发送侧大声失败，并告诉 sink 原因（不能静默丢元素）
            st.shared.release(released)
            let reason = "元素 #${seq} 发送失败：${e.message}"
            return sinkProducerTerminate(st, ctx, StreamTermination.Failed(reason), true)
        }
        st.sentSeq = seq
        st.shared.sent.store(seq)
        let over = seq - st.grantedUpTo
        if (over > st.shared.maxOutstanding.load()) {
            st.shared.maxOutstanding.store(over)
        }
    }
    if (released > 0) {
        st.shared.release(released)
    }
    if (st.completing && st.pending.isEmpty()) {
        st.sink.tellQuietly(StreamRefMsg.Completed(st.streamId, st.sentSeq))
        return sinkProducerTerminate(st, ctx, StreamTermination.Completed, false)
    }
    TypedBehaviors.same<StreamRefMsg>()
}

func sinkProducerTerminate(st: SinkProducerState, ctx: TypedActorContext<StreamRefMsg>,
    t: StreamTermination, notifySinkFailure: Bool): TypedBehavior<StreamRefMsg> {
    if (st.terminal) {
        return TypedBehaviors.same<StreamRefMsg>()
    }
    st.terminal = true
    let dropped = st.pending.size
    st.pending.clear()
    if (dropped > 0) {
        st.shared.release(dropped)
    }
    if (notifySinkFailure && st.attached) {
        st.sink.tellQuietly(StreamRefMsg.Failed(st.streamId, t.reason()))
    }
    st.shared.close(t)
    sinkProducerCleanup(st, ctx)
    TypedBehaviors.stopped<StreamRefMsg>()
}

func sinkProducerCleanup(st: SinkProducerState, ctx: TypedActorContext<StreamRefMsg>): Unit {
    if (st.cleaned) {
        return
    }
    st.cleaned = true
    ctx.timers.cancelAll()
    st.env.unwatchPeer(ctx, st.sink)
    st.env.unexpose(st.exposedName)
}

func sinkProducerOnSignal(st: SinkProducerState, ctx: TypedActorContext<StreamRefMsg>,
    sig: TypedSignal): TypedBehavior<StreamRefMsg> {
    match (sig) {
        case t: TypedTerminated =>
            if (st.terminal) {
                return TypedBehaviors.same<StreamRefMsg>()
            }
            if (isPeerRef(Some(st.sink), t.ref)) {
                if (st.settings.finalTerminationSignalDeadline > Duration.Zero) {
                    // Cancel / Completed 走普通通道、DEATH 走系统通道：给终止信号一个宽限期
                    ctx.timers.startSingleTimer(KEY_TERMINATION_DEADLINE, StreamRefMsg.TerminationDeadline,
                        st.settings.finalTerminationSignalDeadline)
                    return TypedBehaviors.same<StreamRefMsg>()
                }
                // sink 阶段或节点没了：等同取消，让上游（例如 LLM 调用）停下
                return sinkProducerTerminate(st, ctx,
                    StreamTermination.Cancelled("消费方终止：${t.ref.path.toString()}"), false)
            }
            if (let Some(o) <- st.owner) {
                if (o.path.toString() == t.ref.path.toString()) {
                    let reason = "生产方属主终止：${o.path.toString()}"
                    return sinkProducerTerminate(st, ctx, StreamTermination.Failed(reason), true)
                }
            }
            TypedBehaviors.same<StreamRefMsg>()
        case _: PostStop =>
            if (!st.terminal) {
                st.terminal = true
                let reason = "SinkRef 生产方阶段已停止"
                let dropped = st.pending.size
                st.pending.clear()
                if (dropped > 0) {
                    st.shared.release(dropped)
                }
                if (st.attached) {
                    st.sink.tellQuietly(StreamRefMsg.Failed(st.streamId, reason))
                }
                st.shared.close(StreamTermination.Failed(reason))
            }
            sinkProducerCleanup(st, ctx)
            TypedBehaviors.same<StreamRefMsg>()
        case _ => TypedBehaviors.same<StreamRefMsg>()
    }
}
