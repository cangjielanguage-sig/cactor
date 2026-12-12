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

// ================= sink 阶段 =================

/** sink 阶段的可变状态：只在阶段 Actor 线程访问 */
class SinkStageState<T> {
    let streamId: String
    let exposedName: String
    let settings: StreamRefSettings
    let env: StreamRefEnv
    let shared: ConsumerShared<T>
    let consumer: StreamConsumer<T>
    let owner: Option<ActorRef>
    let buffer = ArrayDeque<Any>()
    var producer: Option<StreamPeer> = None<StreamPeer>
    var receivedSeq: Int64 = 0
    var grantedUpTo: Int64 = 0
    var deliveredCount: Int64 = 0
    var completedPending: Bool = false
    var terminal: Bool = false
    var cleaned: Bool = false

    init(streamId: String, exposedName: String, settings: StreamRefSettings, env: StreamRefEnv,
        shared: ConsumerShared<T>, consumer: StreamConsumer<T>, owner: Option<ActorRef>) {
        this.streamId = streamId
        this.exposedName = exposedName
        this.settings = settings
        this.env = env
        this.shared = shared
        this.consumer = consumer
        this.owner = owner
    }
}

func sinkStage<T>(st: SinkStageState<T>): TypedBehavior<StreamRefMsg> {
    TypedBehaviors.setup<StreamRefMsg>({ ctx =>
        st.consumer.bind(ctx.self)
        ctx.timers.startSingleTimer(KEY_SUBSCRIPTION_TIMEOUT, StreamRefMsg.SubscriptionTimeout,
            st.settings.subscriptionTimeout)
        if (let Some(o) <- st.owner) {
            // 属主（消费该流的本地 Actor）停止 = 整条流结束：不能让远端生产方继续生成
            if (let Some(c) <- ctx.toClassic()) {
                c.watch(o)
            }
        }
        TypedBehaviors.receive<StreamRefMsg>({ c, msg => sinkOnMessage<T>(st, c, msg) })
            .receiveSignal({ c, sig => sinkOnSignal<T>(st, c, sig) })
    })
}

func sinkOnMessage<T>(st: SinkStageState<T>, ctx: TypedActorContext<StreamRefMsg>,
    msg: StreamRefMsg): TypedBehavior<StreamRefMsg> {
    if (st.terminal) {
        return TypedBehaviors.same<StreamRefMsg>()
    }
    let sid = msg.streamIdOrEmpty()
    if (!sid.isEmpty() && sid != st.streamId) {
        streamRefLog.warn("SinkRef ${st.streamId} 收到其他流 ${sid} 的消息，忽略")
        return TypedBehaviors.same<StreamRefMsg>()
    }
    match (msg) {
        case StreamRefMsg.Subscribe(_, location, ver) =>
            match (st.env.resolveRemote(location)) {
                case Some(peer) => sinkOnProducerSubscribe<T>(st, ctx, peer, ver)
                case None =>
                    streamRefLog.warn("SinkRef ${st.streamId} 收到无法解析的生产方位置 ${location}，忽略")
                    TypedBehaviors.same<StreamRefMsg>()
            }
        case StreamRefMsg.SubscribeLocal(_, ref, ver) =>
            sinkOnProducerSubscribe<T>(st, ctx, StreamPeer(ref, None<RemoteActorRef>, ref.pathString()), ver)
        case StreamRefMsg.Element(_, seq, value) => sinkOnElement<T>(st, ctx, seq, value)
        case StreamRefMsg.Completed(_, lastSeq) => sinkOnCompleted<T>(st, ctx, lastSeq)
        case StreamRefMsg.Failed(_, reason) =>
            sinkTerminate<T>(st, ctx, StreamTermination.Failed(reason), Some(StreamRefRemoteFailureException(reason)),
                None<String>)
        case StreamRefMsg.ConsumerPull =>
            match (sinkPull<T>(st, ctx)) {
                case Some(b) => b
                case None =>
                    sinkSendDemand<T>(st, ctx)
                    TypedBehaviors.same<StreamRefMsg>()
            }
        case StreamRefMsg.SubscriberCancel(reason) =>
            sinkTerminate<T>(st, ctx, StreamTermination.Cancelled(reason), None<StreamRefException>,
                Some("消费方取消：${reason}"))
        case StreamRefMsg.SubscriptionTimeout =>
            if (st.producer.isNone()) {
                let reason = "subscription timeout：${st.settings.subscriptionTimeout} 内没有生产方挂接"
                sinkTerminate<T>(st, ctx, StreamTermination.Failed(reason),
                    Some(StreamRefSubscriptionTimeoutException(reason)), None<String>)
            } else {
                TypedBehaviors.same<StreamRefMsg>()
            }
        case StreamRefMsg.IdleTimeout =>
            if (st.grantedUpTo > st.receivedSeq) {
                let reason = "idle timeout：已授予需求至 #${st.grantedUpTo}，但生产方在 " +
                    "${st.settings.idleTimeout ?? Duration.Zero} 内没有发来任何消息"
                sinkTerminate<T>(st, ctx, StreamTermination.Failed(reason),
                    Some(StreamRefIdleTimeoutException(reason)), Some("消费方失败：${reason}"))
            } else {
                TypedBehaviors.same<StreamRefMsg>()
            }
        case StreamRefMsg.TerminationDeadline =>
            let reason = "生产方已终止，宽限期 ${st.settings.finalTerminationSignalDeadline} 内没有收到终止信号"
            sinkTerminate<T>(st, ctx, StreamTermination.Failed(reason),
                Some(StreamRefPeerTerminatedException(reason)), None<String>)
        case _ =>
            streamRefLog.debug("SinkRef ${st.streamId} 忽略消息 ${sid}")
            TypedBehaviors.same<StreamRefMsg>()
    }
}

func sinkOnProducerSubscribe<T>(st: SinkStageState<T>, ctx: TypedActorContext<StreamRefMsg>, peer: StreamPeer,
    ver: Int64): TypedBehavior<StreamRefMsg> {
    if (ver != STREAM_REF_PROTOCOL_VERSION) {
        peer.tellQuietly(StreamRefMsg.Rejected(st.streamId,
            "协议版本不符：sink ${STREAM_REF_PROTOCOL_VERSION}，生产方 ${ver}"))
        return TypedBehaviors.same<StreamRefMsg>()
    }
    match (st.producer) {
        case Some(existing) =>
            if (existing.key == peer.key) {
                // 同一个生产方重发 Subscribe（例如它以为前一条丢了）：幂等确认
                existing.tellQuietly(StreamRefMsg.OnSubscribe(st.streamId))
            } else {
                // 单次挂接：一个 SinkRef 只允许一个生产方，第二个明确拒绝，不影响第一个
                peer.tellQuietly(StreamRefMsg.Rejected(st.streamId,
                    "SinkRef 只能挂接一个生产方，已被 ${existing.key} 挂接"))
            }
            TypedBehaviors.same<StreamRefMsg>()
        case None =>
            st.producer = Some(peer)
            st.shared.attached.store(true)
            ctx.timers.cancel(KEY_SUBSCRIPTION_TIMEOUT)
            st.env.watchPeer(ctx, peer)
            peer.tellQuietly(StreamRefMsg.OnSubscribe(st.streamId))
            // 初始信用 = 本地缓冲容量；之后每交付 bufferSize/2 个再补一次
            sinkSendDemand<T>(st, ctx)
            TypedBehaviors.same<StreamRefMsg>()
    }
}

func sinkOnElement<T>(st: SinkStageState<T>, ctx: TypedActorContext<StreamRefMsg>, seq: Int64,
    value: Any): TypedBehavior<StreamRefMsg> {
    if (st.producer.isNone()) {
        return sinkProtocolFailure<T>(st, ctx, "挂接确认之前收到元素 #${seq}")
    }
    let expected = st.receivedSeq + 1
    if (seq < expected) {
        return sinkProtocolFailure<T>(st, ctx, "重复元素：收到 #${seq}，期望 #${expected}")
    }
    if (seq > expected) {
        return sinkProtocolFailure<T>(st, ctx, "元素缺号：收到 #${seq}，期望 #${expected}（中间有元素丢失）")
    }
    if (seq > st.grantedUpTo) {
        return sinkProtocolFailure<T>(st, ctx, "元素 #${seq} 超出已授予的需求 #${st.grantedUpTo}")
    }
    if (let Some(u) <- (value as StreamRefUndecodable)) {
        return sinkProtocolFailure<T>(st, ctx, "元素 #${seq} 无法解码：${u.reason}")
    }
    st.receivedSeq = seq
    st.shared.received.store(seq)
    st.buffer.addLast(value)
    let unconsumed = st.receivedSeq - st.deliveredCount
    if (unconsumed > st.shared.maxBufferedValue.load()) {
        st.shared.maxBufferedValue.store(unconsumed)
    }
    restartSinkIdleTimer(st, ctx)
    // 先交付给等着的 pull，再按空出的格子补信用
    match (sinkPull<T>(st, ctx)) {
        case Some(b) => return b
        case None => sinkSendDemand<T>(st, ctx)
    }
    TypedBehaviors.same<StreamRefMsg>()
}

/**
 * 消费方 pull：有挂起 pull 且缓冲非空时交付一个；排空且已收到 Completed 时完成流。
 * 返回 Some(behavior) 表示流已终止，调用方必须返回该 behavior（阶段已 stopped）。
 */
func sinkPull<T>(st: SinkStageState<T>, ctx: TypedActorContext<StreamRefMsg>): Option<TypedBehavior<StreamRefMsg>> {
    if (st.terminal) {
        return Some(TypedBehaviors.same<StreamRefMsg>())
    }
    if (!st.buffer.isEmpty() && st.shared.hasPendingPull()) {
        match (st.buffer.removeFirst()) {
            case Some(value) =>
                match (st.shared.deliverAny(value)) {
                    case DeliverResult.Delivered =>
                        st.deliveredCount++
                        st.shared.delivered.store(st.deliveredCount)
                    case DeliverResult.TypeMismatch =>
                        return Some(sinkProtocolFailure<T>(st, ctx, "元素类型与 SinkRef 声明的类型不符"))
                    case DeliverResult.NoWaiter =>
                        // 与 finish 竞争时理论上不会发生；放回队首，绝不丢元素
                        st.buffer.addFirst(value)
                }
            case None => ()
        }
    }
    if (st.completedPending && st.buffer.isEmpty()) {
        return Some(sinkTerminate<T>(st, ctx, StreamTermination.Completed, None<StreamRefException>, None<String>))
    }
    None<TypedBehavior<StreamRefMsg>>
}

func sinkOnCompleted<T>(st: SinkStageState<T>, ctx: TypedActorContext<StreamRefMsg>,
    lastSeq: Int64): TypedBehavior<StreamRefMsg> {
    if (st.producer.isNone()) {
        return sinkProtocolFailure<T>(st, ctx, "挂接确认之前收到 Completed")
    }
    if (lastSeq != st.receivedSeq) {
        return sinkProtocolFailure<T>(st, ctx,
            "完成序号不符：生产方最后序号 ${lastSeq}，本端只收到 ${st.receivedSeq}（有元素丢失）")
    }
    st.completedPending = true
    // 已收到终止信号：对端随后停止是正常现象，不能再按"没有终止信号"失败（缓冲可能还在慢慢排空）
    ctx.timers.cancel(KEY_TERMINATION_DEADLINE)
    if (st.buffer.isEmpty()) {
        return sinkTerminate<T>(st, ctx, StreamTermination.Completed, None<StreamRefException>, None<String>)
    }
    // 缓冲里还有元素：等本地消费方逐个 pull 完再发终止信号
    TypedBehaviors.same<StreamRefMsg>()
}

/** 预取窗口：目标 = 已交付 + bufferSize；空出至少一半窗口才补发，减少 Demand 消息数 */
func sinkSendDemand<T>(st: SinkStageState<T>, ctx: TypedActorContext<StreamRefMsg>): Unit {
    if (st.completedPending) {
        return
    }
    match (st.producer) {
        case Some(peer) =>
            let target = st.deliveredCount + st.settings.bufferSize
            let threshold = if (st.settings.bufferSize / 2 < 1) { 1 } else { st.settings.bufferSize / 2 }
            if (target - st.grantedUpTo >= threshold) {
                st.grantedUpTo = target
                st.shared.granted.store(target)
                peer.tellQuietly(StreamRefMsg.Demand(st.streamId, target))
                restartSinkIdleTimer(st, ctx)
            }
        case None => ()
    }
}

func restartSinkIdleTimer<T>(st: SinkStageState<T>, ctx: TypedActorContext<StreamRefMsg>): Unit {
    if (let Some(d) <- st.settings.idleTimeout) {
        if (st.producer.isSome() && st.grantedUpTo > st.receivedSeq) {
            ctx.timers.startSingleTimer(KEY_IDLE_TIMEOUT, StreamRefMsg.IdleTimeout, d)
        } else {
            ctx.timers.cancel(KEY_IDLE_TIMEOUT)
        }
    }
}

/** 本端协议违例：以协议异常结束，并告诉生产方取消（它继续发也只会被拒） */
func sinkProtocolFailure<T>(st: SinkStageState<T>, ctx: TypedActorContext<StreamRefMsg>,
    message: String): TypedBehavior<StreamRefMsg> {
    sinkTerminate<T>(st, ctx, StreamTermination.Failed(message), Some(StreamRefProtocolException(message)),
        Some("消费方失败：${message}"))
}

/**
 * 统一的终止路径：先记录恰好一次的结局，再按需通知生产方。
 * cancelReason 为 Some 时向生产方发 Cancel（生产方据此停止生成）。
 */
func sinkTerminate<T>(st: SinkStageState<T>, ctx: TypedActorContext<StreamRefMsg>, t: StreamTermination,
    err: Option<StreamRefException>, cancelReason: Option<String>): TypedBehavior<StreamRefMsg> {
    if (st.terminal) {
        return TypedBehaviors.same<StreamRefMsg>()
    }
    st.terminal = true
    st.shared.finish(t, err)
    if (let Some(reason) <- cancelReason) {
        if (let Some(p) <- st.producer) {
            p.tellQuietly(StreamRefMsg.Cancel(st.streamId, reason))
        }
    }
    sinkCleanup<T>(st, ctx)
    TypedBehaviors.stopped<StreamRefMsg>()
}

func sinkCleanup<T>(st: SinkStageState<T>, ctx: TypedActorContext<StreamRefMsg>): Unit {
    if (st.cleaned) {
        return
    }
    st.cleaned = true
    st.buffer.clear()
    ctx.timers.cancelAll()
    if (let Some(p) <- st.producer) {
        st.env.unwatchPeer(ctx, p)
    }
    st.env.unexpose(st.exposedName)
}

func sinkOnSignal<T>(st: SinkStageState<T>, ctx: TypedActorContext<StreamRefMsg>,
    sig: TypedSignal): TypedBehavior<StreamRefMsg> {
    match (sig) {
        case t: TypedTerminated =>
            if (st.terminal) {
                return TypedBehaviors.same<StreamRefMsg>()
            }
            if (isPeerRef(st.producer, t.ref)) {
                if (st.completedPending) {
                    // 终止信号已经收到，只是在等本地 pull 排空缓冲
                    return TypedBehaviors.same<StreamRefMsg>()
                }
                if (st.settings.finalTerminationSignalDeadline > Duration.Zero) {
                    // Completed/Failed 走普通消息通道、DEATH 走系统通道，后者可能先到（同进程也会）；
                    // 给终止信号一个宽限期，避免把正常完成误判成"对端消失"
                    ctx.timers.startSingleTimer(KEY_TERMINATION_DEADLINE, StreamRefMsg.TerminationDeadline,
                        st.settings.finalTerminationSignalDeadline)
                    return TypedBehaviors.same<StreamRefMsg>()
                }
                let reason = "生产方已终止且没有发出终止信号"
                return sinkTerminate<T>(st, ctx, StreamTermination.Failed(reason),
                    Some(StreamRefPeerTerminatedException(reason)), None<String>)
            }
            if (let Some(o) <- st.owner) {
                if (o.path.toString() == t.ref.path.toString()) {
                    let reason = "SinkRef 属主终止：${o.path.toString()}"
                    return sinkTerminate<T>(st, ctx, StreamTermination.Failed(reason),
                        Some(StreamRefPeerTerminatedException(reason)), Some("SinkRef 属主终止"))
                }
            }
            TypedBehaviors.same<StreamRefMsg>()
        case _: PostStop =>
            // 被外部停止（system.stop、系统关闭）而没有走终止路径：仍要恰好一个结局并取消生产方
            if (!st.terminal) {
                st.terminal = true
                let reason = "SinkRef 阶段已停止"
                st.shared.finish(StreamTermination.Failed(reason), Some(StreamRefPeerTerminatedException(reason)))
                if (let Some(p) <- st.producer) {
                    p.tellQuietly(StreamRefMsg.Cancel(st.streamId, reason))
                }
            }
            sinkCleanup<T>(st, ctx)
            TypedBehaviors.same<StreamRefMsg>()
        case _ => TypedBehaviors.same<StreamRefMsg>()
    }
}

