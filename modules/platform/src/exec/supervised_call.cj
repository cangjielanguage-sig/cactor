/*
 * CActor Platform.Exec - 受监督执行（P1）
 *
 * 把任意可失败调用（工具调用、子任务、同步 IO）提交给一个受监督的临时 Actor：
 *   - 失败按监督策略重启（默认最多 3 次 / 60s 窗口），重启即重新执行 work；
 *   - 超时：取消令牌置位 + Promise 立即以 SupervisedCallTimeoutException 失败 + 请求停止工作 Actor；
 *   - 隔离：ThreadPerTask 用 DispatcherMode.ThreadPerActor，阻塞调用只占自己的线程；
 *   - 不定义任务语义：本模块不知道"工具""模型"是什么，只负责执行与监督。
 *
 * 结构：每次 submit 起一个协调 Actor（parent）+ 一个工作 Actor（child）。
 * 工作 Actor 在 setup 中执行 work（setup 失败会被监督重启并重跑 setup，见 core/typed/typed_supervision.cj）。
 * 协调 Actor 监视工作 Actor：成功消息 → 完成 Promise；工作 Actor 意外停止（重试耗尽）→ 失败；
 * 超时 → 取消 + 失败 + 停止。两者在成功后都停止，不泄漏 Actor。
 *
 * 取消契约（协作式，G1-3）：
 *   仓颉没有强杀线程的手段，`stop` 也只在两条消息之间生效——work 在 setup 里执行，正在运行的 work
 *   不会被打断。因此：
 *   1. 超时后 Promise 立刻失败，调用方不必等 work 返回；
 *   2. 令牌置位后，work 应在可中断点（循环、IO 分段、重试前）检查 `isCancellationRequested()` 并尽快返回
 *      或抛异常；阻塞 IO 应自带超时（不长于调用超时），让它有机会回到检查点；
 *   3. 令牌置位后 work 的返回值被丢弃（不回写、不进死信），抛出的异常也不再触发监督重启；
 *   4. work 返回后工作 Actor 与协调 Actor 依次停止，线程随之回收。
 *   不检查令牌、无限阻塞的 work 会一直占着它的线程（ThreadPerTask）或池线程（Actor），直到它自己返回——
 *   这是协作式取消的固有边界，调用方要保证 work 最终会返回。
 */
package cactor_platform.exec

import std.time.*
import std.sync.*
import cactor_core.actor.{DispatcherMode}
import cactor_core.typed.*
import cactor_runtime.typed.{TypedActorSystemImpl}

/** 隔离级别（P1）。Process 仅预留：本版本不支持，构造时明确拒绝而不是静默降级。 */
public enum IsolationLevel {
    /** 与普通 Actor 共享默认亲和池（适合纯计算、保证不阻塞的调用） */
    | Actor
    /** 每个调用一个专属线程（DispatcherMode.ThreadPerActor）：适合 LLM/IO 等会阻塞的调用 */
    | ThreadPerTask
    /** 预留：独立进程隔离。本版本未实现，传给 SupervisedCall 构造时抛 IllegalArgumentException。 */
    | Process
}

/** 工作 Actor 在完成前停止（监督重试耗尽、被外部停止等） */
public class SupervisedCallFailedException <: Exception {
    public init(name: String, cause: String) {
        super("受监督调用 ${name} 失败：${cause}")
    }
}

/** 受监督调用超时（取消令牌已置位，工作 Actor 已请求停止） */
public class SupervisedCallTimeoutException <: Exception {
    public let workName: String
    public let timeout: Duration

    public init(workName: String, timeout: Duration) {
        super("受监督调用 ${workName} 超时（${timeout.toMilliseconds()}ms），已请求取消")
        this.workName = workName
        this.timeout = timeout
    }
}

/** 内部协议：工作 Actor → 协调 Actor；定时器 → 协调 Actor */
enum CallMsg<T> {
    | WorkerDone(T)
    | WorkerGone
    | TimedOut
}

/** 全局序号：避免同名的并发调用互相冲突（Actor 名称在系统内唯一） */
struct CallSeq {
    static let value: AtomicInt64 = AtomicInt64(0)
}

/**
 * 受监督执行器（P1）。
 *
 * ```cangjie
 * let exec = SupervisedCall<String>(system.typed())
 * let token = ... // submit 的另一个重载会把取消令牌交给 work
 * let result = exec.submit("fetch", { token => toolCall(token) }).get(5.seconds)
 * ```
 */
public class SupervisedCall<T> {
    private let system: TypedActorSystemImpl
    private let policy: TypedSupervisorStrategy
    private let timeout: Duration
    private let isolation: IsolationLevel

    public init(system: TypedActorSystemImpl,
        policy!: TypedSupervisorStrategy = SupervisedCall<T>.defaultPolicy(),
        timeout!: Duration = Duration.second * 30,
        isolation!: IsolationLevel = IsolationLevel.ThreadPerTask) {
        match (isolation) {
            case IsolationLevel.Process =>
                throw IllegalArgumentException(
                    "SupervisedCall 不支持 IsolationLevel.Process：进程级隔离在本版本尚未实现（不会静默降级为线程隔离）。" +
                    "会阻塞的调用请用 IsolationLevel.ThreadPerTask，保证不阻塞的纯计算用 IsolationLevel.Actor")
            case _ => ()
        }
        if (timeout <= Duration.Zero) {
            throw IllegalArgumentException("timeout 必须为正数")
        }
        this.system = system
        this.policy = policy
        this.timeout = timeout
        this.isolation = isolation
    }

    /** 默认策略：失败最多重启 3 次（60s 窗口）后停止。重启会重新执行 work。 */
    public static func defaultPolicy(): TypedSupervisorStrategy {
        TypedSupervisorStrategy.restart().withLimit(3, Duration.minute)
    }

    /** 提交不关心取消的调用 */
    public func submit(name: String, work: () -> T): TypedPromise<T> {
        submit(name, { _ => work() })
    }

    /**
     * 提交调用；work 收到取消令牌，应在长循环/可中断点检查 isCancellationRequested()。
     * 超时会置位令牌、让 Promise 失败并请求停止工作 Actor，不等 work 返回；令牌置位后 work 的结果被丢弃。
     * 完整的协作式取消契约见文件头。
     */
    public func submit(name: String, work: (AskCancellationToken) -> T): TypedPromise<T> {
        let promise = TypedPromise<T>()
        let token = AskCancellationToken()
        let seq = CallSeq.value.fetchAdd(1)
        let actorName = "supervised-call-${name}-${seq}"
        let workerProps = TypedProps().withDispatcherMode(dispatchMode())
        let behavior = coordinator(name, promise, token, work, workerProps)
        // 协调 Actor 从不阻塞，用默认调度器即可；只有工作 Actor 需要专属线程。
        // 若协调者也占专属线程，每次调用要两根线程，更快触及 ThreadPerActor 的线程上限而回退到共享池
        let ref = system.actorOf<CallMsg<T>>(behavior, actorName, TypedProps())
        // tell 为空：setup 中已经启动工作 Actor；这里只是确保引用被创建后不会被优化掉
        let _ = ref
        promise
    }

    private func dispatchMode(): DispatcherMode {
        match (isolation) {
            case IsolationLevel.ThreadPerTask => DispatcherMode.ThreadPerActor
            case _ => DispatcherMode.Affinity
        }
    }

    private func coordinator(name: String, promise: TypedPromise<T>, token: AskCancellationToken,
        work: (AskCancellationToken) -> T, workerProps: TypedProps): TypedBehavior<CallMsg<T>> {
        TypedBehaviors.setup<CallMsg<T>>({ ctx =>
            let replyTo = ctx.self
            // 工作 Actor：在 setup 中执行 work。setup 抛异常 → 监督按 policy 重启 → 再次执行 work。
            let workerBehavior: TypedBehavior<CallMsg<T>> = TypedBehaviors.supervise(
                TypedBehaviors.setup<CallMsg<T>>({ _ =>
                    // 监督重启发生在超时之后时不再重跑 work：调用已经失败，重跑只会白占线程
                    if (token.isCancellationRequested()) {
                        return TypedBehaviors.stopped<CallMsg<T>>()
                    }
                    let value = try {
                        work(token)
                    } catch (e: Exception) {
                        // 取消后的异常是 work 响应取消的正常出口，不是需要监督重启的故障
                        if (token.isCancellationRequested()) {
                            return TypedBehaviors.stopped<CallMsg<T>>()
                        }
                        throw e
                    }
                    // 已取消（超时）就丢弃结果：Promise 已失败，回写只会制造死信
                    if (token.isCancellationRequested()) {
                        return TypedBehaviors.stopped<CallMsg<T>>()
                    }
                    replyTo.tell(CallMsg<T>.WorkerDone(value))
                    TypedBehaviors.same<CallMsg<T>>()
                })
            ).onFailure(policy)
            let worker = ctx.actorOf<CallMsg<T>>(workerBehavior, "worker", workerProps)
            ctx.watchWith<CallMsg<T>>(worker, CallMsg<T>.WorkerGone)
            // 超时分两路：Promise 的失败直接在调度器回调里完成，不排进协调 Actor 的邮箱——
            // 协调者与阻塞的 work 可能被调度到同一根线程（例如 ThreadPerActor 线程用尽回退到共享池），
            // 那时邮箱里的 TimedOut 要等 work 返回才会被处理，"超时"就失去意义。
            // 走系统调度器（而不是 std Timer）是为了让 ManualTime 虚拟时钟同样能驱动它。
            ctx.scheduler().scheduleOnce(timeout, CallTimeoutRef<T>(name, timeout, promise, token), ())
            // Actor 侧的收尾（停止工作 Actor 与自身）仍走消息，保持在 Actor 线程上执行
            ctx.scheduleOnce<CallMsg<T>>(timeout, ctx.self, CallMsg<T>.TimedOut)

            TypedBehaviors.receive<CallMsg<T>>({ c, message =>
                match (message) {
                    case WorkerDone(value) =>
                        promise.trySuccess(value)
                        c.stop<CallMsg<T>>(worker)
                        c.stopSelf()
                        TypedBehaviors.stopped<CallMsg<T>>()
                    case WorkerGone =>
                        promise.tryFailure(SupervisedCallFailedException(name, "工作 Actor 在完成前停止（重试耗尽或失败）"))
                        c.stopSelf()
                        TypedBehaviors.stopped<CallMsg<T>>()
                    case TimedOut =>
                        // 通常 CallTimeoutRef 已先完成失败；这里幂等地再做一次，兜住调度器回调丢失的情况
                        failOnTimeout(name, timeout, promise, token)
                        c.stop<CallMsg<T>>(worker)
                        c.stopSelf()
                        TypedBehaviors.stopped<CallMsg<T>>()
                }
            })
        })
    }
}

/**
 * 超时时先置位令牌再让 Promise 失败：调用方看到超时异常时令牌一定已可见。
 * 与 WorkerDone 并发时由 Promise 的 try* 决定胜负；输给成功结果时多置位一次令牌也无害（work 已结束）。
 */
func failOnTimeout<T>(name: String, timeout: Duration, promise: TypedPromise<T>, token: AskCancellationToken): Unit {
    if (!promise.isCompleted()) {
        token.cancel()
        promise.tryFailure(SupervisedCallTimeoutException(name, timeout))
    }
}

/** 调度器回调的落点：tell 即超时失败，不经过任何 Actor 的邮箱 */
class CallTimeoutRef<T> <: TypedActorRef<Any> {
    private let name: String
    private let timeout: Duration
    private let promise: TypedPromise<T>
    private let token: AskCancellationToken

    init(name: String, timeout: Duration, promise: TypedPromise<T>, token: AskCancellationToken) {
        this.name = name
        this.timeout = timeout
        this.promise = promise
        this.token = token
    }

    public func tell(message: Any): Unit {
        failOnTimeout(name, timeout, promise, token)
    }

    public func pathString(): String {
        "supervised-call-timeout/${name}"
    }

    public func equals(other: TypedActorRef<Any>): Bool {
        // 每次调用一个实例，路径里含调用名；只用于诊断，不参与路由
        other.pathString() == pathString()
    }
}
