/*
 * Copyright (c) 2024. All rights reserved.
 * CActor - 核心Actor接口
 * 基于仓颉语言特性的高性能Actor系统
 */
package cactor_core.actor

import std.time.*
import cactor_core.message.*

/**
 * Actor生命周期状态
 */
public enum ActorLifecycleState {
    | Created      // 已创建，未启动
    | Starting     // 启动中
    | Running      // 运行中
    | Stopping     // 停止中
    | Stopped      // 已停止
    | Failed       // 失败状态
    | Restarting   // 重启中
    
    public func toInt64(): Int64 {
        match (this) {
            case Created => 0
            case Starting => 1
            case Running => 2
            case Stopping => 3
            case Stopped => 4
            case Failed => 5
            case Restarting => 6
        }
    }
    
    public static func fromInt64(value: Int64): ActorLifecycleState {
        match (value) {
            case 0 => Created
            case 1 => Starting
            case 2 => Running
            case 3 => Stopping
            case 4 => Stopped
            case 5 => Failed
            case 6 => Restarting
            case _ => Stopped
        }
    }
}

/**
 * Actor基础接口
 * 定义Actor的核心行为和生命周期
 */
public interface Actor {
    /**
     * Actor的唯一名称
     */
    prop name: String

    /**
     * Actor的功能描述
     */
    prop description: String

    /**
     * 处理接收到的消息
     * @param message 接收到的消息
     * @param context Actor上下文
     * @return 消息处理结果
     */
    func receive(message: Message, context: ActorContext): MessageResult

    /**
     * 启动时在 Actor 自己的线程中、onStarted 与第一条消息之前调用（与 Akka 相同）。
     * 抛出异常视为启动失败（ActorInitializationException），默认监督策略停止该 Actor。
     * 重启后的新实例由 postRestart 的默认实现调用它
     */
    func preStart(): Unit {
        // 默认空实现
    }

    /**
     * 历史遗留钩子：运行时从不调用它（postRestart 的默认实现此前调用它，E33 起改为 preStart）
     */
    func postStart(): Unit {
        // 默认空实现
    }

    /**
     * Actor停止前的清理操作
     * 在Actor停止处理消息前调用
     */
    func preStop(): Unit {
        // 默认空实现
    }

    /**
     * Actor停止后的清理操作
     * 在Actor完全停止后调用
     */
    func postStop(): Unit {
        // 默认空实现
    }

    /**
     * 重启前在旧实例上调用。默认与 Akka 相同：调用 postStop() 释放旧实例的资源。
     * 之后运行时停止全部子 Actor，并等它们全部终止后才创建新实例
     */
    func preRestart(reason: Exception): Unit {
        postStop()
    }

    /**
     * 重启后在新实例上调用（onStarted 之前）。默认与 Akka 相同：调用 preStart()
     */
    func postRestart(reason: Exception): Unit {
        preStart()
    }

    /**
     * 在 Actor 自己的执行线程中、处理第一条消息之前调用（重启后的新实例同样会调用）。
     * 与 preStart 不同，这里可以使用完整的上下文：创建子 Actor、启动定时器、监视其他 Actor 等。
     * 抛出异常按消息处理失败交给监督策略处理。
     */
    func onStarted(context: ActorContext): Unit {
        // 默认空实现
    }

    /**
     * 本 Actor 作为父 Actor 时，对其子 Actor 使用的监督策略（对标 Akka 的 supervisorStrategy）。
     * 返回 None 时使用系统默认策略：OneForOne，异常时重启，1 分钟内最多 10 次。
     * 子 Actor 的 Props 若通过 withSupervisorStrategy 指定了策略，以 Props 为准。
     */
    func supervisorStrategy(): Option<SupervisionStrategy> {
        None<SupervisionStrategy>
    }
}



/**
 * Actor路径
 * 唯一标识Actor在系统中的位置
 */
public struct ActorPath {
    private let system: String
    private let path: String

    public init(system: String, path: String) {
        this.system = system
        this.path = path
    }

    public func getSystem(): String {
        system
    }

    public func getPath(): String {
        path
    }

    public func toString(): String {
        "cactor://${system}${path}"
    }

    public func parent(): Option<ActorPath> {
        // 当前恒返回 None：ActorPath 未保存路径分段，无法解析父路径
        None
    }

    public func child(name: String): ActorPath {
        ActorPath(system, "${path}/${name}")
    }

    public func equals(other: ActorPath): Bool {
        system == other.system && path == other.path
    }

    public func hashCode(): Int32 {
        // 必须把 path 计入：只哈希 system 会让同一系统下所有 Actor 路径哈希相同，
        // 放进 HashMap/HashSet 后退化为链表（P2-1）。equals 已比较 system+path，这里与之保持一致。
        Int32(toString().hashCode() & 0x7FFFFFFF)
    }
}

/**
 * Actor工厂接口
 * 用于创建Actor实例
 */
public interface ActorFactory<T> where T <: Actor {
    /**
     * 创建Actor实例
     * @return 新的Actor实例
     */
    func create(): T

    /**
     * 取出底层创建闭包（不经过本工厂对象）。
     *
     * 运行时每个 Actor Cell 只保留这个闭包用于重启时重建实例；若 Cell 保留的是
     * "闭包 → Props → ActorFactory → 闭包"这条链，则每个 Actor 会多留住一个
     * Props 副本与一个 SimpleActorFactory 对象（约 90 字节/个，百万级 Actor 场景可观）。
     * 默认实现保持语义不变，只是多一层包装。
     */
    func rawCreator(): () -> T {
        { => this.create() }
    }
}

/**
 * 简单Actor工厂实现
 */
public class SimpleActorFactory<T> <: ActorFactory<T> where T <: Actor {
    private let creator: () -> T

    public init(creator: () -> T) {
        this.creator = creator
    }

    public func create(): T {
        creator()
    }

    /** 直接交出底层闭包：调用方（如 Actor Cell）不必连本工厂对象一起留住 */
    public func rawCreator(): () -> T {
        creator
    }
}

/**
 * Props - Actor创建配置
 * 参考Akka的Props设计
 */
/**
 * 有界邮箱满时的处理方式（对标 Akka BoundedMailbox 的 pushTimeout 与 Reactive Streams 的溢出策略）
 */
public enum MailboxOverflow {
    /** 丢弃新消息并计为死信（默认，发送方不受影响） */
    | DropNew
    /** 丢弃新消息并向发送方抛出 MailboxFullException */
    | Fail
    /**
     * 发送方等待空位（条件变量，接收方出队时唤醒），最多等待给定时长；超时后按 DropNew 处理。
     * 只对 Actor 之外的生产者（main、外部线程、blocking 调度器上的 Actor）生效：在默认调度器的 Actor 里发送时
     * 不等待、直接按超时处理并告警一次——等待会占住工作线程，接收方若在同一线程上就是死锁（E39）
     */
    | Block(Duration)
}

/**
 * 调度模式（A1）：决定一个 Actor 在哪个执行单元上运行。
 *
 * 仓颉线程是用户态轻量线程、M:N 且支持抢占（见 docs/plan/20261117-actor.md §2.2），
 * 因此"每个 Actor 一根线程"是可行且廉价的；阻塞式调用（LLM 等待、同步 IO、阻塞式 foreign）
 * 只让当前线程停下，不会拖慢同进程的其他 Actor。
 */
public enum DispatcherMode {
    /**
     * 亲和池（默认）：高吞吐、低延迟，多个 Actor 共享一个工作线程。
     * 在 receive 中阻塞会拖慢同一工作线程上的其他 Actor。
     */
    | Affinity

    /**
     * 每 Actor 一根专属线程：阻塞天然隔离，适合 LLM/IO 密集或数量随会话增长的 Actor。
     * 线程池化并回收空闲线程（CACTOR_THREAD_PER_ACTOR_IDLE_MS，默认 10s），
     * 线程总数上限由 CACTOR_THREAD_PER_ACTOR_MAX（默认 1024）约束。
     */
    | ThreadPerActor

    /** 共享的独立阻塞线程池：适合"少量、长期阻塞"的专用 Actor（现有 BlockingCellExecutor） */
    | Blocking
}

/** 调度模式对应的调度器名（Props.dispatcher 使用的字符串） */
public func dispatcherName(mode: DispatcherMode): String {
    match (mode) {
        case DispatcherMode.Affinity => "default"
        case DispatcherMode.ThreadPerActor => "thread-per-actor"
        case DispatcherMode.Blocking => "blocking"
    }
}

/** 邮箱已满（MailboxOverflow.Fail） */
public class MailboxFullException <: Exception {
    public init(message: String) {
        super(message)
    }
}

public struct Props<T> where T <: Actor {
    private let factory: ActorFactory<T>
    private let dispatcher: String
    private let mailboxType: String
    private let supervisionStrategy: String
    private let mailboxCapacity: Int64
    private let strategy: Option<SupervisionStrategy>
    private let overflow: MailboxOverflow

    public init(factory: ActorFactory<T>) {
        this.factory = factory
        this.dispatcher = "default"
        this.mailboxType = "unbounded"
        this.supervisionStrategy = "default"
        this.mailboxCapacity = 0
        this.strategy = None<SupervisionStrategy>
        this.overflow = MailboxOverflow.DropNew
    }

    private init(factory: ActorFactory<T>, dispatcher: String, mailboxType: String, supervisionStrategy: String,
        mailboxCapacity: Int64, strategy: Option<SupervisionStrategy>, overflow: MailboxOverflow) {
        this.factory = factory
        this.dispatcher = dispatcher
        this.mailboxType = mailboxType
        this.supervisionStrategy = supervisionStrategy
        this.mailboxCapacity = mailboxCapacity
        this.strategy = strategy
        this.overflow = overflow
    }

    /**
     * 调度器："default"（共享的亲和调度线程池）或 "blocking"（独立线程池，用于会阻塞的 Actor）
     */
    public func withDispatcher(dispatcher: String): Props<T> {
        Props<T>(factory, dispatcher, mailboxType, supervisionStrategy, mailboxCapacity, strategy, overflow)
    }

    /**
     * 按调度模式选择调度器（A1）：Affinity（默认）/ ThreadPerActor / Blocking。
     * 等价于 withDispatcher(dispatcherName(mode))，但避免调用方记调度器字符串。
     */
    public func withDispatcherMode(mode: DispatcherMode): Props<T> {
        Props<T>(factory, dispatcherName(mode), mailboxType, supervisionStrategy, mailboxCapacity, strategy, overflow)
    }

    /**
     * 邮箱类型："unbounded"（默认，无锁）、"bounded"（需配合 withBoundedMailbox 指定容量）、
     * "priority"（按 Message.priority() 从高到低处理，同优先级先进先出）
     */
    public func withMailbox(mailboxType: String): Props<T> {
        Props<T>(factory, this.dispatcher, mailboxType, supervisionStrategy, mailboxCapacity, strategy, overflow)
    }

    /** 有界邮箱：超过容量的新消息被丢弃并计为死信 */
    public func withBoundedMailbox(capacity: Int64): Props<T> {
        Props<T>(factory, dispatcher, "bounded", supervisionStrategy, capacity, strategy, MailboxOverflow.DropNew)
    }

    /** 有界邮箱，并指定邮箱满时的处理方式（背压） */
    public func withBoundedMailbox(capacity: Int64, overflow: MailboxOverflow): Props<T> {
        Props<T>(factory, dispatcher, "bounded", supervisionStrategy, capacity, strategy, overflow)
    }

    public func getMailboxOverflow(): MailboxOverflow {
        overflow
    }

    public func withSupervisionStrategy(strategy: String): Props<T> {
        Props<T>(factory, dispatcher, mailboxType, strategy, mailboxCapacity, this.strategy, overflow)
    }

    /** 为该 Actor 指定监督策略（优先于父 Actor 的 supervisorStrategy） */
    public func withSupervisorStrategy(strategy: SupervisionStrategy): Props<T> {
        Props<T>(factory, dispatcher, mailboxType, supervisionStrategy, mailboxCapacity, Some(strategy), overflow)
    }

    public func getMailboxCapacity(): Int64 {
        mailboxCapacity
    }

    public func getSupervisorStrategy(): Option<SupervisionStrategy> {
        strategy
    }

    public func create(): T {
        factory.create()
    }

    /**
     * 取出底层创建闭包：让需要长期持有"重建实例能力"的调用方（如 Actor Cell）
     * 只保留这个闭包，而不必连带保留 Props 副本与工厂对象。
     */
    public func creator(): () -> T {
        factory.rawCreator()
    }

    public func getDispatcher(): String {
        dispatcher
    }

    public func getMailboxType(): String {
        mailboxType
    }

    public func getSupervisionStrategy(): String {
        supervisionStrategy
    }

    public func getDispatcherName(): String {
        dispatcher
    }
}

/**
 * Props工厂方法
 */
public struct PropsFactory {
    /**
     * 创建Props
     */
    public static func create<T>(creator: () -> T): Props<T> where T <: Actor {
        Props<T>(SimpleActorFactory<T>(creator))
    }

    /**
     * 创建带调度器的Props
     */
    public static func createWithDispatcher<T>(creator: () -> T, dispatcher: String): Props<T> where T <: Actor {
        Props<T>(SimpleActorFactory<T>(creator)).withDispatcher(dispatcher)
    }
}
