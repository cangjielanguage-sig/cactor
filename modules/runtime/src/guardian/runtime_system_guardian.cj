/*
 * Copyright (c) 2024. All rights reserved.
 * CActor Runtime - System Guardian实现
 * 系统级Guardian，管理系统Actor和用户Guardian
 * 从Core层移动到Runtime层
 */
protected package cactor_runtime.guardian

import std.collection.*
import std.sync.*
import cactor_core.actor.{Actor, ActorRef, Props, ActorPath, SimpleActorFactory}
import cactor_core.message.{Message, MessageResult}
import cactor_core.context.{ActorContext}
import cactor_core.supervision.{SupervisionStrategy, DefaultSupervisionStrategy}
import cactor_core.system.{ActorSystem}
import cactor_core.guardian.{GuardianType}
import cactor_foundation.logging.{Logger, Logging}

let log_runtime_system_guardian: Logger = Logging.logger("cactor_runtime.guardian.runtime_system_guardian")

/**
 * Runtime层的系统Guardian实现
 * 管理系统级Actor和用户Guardian
 */
public class RuntimeSystemGuardian <: BaseGuardianActor {
    private let actorSystem: ActorSystem
    private var userGuardian: Option<ActorRef>
    private let systemActors: HashMap<String, ActorRef>
    private let defaultSupervisionStrategy: SupervisionStrategy
    // P2-11：系统 Actor 改走真实 Actor Cell（邮箱 / 调度 / 监督 / 生命周期），由用户 Guardian 的
    // createSystemCell 承载（同包，复用其预算计数与 Cell 构造）。此前用 SimpleSystemActorRef 直接
    // 调 actor.receive，多线程并发 tell 只能靠一把锁串行化，且没有监督与生命周期。
    private var cellHost: Option<RuntimeUserGuardian> = None<RuntimeUserGuardian>

    public init(system: ActorSystem) {
        super(GuardianType.System, None<ActorRef>)
        this.actorSystem = system
        this.userGuardian = None<ActorRef>
        this.systemActors = HashMap<String, ActorRef>()
        this.defaultSupervisionStrategy = DefaultSupervisionStrategy.oneForOne()
    }

    /**
     * P2-11：绑定承载系统 Actor Cell 的用户 Guardian（运行时启动时调用一次）。
     * 绑定后 createSystemActor 走真实 Cell；未绑定时退回旧的 SimpleSystemActorRef（仅为兼容旧构造路径）。
     */
    public func bindCellHost(host: RuntimeUserGuardian): Unit {
        cellHost = Some(host)
    }
    
    /**
     * 创建用户Guardian
     */
    public func createUserGuardian(): ActorRef {
        match (userGuardian) {
            case Some(guardian) => guardian
            case None =>
                let userGuardianFactory = SimpleActorFactory<Actor>({ => createUserGuardianActor(actorSystem) })
                let userGuardianProps = Props<Actor>(userGuardianFactory)
                let guardian = doCreateChild(userGuardianProps, "user")
                userGuardian = Some(guardian)
                guardian
        }
    }
    
    /**
     * 创建系统Actor
     */
    public func createSystemActor(props: Props<Actor>, name: String): ActorRef {
        // 检查是否为系统Actor名称
        if (!isSystemActorName(name)) {
            throw Exception("非法的系统Actor名称: ${name}")
        }
        
        let systemActor = doCreateChild(props, name)
        systemActors.add(name, systemActor)
        
        // 应用系统级监督策略
        supervise(systemActor, createSystemSupervisionStrategy())
        
        return systemActor
    }
    
    /**
     * 获取用户Guardian
     */
    public func getUserGuardian(): Option<ActorRef> {
        userGuardian
    }
    
    /**
     * 获取系统Actor
     */
    public func getSystemActor(name: String): Option<ActorRef> {
        systemActors.get(name)
    }
    
    /**
     * 检查是否为系统Actor名称
     */
    private func isSystemActorName(name: String): Bool {
        name.startsWith("system-") || 
        name == "user" || 
        name == "deadLetters" || 
        name == "eventBus" ||
        name == "scheduler"
    }
    
    /**
     * 创建系统级监督策略
     */
    private func createSystemSupervisionStrategy(): SupervisionStrategy {
        // 系统Actor使用更严格的监督策略
        DefaultSupervisionStrategy.oneForOne()
    }
    
    // 实现抽象方法
    protected func doCreateChild(props: Props<Actor>, name: String): ActorRef {
        // P2-11：优先走真实 Cell（邮箱 / 调度 / 监督 / 生命周期齐备，路径前缀 "/system"）
        match (cellHost) {
            case Some(host) => host.createSystemCell(props, name)
            case None =>
                // 兼容旧构造路径（未绑定 host）：保留简化实现，仅供未接入运行时 Cell 的独立测试
                let actor = props.create()
                let actorPath = ActorPath("system", "/system/${name}")
                createActorRef(actor, name, actorPath)
        }
    }
    
    protected func doStopChild(child: ActorRef): Unit {
        // 执行Actor停止逻辑
        log_runtime_system_guardian.debug("停止系统Actor: ${child.path.toString()}")
        
        // 从系统Actor列表中移除
        for ((name, actorRef) in systemActors) {
            if (actorRef.equals(child)) {
                systemActors.remove(name)
                break
            }
        }
    }
    
    protected func doRestartChild(child: ActorRef, reason: Exception): Unit {
        log_runtime_system_guardian.debug("重启系统Actor: ${child.path.toString()}, 原因: ${reason}")
        
        // 系统Actor重启逻辑
        // 1. 停止当前Actor
        // 2. 重新创建Actor
        // 3. 更新引用
    }
    
    /**
     * 创建ActorRef的临时实现
     * 实际应该与Runtime层集成
     */
    private func createActorRef(actor: Actor, name: String, path: ActorPath): ActorRef {
        // 这是一个简化的实现，实际需要与Runtime层的邮箱和调度器集成
        return SimpleSystemActorRef(name, actor, path)
    }
    
    // 重写Actor属性
    public prop name: String {
        get() { "system" }
    }
    
    public prop description: String {
        get() { "Runtime System Guardian - manages system actors and user guardian" }
    }
    
    public func receive(message: Message, context: ActorContext): MessageResult {
        match (message) {
            case systemMsg: CreateSystemActorMessage =>
                try {
                    createSystemActor(systemMsg.getProps(), systemMsg.getName())
                    MessageResult.Handled
                } catch (e: Exception) {
                    log_runtime_system_guardian.error("创建系统Actor失败: ${e}")
                    MessageResult.Unhandled
                }
            case _ => 
                // 委托给基类处理
                super.receive(message, context)
        }
    }
}

/**
 * 创建系统Actor的消息
 */
public class CreateSystemActorMessage <: Message {
    private let props: Props<Actor>
    private let actorName: String
    
    public init(props: Props<Actor>, name: String) {
        this.props = props
        this.actorName = name
    }
    
    public func getProps(): Props<Actor> { props }
    public func getName(): String { actorName }
    
    public func getType(): String { "CreateSystemActor" }
    public func getPayload(): String { "CreateSystemActor(${actorName})" }
    public func messageType(): String { "CreateSystemActor" }
}

/**
 * 简化的系统ActorRef实现
 * 实际应该使用Runtime层的实现
 */
public class SimpleSystemActorRef <: ActorRef {
    private let actorName: String
    private let actor: Actor
    private let actorPath: ActorPath
    // P2-11：此前直接调 actor.receive 且无任何串行化，多线程并发 tell 会让同一个系统 Actor 的处理
    // 在多个线程上重入（非线程安全状态被并发读写）。这里用可重入锁串行化投递，至少恢复"同一 Actor
    // 一次只处理一条消息"的语义；完整的邮箱/监督/生命周期仍待接 ActorCell（更大重构，顺延）。
    private let deliveryLock = Mutex()

    public init(name: String, actor: Actor, path: ActorPath) {
        this.actorName = name
        this.actor = actor
        this.actorPath = path
    }

    public prop path: ActorPath {
        get() { actorPath }
    }

    public func tell(message: Message): Unit {
        // 串行化投递：Cangjie 的 Mutex 可重入，self.tell 内联投递不会自锁
        synchronized(deliveryLock) {
            let context = SimpleSystemActorContext(this)
            actor.receive(message, context)
        }
    }

    public func tell(message: Message, sender: Option<String>): Unit {
        synchronized(deliveryLock) {
            let context = SimpleSystemActorContext(this, sender)
            actor.receive(message, context)
        }
    }
    
    public func equals(other: ActorRef): Bool {
        match (other) {
            case systemRef: SimpleSystemActorRef =>
                actorName == systemRef.actorName && actorPath.toString() == systemRef.actorPath.toString()
            case _ => false
        }
    }
    
    public func hashCode(): Int32 {
        Int32(actorName.hashCode() & 0x7FFFFFFF)
    }
}

/**
 * 简化的系统ActorContext实现
 */
public class SimpleSystemActorContext <: ActorContext {
    private let selfRef: ActorRef
    private let currentSender: Option<String>
    
    public init(self: ActorRef) {
        this.selfRef = self
        this.currentSender = None<String>
    }
    
    public init(self: ActorRef, sender: Option<String>) {
        this.selfRef = self
        this.currentSender = sender
    }
    
    public func sender(): Option<String> {
        currentSender
    }
}

/**
 * 创建用户Guardian Actor的工厂函数
 * 避免循环依赖
 */
func createUserGuardianActor(system: ActorSystem): Actor {
    // 暂时返回一个简化的Guardian实现
    // 实际应该返回RuntimeUserGuardian，但为了避免循环依赖，使用简化实现
    SimpleUserGuardianActor(system)
}

/**
 * 简化的用户Guardian实现
 * 避免循环依赖
 */
class SimpleUserGuardianActor <: Actor {
    private let actorSystem: ActorSystem

    public init(system: ActorSystem) {
        this.actorSystem = system
    }

    public prop name: String {
        get() { "user" }
    }

    public prop description: String {
        get() { "Simple User Guardian Actor" }
    }

    public func receive(message: Message, context: ActorContext): MessageResult {
        // 简化实现
        MessageResult.Handled
    }
}
