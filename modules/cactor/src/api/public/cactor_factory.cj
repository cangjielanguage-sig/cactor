/*
 * Copyright (c) 2024. All rights reserved.
 * CActor API - 统一工厂接口
 * 提供简洁的Actor系统创建接口，隐藏实现细节
 */
package cactor.api.public

import cactor_core.actor.{Actor, Props, PropsFactory}
import cactor_core.system.{ActorSystem, ActorSystemSettings}
import cactor_runtime.{RuntimeActorSystem}

/**
 * CActor系统工厂
 *
 * ⚠️ 入口收敛（G1-5）：**新代码请用 `cactor.api.CActorSystemFactory.create(name)`**（返回
 * `cactor.api.CActorSystem`，经典/类型化 Actor 都从它创建）。本工厂为兼容早期代码保留，
 * 只返回 core 的 `ActorSystem` 接口，缺少类型化入口。
 *
 * @since 1.0.0
 * @author CActor Team
 */
public struct CActorFactory {
    /**
     * 创建默认Actor系统
     *
     * 使用默认配置创建一个新的Actor系统，系统名称为"default"。
     * 适用于简单的应用场景和快速原型开发。
     *
     * @return 新创建的Actor系统实例
     * @throws Exception 当系统创建失败时抛出
     */
    public static func createSystem(): ActorSystem {
        createSystem("default")
    }

    /**
     * 创建命名Actor系统
     *
     * 使用指定名称创建一个新的Actor系统。系统名称用于标识
     * 不同的Actor系统实例，在分布式环境中尤其重要。
     *
     * @param name Actor系统的名称，必须是有效的标识符
     * @return 新创建的Actor系统实例
     * @throws Exception 当系统创建失败或名称无效时抛出
     */
    public static func createSystem(name: String): ActorSystem {
        // E29：此前恒抛 "Not implemented yet"。现在返回以真实运行时实现的系统
        RuntimeActorSystem(name)
    }

    /**
     * 由不可变系统设置创建（D1 门面收敛）
     *
     * @param settings 系统设置（名称、调度模式、预算、默认邮箱、扩展点）
     * @return 由真实运行时支撑的 Actor 系统
     */
    public static func createSystem(settings: ActorSystemSettings): ActorSystem {
        RuntimeActorSystem(settings)
    }

    /**
     * 创建Actor Props
     *
     * 创建用于Actor实例化的Props配置对象。Props包含了
     * 创建Actor所需的所有信息，包括工厂函数、调度器配置等。
     *
     * @param creator Actor实例创建函数
     * @return 配置好的Props对象
     * @throws Exception 当Props创建失败时抛出
     */
    public static func createProps<T>(creator: () -> T): Props<T> where T <: Actor {
        PropsFactory.create(creator)
    }
}

/**
 * CActor系统构建器
 *
 * ⚠️ 入口收敛（G1-5）：新代码请用 `cactor.api.CActorSystemFactory.create(settings)`，
 * 用不可变 `ActorSystemSettings` 一次性表达名称、调度模式、预算与默认邮箱。
 * 本构建器仅为兼容早期代码保留；`withDispatcher` / `withMailbox` 已 @Deprecated（系统级配置未接入运行时）。
 * 使用构建器模式可以更灵活地配置Actor系统的各个组件。
 *
 * 使用示例：
 * ```cangjie
 * let system = CActorSystemBuilder()
 *     .withName("MySystem")
 *     .withDispatcher("thread-pool")
 *     .withMailbox("bounded")
 *     .build()
 * ```
 *
 * @since 1.0.0
 * @author CActor Team
 */
public class CActorSystemBuilder {
    private var systemName: String = "default"
    private var dispatcherType: String = "default"
    private var mailboxType: String = "unbounded"

    /**
     * 构造函数
     *
     * 创建一个新的系统构建器实例，使用默认配置。
     */
    public init() {}

    /**
     * 设置系统名称
     *
     * @param name 系统名称，用于标识Actor系统
     * @return 当前构建器实例，支持链式调用
     */
    public func withName(name: String): CActorSystemBuilder {
        this.systemName = name
        this
    }

    /**
     * 设置调度器类型
     *
     * @param dispatcher 调度器类型，如"thread-pool"、"work-stealing"等
     * @return 当前构建器实例，支持链式调用
     */
    @Deprecated["系统级调度器名称尚未接入运行时（计划 E49）；请在 Props 上用 withDispatcher 配置；2.0.0 移除", since: "1.2.0"]
    public func withDispatcher(dispatcher: String): CActorSystemBuilder {
        this.dispatcherType = dispatcher
        this
    }

    /**
     * 设置邮箱类型
     *
     * @param mailbox 邮箱类型，如"bounded"、"unbounded"、"priority"等
     * @return 当前构建器实例，支持链式调用
     */
    @Deprecated["系统级邮箱类型尚未接入运行时（计划 E49）；请在 Props 上用 withMailbox 配置；2.0.0 移除", since: "1.2.0"]
    public func withMailbox(mailbox: String): CActorSystemBuilder {
        this.mailboxType = mailbox
        this
    }

    /**
     * 构建Actor系统
     *
     * 根据之前设置的配置参数创建Actor系统实例。
     *
     * @return 配置好的Actor系统实例
     * @throws Exception 当系统创建失败时抛出
     */
    public func build(): ActorSystem {
        CActorFactory.createSystem(systemName)
    }
}
