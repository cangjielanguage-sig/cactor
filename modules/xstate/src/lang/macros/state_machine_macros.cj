/*
 * Copyright (c) 2024. All rights reserved.
 * CActor XState - 状态机宏系统（DSL 描述工具；模块已冻结，新代码用 @StateMachine 宏）
 */
package cactor_xstate.lang.macros


/**
 * XState DSL支持工具
 * 提供状态机DSL的基础功能
 */
public struct XStateDSLSupport {

    /**
     * 状态机DSL构建器
     */
    public static func createStateMachineBuilder(): String {
        "状态机DSL构建器 - 支持声明式状态机定义"
    }

    /**
     * 状态DSL构建器
     */
    public static func createStateBuilder(): String {
        "状态DSL构建器 - 支持状态节点定义"
    }

    /**
     * 转换DSL构建器
     */
    public static func createTransitionBuilder(): String {
        "转换DSL构建器 - 支持状态转换定义"
    }

    /**
     * 守卫DSL构建器
     */
    public static func createGuardBuilder(): String {
        "守卫DSL构建器 - 支持守卫条件定义"
    }

    /**
     * 动作DSL构建器
     */
    public static func createActionBuilder(): String {
        "动作DSL构建器 - 支持状态动作定义"
    }
}

/**
 * 宏系统工具
 */
struct MacroUtils {
    /**
     * 验证宏系统是否可用
     */
    public static func isMacroSystemAvailable(): Bool {
        // 简化的宏系统检查
        true
    }

    /**
     * 获取宏系统信息
     */
    public static func getMacroSystemInfo(): String {
        "CActor XState 宏系统 - 基于仓颉0.60.5宏特性"
    }

    /**
     * 状态机 DSL 描述串（真正的编译期检查由 @StateMachine 宏提供）
     */
    public static func createStateMachine(): String {
        "状态机 DSL（编译期能力见 @StateMachine 宏）"
    }

    /**
     * 状态 DSL 描述串
     */
    public static func createState(): String {
        "状态 DSL（编译期能力见 @StateMachine 宏）"
    }

    /**
     * 转换 DSL 描述串
     */
    public static func createTransition(): String {
        "转换 DSL（编译期能力见 @StateMachine 宏）"
    }

    /**
     * 事件 DSL 描述串
     */
    public static func createEvent(): String {
        "事件 DSL（编译期能力见 @StateMachine 宏）"
    }

    /**
     * 守卫 DSL 描述串
     */
    public static func createGuard(): String {
        "守卫 DSL（编译期能力见 @StateMachine 宏）"
    }

    /**
     * 动作 DSL 描述串
     */
    public static func createAction(): String {
        "动作 DSL（编译期能力见 @StateMachine 宏）"
    }
}
