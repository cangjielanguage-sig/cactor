/*
 * Copyright (c) 2024. All rights reserved.
 * CActor XState - 基于仓颉语言和CActor框架的状态机系统
 * 顶级包文件
 *
 * ⚠️ 模块已冻结（G1-9）：不再演进，不提供分布式能力，也不维护 features/enterprise 下的实验性实现。
 *    新代码请使用 `@StateMachine` 宏（编译期检查、与 Actor/Behaviors 直接组合）。
 *    本模块保留发布只为兼容既有引用，按 E51 计划在 2.0 前后移除；
 *    真实的分布式状态请用 `cactor_cluster.membership.Cluster` + `cactor_cluster.ddata.Replicator`。
 */
package cactor_xstate

/**
 * XState包信息
 */
public struct XStatePackage {
    /**
     * 获取包信息
     */
    public static func getInfo(): String {
        "CActor XState - 已冻结，仅兼容保留；新代码请用 @StateMachine"
    }

    /**
     * 获取版本信息
     */
    public static func getVersion(): String {
        "0.1.0"
    }
}
