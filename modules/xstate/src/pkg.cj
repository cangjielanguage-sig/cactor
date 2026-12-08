/*
 * Copyright (c) 2024. All rights reserved.
 * CActor XState - 基于仓颉语言和CActor框架的状态机系统
 * 顶级包文件
 *
 * ⚠️ 模块已冻结（G1-9）并于 2026-12-08 收敛（P0-1/P0-2）：只保留**运行期状态机数据模型与转换引擎**
 *    （`core/machine` 定义与构建器、`core/engine` 转换引擎、`core/actor` 状态机 Actor、`core/types` 类型）。
 *
 *    已移除（均为未接线的空壳，删除后模块不再对不存在的能力作出承诺）：
 *    - `features/hierarchical`：状态层次写死、进入/退出是空函数、路径计算有区间语义错误；
 *    - `features/parallel`：区域同步只打日志；
 *    - `lang/macros`：所有方法只返回描述字符串；
 *    - `core/factory` 的企业级配置与工厂：四个"启用"开关只打日志，集群模式还漏建节点。
 *
 *    复合状态（子状态机委托）与编译期状态机请用 `@StateMachine` 宏（`modules/macros`，states 穷尽校验）；
 *    并行区域用多个 `@StateMachine` 组合表达；事件溯源用 `cactor_persistence`；
 *    分布式状态用 `cactor_cluster.membership.Cluster` + `cactor_cluster.ddata.Replicator`。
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
        "CActor XState - 已冻结并收敛：仅保留状态机数据模型与转换引擎；新代码请用 @StateMachine"
    }

    /**
     * 获取版本信息
     */
    public static func getVersion(): String {
        "0.1.0"
    }
}
