/*
 * Copyright (c) 2024. All rights reserved.
 * CActor CState - 核心包文件
 *
 * 模块已冻结（G1-9）：不再演进；新代码请用 `@StateMachine`，真实分布式状态用
 * cactor_cluster.membership.Cluster + cactor_cluster.ddata.Replicator。
 */
package cactor_cstate.core

/**
 * CState核心包信息
 */
public struct CStateCorePackage {
    public static func getInfo(): String {
        "CActor CState 核心包 - 状态机核心功能实现"
    }
}
