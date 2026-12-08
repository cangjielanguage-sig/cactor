/*
 * Copyright (c) 2024. All rights reserved.
 * CActor CState - 状态机模板工厂
 * 提供开箱即用的状态机定义模板
 */
package cactor_cstate.core.factory

import cactor_cstate.core.machine.{StateMachineDefinition, StateMachineBuilder}

/**
 * 状态机模板工厂
 * 提供若干常用状态机的起始定义（工作流、审批、订单、用户会话、文件处理）
 */
public struct StateMachineTemplateFactory {

    /**
     * 创建工作流状态机模板
     */
    public static func createWorkflowTemplate(): StateMachineDefinition {
        var builder = StateMachineBuilder()
        builder.withId("workflow-template")
        builder.withInitialState("pending")
        return builder.build()
    }

    /**
     * 创建审批流状态机模板
     */
    public static func createApprovalTemplate(): StateMachineDefinition {
        var builder = StateMachineBuilder()
        builder.withId("approval-template")
        builder.withInitialState("submitted")
        return builder.build()
    }

    /**
     * 创建订单处理状态机模板
     */
    public static func createOrderProcessingTemplate(): StateMachineDefinition {
        var builder = StateMachineBuilder()
        builder.withId("order-processing-template")
        builder.withInitialState("created")
        return builder.build()
    }

    /**
     * 创建用户会话状态机模板
     */
    public static func createUserSessionTemplate(): StateMachineDefinition {
        var builder = StateMachineBuilder()
        builder.withId("user-session-template")
        builder.withInitialState("anonymous")
        return builder.build()
    }

    /**
     * 创建文件处理状态机模板
     */
    public static func createFileProcessingTemplate(): StateMachineDefinition {
        var builder = StateMachineBuilder()
        builder.withId("file-processing-template")
        builder.withInitialState("uploaded")
        return builder.build()
    }
}
