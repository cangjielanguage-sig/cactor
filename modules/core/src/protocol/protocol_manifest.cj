/*
 * Copyright (c) 2024. All rights reserved.
 * CActor Core.Protocol - 协议消息标记与手写清单辅助（W13）
 */
package cactor_core.protocol

import cactor_core.message.Message

/**
 * 协议消息：实现了业务信封所需的协议身份（§7.4 "业务：protocolId、schemaVersion、typeId"）。
 * `@Protocol` 宏会自动为被标注的枚举生成实现；手写消息也可手动实现。
 */
public interface ProtocolMessage <: Message {
    /** 协议 id（与清单一致） */
    func protocolId(): String

    /** schema 版本（与清单一致） */
    func protocolSchemaVersion(): Int64

    /** 该消息在协议清单里的类型编号（稳定编号，不随声明顺序改变） */
    func protocolTypeId(): Int64
}
