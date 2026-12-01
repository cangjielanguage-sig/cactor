/*
 * CActor Runtime - Stash Buffer for Typed Actors
 */
package cactor_runtime.typed

import std.collection.*
import cactor_core.typed.{TypedActorRef}

/**
 * 简单的类型安全暂存缓冲区
 * - 按插入顺序保序
 * - 容量限制，溢出返回 false
 *
 * G2-2：这是 core 的弱化重复实现（不随行为切换、不支持 unstashAll 的完整语义）。
 * 请改用 `cactor_core.typed.TypedStashBuffer`（经 `TypedBehaviors.withStash` 获取）。
 * 本类仅保留以兼容 1.x，2.0.0 移除。
 */
@Deprecated["runtime StashBuffer 是 core TypedStashBuffer 的弱化重复实现，请改用 cactor_core.typed.TypedStashBuffer（TypedBehaviors.withStash）；2.0.0 移除", since: "1.3.0"]
public class StashBuffer<T> {
    private let capacity: Int32
    private let buffer: ArrayList<T>

    public init(capacity: Int32) {
        this.capacity = capacity
        this.buffer = ArrayList<T>()
    }

    /** 暂存消息；当达到容量上限时返回 false */
    public func stash(msg: T): Bool {
        if (buffer.size >= Int64(capacity)) { return false }
        buffer.add(msg)
        true
    }

    /** 当前暂存数量 */
    public func size(): Int32 { Int32(buffer.size) }

    public func isEmpty(): Bool { buffer.isEmpty() }

    /** 清空缓冲区 */
    public func clear(): Unit { buffer.clear() }

    /**
     * 将所有暂存消息按顺序发送给目标Actor，然后清空
     */
    public func drainTo(target: TypedActorRef<T>): Unit {
        // 逐个发送，保持顺序
        for (i in 0..buffer.size) {
            target.tell(buffer[i])
        }
        buffer.clear()
    }
}

