/*
 * CActor Foundation.Network - 双限发送窗口（W09，计划 §7.4 交付语义 / §10.1 过载顺序）
 *
 * 发送窗口同时按"字节"和"消息数"限制在途量：任一超限即拒绝（返回可重试的 RetryAfter 毫秒），
 * 不静默丢弃已确认提交。窗口只是本地流控，不是端到端信用；上层仍需按 operationId 恢复。
 */
package cactor_foundation.network

import std.sync.*
import std.collection.*

/** 准入结果：Admitted 带许可号，用完必须 release；RetryAfter 表示暂时无额度 */
public enum WindowAdmission {
    | Admitted(Int64)
    | RetryAfter(Int64)

    public func isAdmitted(): Bool {
        match (this) {
            case Admitted(_) => true
            case _ => false
        }
    }
}

/** 在途用量快照 */
public class SendWindowUsage {
    public let inFlightBytes: Int64
    public let inFlightMessages: Int64
    public let maxBytes: Int64
    public let maxMessages: Int64

    public init(inFlightBytes: Int64, inFlightMessages: Int64, maxBytes: Int64, maxMessages: Int64) {
        this.inFlightBytes = inFlightBytes
        this.inFlightMessages = inFlightMessages
        this.maxBytes = maxBytes
        this.maxMessages = maxMessages
    }
}

/** 按字节与消息双限的在途窗口；线程安全 */
public class SendWindow {
    private let maxBytes: Int64
    private let maxMessages: Int64
    private let retryAfterMs: Int64
    private let mutex = Mutex()
    private var bytes: Int64 = 0
    private var messages: Int64 = 0
    private var nextPermit: Int64 = 0
    // 许可号 -> 占用字节（释放时归还）
    private let permits = HashMap<String, Int64>()
    private var rejected = 0

    public init(maxBytes: Int64, maxMessages: Int64, retryAfterMs!: Int64 = 10) {
        if (maxBytes <= 0 || maxMessages <= 0) {
            throw IllegalArgumentException("窗口上限必须为正：bytes=${maxBytes} messages=${maxMessages}")
        }
        this.maxBytes = maxBytes
        this.maxMessages = maxMessages
        this.retryAfterMs = if (retryAfterMs <= 0) { 10 } else { retryAfterMs }
    }

    /** 尝试为 size 字节的一条消息申请额度 */
    public func tryAcquire(size: Int64): WindowAdmission {
        if (size < 0) {
            throw IllegalArgumentException("消息大小不能为负: ${size}")
        }
        synchronized(mutex) {
            if (bytes + size > maxBytes || messages + 1 > maxMessages) {
                rejected++
                return WindowAdmission.RetryAfter(retryAfterMs)
            }
            nextPermit++
            bytes += size
            messages++
            permits[nextPermit.toString()] = size
            WindowAdmission.Admitted(nextPermit)
        }
    }

    /** 归还许可；重复归还无副作用 */
    public func release(permit: Int64): Unit {
        synchronized(mutex) {
            match (permits.remove(permit.toString())) {
                case Some(size) =>
                    bytes -= size
                    messages--
                case None => ()
            }
        }
    }

    public func usage(): SendWindowUsage {
        synchronized(mutex) {
            SendWindowUsage(bytes, messages, maxBytes, maxMessages)
        }
    }

    /** 因窗口满被拒的次数（诊断） */
    public func rejectedCount(): Int64 {
        synchronized(mutex) { rejected }
    }

    /** 在途消息全部归还（连接关闭时） */
    public func reset(): Unit {
        synchronized(mutex) {
            bytes = 0
            messages = 0
            permits.clear()
        }
    }
}
