/* CActor Remote - 幂等收件箱与 processed 级确认（W05）。
 *
 * 语义（计划 §7.4）：
 * - accepted：现有可靠投递承诺不变（至少一次进通道）。
 * - processed：业务处理器显式完成后，接收端向发送端回 PROC-ACK；
 *   发送端在 ACK 之前的进程崩溃会重发，接收端靠收件箱去重——这是至少一次投递 + 幂等处理，
 *   不是恰好一次执行。
 * - committed：processed 的兜底不可行时，应用须在处理器内自行用存储事务保证效果唯一；
 *   本模块不承诺，也不提供接口假装承诺。
 *
 * 去重键 = (发送端地址, 通道 ID, seq)。通道 ID 含发送端启动标识，同地址重启后的新通道视为新键；
 * 去重窗口按条目数环形淘汰，不按墙钟时间（避免时钟回拨误删）。
 */
package cactor_remote

import std.collection.*
import std.sync.*
import std.time.*
import cactor_foundation.logging.{Logger, Logging}

let log_processed: Logger = Logging.logger("cactor_remote.processed")

/** 接收端幂等收件箱：记录已按序受理的 (通道, seq)，重复投递不再交给业务处理器 */
public class IdempotentInbox {
    private let keys = HashSet<String>()
    private let order = ArrayList<String>()
    private var capacity: Int64
    private let mutex: Mutex
    // 单调计数（非持久化）：重复次数供测试与告警
    private var duplicates: Int64 = 0

    public init(capacity!: Int64 = 65536) {
        if (capacity <= 0) {
            throw IllegalArgumentException("收件箱容量必须为正数")
        }
        this.capacity = capacity
        this.mutex = Mutex()
    }

    public func setCapacity(capacity: Int64): Unit {
        if (capacity <= 0) {
            throw IllegalArgumentException("收件箱容量必须为正数")
        }
        synchronized(mutex) { this.capacity = capacity }
    }

    public func size(): Int64 {
        synchronized(mutex) { keys.size }
    }

    public func duplicateCount(): Int64 {
        synchronized(mutex) { duplicates }
    }

    /** 已受理返回 false（调用方跳过投递）；首次受理返回 true */
    public func admit(channelId: String, seq: Int64): Bool {
        let k = "${channelId}#${seq}"
        synchronized(mutex) {
            if (keys.contains(k)) {
                duplicates++
                return false
            }
            keys.add(k)
            order.add(k)
            while (order.size > capacity) {
                keys.remove(order.remove(at: 0))
            }
            true
        }
    }

    /** 全部遗忘（测试与关停用；生产去重窗口随管理器生命周期） */
    public func clear(): Unit {
        synchronized(mutex) {
            keys.clear()
            order.clear()
        }
    }
}

/**
 * processed 级确认的接收端登记：可靠信封投递到 handler 显式完成后，
 * 向发送端 $sys 回 PROC-ACK|通道|seq|uid。发送端收到后从未确认队列移除——
 * 与既有 ACK 相比，PROC-ACK 只在业务处理器真正跑完后发出。
 */
class ProcessedAckRegistry {
    // 通道 -> (发送端 $sys 地址, 最高已处理 seq)
    private let pending = HashMap<String, (String, Int64)>()
    private let mutex = Mutex()

    func record(channelId: String, replyAddress: String, seq: Int64): Unit {
        synchronized(mutex) {
            match (pending.get(channelId)) {
                case Some((addr, upTo)) => pending[channelId] = (addr, max64(upTo, seq))
                case None => pending[channelId] = (replyAddress, seq)
            }
        }
    }

    /** 取走当前累计并清空；由可靠回环按 ackInterval 批量发出 */
    func drain(): Array<(String, String, Int64)> {
        synchronized(mutex) {
            let out = ArrayList<(String, String, Int64)>()
            for ((id, (addr, upTo)) in pending) {
                out.add((id, addr, upTo))
            }
            pending.clear()
            out.toArray()
        }
    }
}

func max64(a: Int64, b: Int64): Int64 {
    if (a > b) { a } else { b }
}
