/*
 * CActor Foundation.Network - 在途操作取消（W09，计划 §7.4 / §8.3 协作取消）
 *
 * 语义（刻意保持简单、可验证）：
 *   - 每个在途操作有一个句柄，状态 Running → Committed 或 Cancelled，**恰好一次**终态；
 *   - cancel 先到：commit 被拒绝，调用方不得再执行副作用（"取消后不得再投递副作用"）；
 *   - commit 先到：cancel 返回 false，已经提交的副作用不会被撤销（不能把已发生的事说成没发生）；
 *   - 与 W05 的 accepted/processed 语义不冲突：这里只管"本地在途操作的终态竞争"，不改可靠投递的确认行为。
 * 协作式取消：不强制终止线程；长时间任务应在检查点调用 isCancelled() 主动退出。
 */
package cactor_foundation.network

import std.sync.*
import std.collection.*

public enum OperationState <: ToString & Equatable<OperationState> {
    | Running
    | Committed
    | Cancelled

    public func toString(): String {
        match (this) {
            case Running => "running"
            case Committed => "committed"
            case Cancelled => "cancelled"
        }
    }

    public operator func ==(other: OperationState): Bool {
        match ((this, other)) {
            case (Running, Running) => true
            case (Committed, Committed) => true
            case (Cancelled, Cancelled) => true
            case _ => false
        }
    }

    public operator func !=(other: OperationState): Bool {
        !(this == other)
    }
}

/** 终态竞争的结果 */
public enum CommitOutcome <: ToString & Equatable<CommitOutcome> {
    | Committed
    /** 已被取消：调用方必须放弃副作用 */
    | Aborted
    /** 之前已经提交过：幂等返回成功，不重复执行 */
    | AlreadyCommitted

    public func toString(): String {
        match (this) {
            case Committed => "committed"
            case Aborted => "aborted"
            case AlreadyCommitted => "already-committed"
        }
    }

    public operator func ==(other: CommitOutcome): Bool {
        toString() == other.toString()
    }

    public operator func !=(other: CommitOutcome): Bool {
        !(this == other)
    }
}

/** 一个在途操作句柄；所有方法线程安全 */
public class OperationHandle {
    public let key: String
    private let mutex = Mutex()
    private var state: OperationState = OperationState.Running

    internal init(key: String) {
        this.key = key
    }

    /** 尝试提交：Running → Committed 返回 true；已取消返回 false；已提交返回 AlreadyCommitted */
    public func tryCommit(): CommitOutcome {
        synchronized(mutex) {
            match (state) {
                case Running =>
                    state = OperationState.Committed
                    CommitOutcome.Committed
                case Committed => CommitOutcome.AlreadyCommitted
                case Cancelled => CommitOutcome.Aborted
            }
        }
    }

    /** 取消：仅 Running 时可取消；返回是否真的取消了 */
    public func cancel(): Bool {
        synchronized(mutex) {
            match (state) {
                case Running =>
                    state = OperationState.Cancelled
                    true
                case _ => false
            }
        }
    }

    public func isCancelled(): Bool {
        synchronized(mutex) { state == OperationState.Cancelled }
    }

    public func currentState(): OperationState {
        synchronized(mutex) { state }
    }
}

/**
 * 操作登记表：按 key 保持一个在途操作；便于连接级批量取消（连接断开时取消该连接的全部在途操作）。
 */
public class CancellationRegistry {
    private let mutex = Mutex()
    private let handles = HashMap<String, OperationHandle>()

    public init() {}

    /** 开始一个在途操作；同 key 已存在时返回已有句柄（调用方应避免重复 key） */
    public func begin(key: String): OperationHandle {
        synchronized(mutex) {
            match (handles.get(key)) {
                case Some(h) => h
                case None =>
                    let h = OperationHandle(key)
                    handles[key] = h
                    h
            }
        }
    }

    /** 取消一个操作；不存在或已结束返回 false */
    public func cancel(key: String): Bool {
        let h = synchronized(mutex) { handles.get(key) }
        match (h) {
            case Some(handle) => handle.cancel()
            case None => false
        }
    }

    /** 连接关闭等场景：取消全部仍在 Running 的操作，返回取消数 */
    public func cancelAll(): Int64 {
        let all = synchronized(mutex) {
            let out = ArrayList<OperationHandle>()
            for ((_, h) in handles) {
                out.add(h)
            }
            out.toArray()
        }
        var n: Int64 = 0
        for (h in all) {
            if (h.cancel()) {
                n++
            }
        }
        n
    }

    /** 清理已结束的操作（避免登记表无限增长） */
    public func reap(): Int64 {
        synchronized(mutex) {
            let done = ArrayList<String>()
            for ((k, h) in handles) {
                if (h.currentState() != OperationState.Running) {
                    done.add(k)
                }
            }
            for (k in done) {
                handles.remove(k)
            }
            done.size
        }
    }

    public func size(): Int64 {
        synchronized(mutex) { handles.size }
    }
}
