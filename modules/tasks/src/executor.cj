/*
 * CActor Tasks - 本地任务执行器（计划 20261213 §6）
 *
 * 分工：任务声明（TaskSpec）→ 处理器由注册表按 kind@version 查找（不执行任意闭包/远端序列化代码）；
 * 有界队列 + 固定数量本地 worker（可配置，默认 1 便于确定性测试）；可选接入 ResourcePool 做资源组
 * 预留（prepare → commit → dispatch → release）。
 *
 * 语义：
 *   - 同一 taskId 的相同提交幂等（返回已存在的任务，不重复执行）；同 taskId 不同规格抛 TaskConflictException；
 *   - 队列满（pending+running >= maxPending）抛 TaskQueueFullException（对调用方背压，不静默丢弃）；
 *   - 提交时若 deadlineAt 已过（依注入的 now()）→ 立即 Expired，不执行处理器；
 *   - 资源不足 → ResourceExhaustedException 且不创建任务、不泄漏资源；
 *   - 任务被抢占（pool.preempt）后 worker 派发失败 → Preempted，不执行处理器；
 *   - 重试只由调用方负责：本执行器不做自动重试（TaskRetryClass 仅作为规格声明）。
 */
package cactor_tasks

import std.collection.*
import std.sync.*
import std.time.*

/** 任务状态 */
public enum TaskState <: ToString & Equatable<TaskState> {
    | Pending
    | Running
    | Succeeded
    | Failed
    | Expired
    | Preempted

    public func isTerminal(): Bool {
        match (this) {
            case Succeeded | Failed | Expired | Preempted => true
            case _ => false
        }
    }

    public func toString(): String {
        match (this) {
            case Pending => "pending"
            case Running => "running"
            case Succeeded => "succeeded"
            case Failed => "failed"
            case Expired => "expired"
            case Preempted => "preempted"
        }
    }

    public operator func ==(other: TaskState): Bool {
        toString() == other.toString()
    }

    public operator func !=(other: TaskState): Bool {
        !(this == other)
    }
}

/** 任务执行结果 */
public class TaskResult <: ToString {
    public let taskId: String
    public let state: TaskState
    public let output: String
    public let error: String

    public init(taskId: String, state: TaskState, output: String, error: String) {
        this.taskId = taskId
        this.state = state
        this.output = output
        this.error = error
    }

    public func toString(): String {
        "TaskResult(${taskId} ${state.toString()}${if (error.isEmpty()) { "" } else { " err=${error}" }})"
    }
}

class TaskRecord {
    let spec: TaskSpec
    var state: TaskState = TaskState.Pending
    var output: String = ""
    var error: String = ""
    var reservationUsed: Bool = false

    init(spec: TaskSpec) {
        this.spec = spec
    }

    func result(): TaskResult {
        TaskResult(spec.taskId, state, output, error)
    }
}

/** 执行器句柄 */
public class TaskHandle <: ToString {
    private let executor: LocalTaskExecutor
    public let taskId: String

    init(executor: LocalTaskExecutor, taskId: String) {
        this.executor = executor
        this.taskId = taskId
    }

    public func await(timeout!: Duration = Duration.second * 10): TaskResult {
        executor.awaitResult(taskId, timeout)
    }

    public func deadlineAt(): Int64 {
        executor.specOf(taskId).deadlineAt
    }

    public func toString(): String {
        "TaskHandle(${taskId})"
    }
}

/**
 * 本地有界执行器。
 * @param clock 注入的当前时间（毫秒）；用于 deadline 与资源预留到期
 */
public class LocalTaskExecutor <: ToString {
    private let registry: TaskHandlerRegistry
    private let pool: Option<ResourcePool>
    private let clock: () -> Int64
    private let maxPending: Int64
    private let workerCount: Int64
    private let mutex = Mutex()
    private let cond: Condition
    private let idleCond: Condition
    private let queue = ArrayDeque<String>()
    private let records = HashMap<String, TaskRecord>()
    private let order = ArrayList<String>()
    private var running: Int64 = 0
    private var stopping: Bool = false
    private var startedWorkers: Int64 = 0
    private let completedCount = AtomicInt64(0)

    public init(registry: TaskHandlerRegistry, workers!: Int64 = 1, maxPending!: Int64 = 64,
        pool!: Option<ResourcePool> = None<ResourcePool>, clock!: () -> Int64 = { => DateTime.now().toUnixTimeStamp().toMilliseconds() }) {
        if (workers <= 0 || maxPending <= 0) {
            throw TaskSpecException("workers 与 maxPending 必须为正")
        }
        this.registry = registry
        this.pool = pool
        this.clock = clock
        this.workerCount = workers
        this.maxPending = maxPending
        this.cond = synchronized(mutex) { mutex.condition() }
        this.idleCond = synchronized(mutex) { mutex.condition() }
    }

    /** 启动 worker（可重复调用，幂等） */
    public func start(): Unit {
        synchronized(mutex) {
            if (startedWorkers >= workerCount) {
                return
            }
            let need = workerCount - startedWorkers
            startedWorkers = workerCount
            for (i in 0..need) {
                spawn { workerLoop() }
            }
        }
    }

    /** 停止 worker（等待当前任务结束与队列空后返回） */
    public func shutdown(): Unit {
        synchronized(mutex) {
            stopping = true
            cond.notifyAll()
        }
        let deadline = MonoTime.now() + Duration.second * 10
        while (MonoTime.now() < deadline) {
            let done = synchronized(mutex) {
                running == 0 && queue.isEmpty()
            }
            if (done) {
                return
            }
            sleep(Duration.millisecond * 5)
        }
    }

    private func workerLoop(): Unit {
        while (true) {
            var taskId = ""
            synchronized(mutex) {
                while (queue.isEmpty() && !stopping) {
                    cond.wait()
                }
                if (!(queue.isEmpty() && stopping)) {
                    if (let Some(id) <- queue.removeFirst()) {
                        running++
                        taskId = id
                    }
                }
            }
            if (taskId.isEmpty()) {
                return
            }
            runOne(taskId)
            synchronized(mutex) {
                running--
                completedCount.fetchAdd(1)
                idleCond.notifyAll()
            }
        }
    }

    private func finish(taskId: String, state: TaskState, output: String, error: String,
        usedReservation: Bool): Unit {
        synchronized(mutex) {
            let rec = records.get(taskId).getOrThrow()
            rec.state = state
            rec.output = output
            rec.error = error
            rec.reservationUsed = usedReservation
            idleCond.notifyAll()
        }
    }

    private func runOne(taskId: String): Unit {
        let spec = synchronized(mutex) { records.get(taskId).getOrThrow().spec }
        let now = clock()
        // 截止时间检查（在派发前）
        if (spec.deadlineAt > 0 && now >= spec.deadlineAt) {
            releaseReservation(spec.taskId)
            finish(taskId, TaskState.Expired, "", "任务超过截止时间", false)
            return
        }
        // 资源预留派发：提交时已 Prepared；这里推进 commit → dispatch；被抢占/过期的预留不再执行
        match (pool) {
            case Some(p) =>
                match (p.reservation(taskId)) {
                    case Some(r) where r.status == ReservationStatus.Preempted =>
                        finish(taskId, TaskState.Preempted, "", "预留已被抢占", false)
                        return
                    case Some(r) where r.status == ReservationStatus.Expired =>
                        finish(taskId, TaskState.Expired, "", "预留已过期", false)
                        return
                    case Some(r) where r.status.isActive() =>
                        try {
                            if (r.status == ReservationStatus.Prepared) {
                                let _ = p.commit(taskId, now)
                            }
                            if (let Some(c) <- p.reservation(taskId)) {
                                if (c.status == ReservationStatus.Committed) {
                                    let _ = p.dispatch(taskId, now)
                                }
                            }
                        } catch (e: ReservationException) {
                            let state = match (p.reservation(taskId)) {
                                case Some(r) where r.status == ReservationStatus.Preempted => TaskState.Preempted
                                case Some(r) where r.status == ReservationStatus.Expired => TaskState.Expired
                                case _ => TaskState.Failed
                            }
                            finish(taskId, state, "", "预留不可派发: ${e.message}", false)
                            return
                        }
                    case _ => ()
                }
            case None => ()
        }
        synchronized(mutex) {
            records.get(taskId).getOrThrow().state = TaskState.Running
        }
        let handler = try {
            registry.require(spec.kind, spec.version)
        } catch (e: TaskHandlerNotFoundException) {
            releaseReservation(taskId)
            finish(taskId, TaskState.Failed, "", e.message, false)
            return
        }
        try {
            let output = handler(spec.input)
            releaseReservation(taskId)
            finish(taskId, TaskState.Succeeded, output, "", false)
        } catch (e: Exception) {
            releaseReservation(taskId)
            finish(taskId, TaskState.Failed, "", e.message, false)
        }
    }

    private func releaseReservation(taskId: String): Unit {
        match (pool) {
            case Some(p) =>
                match (p.reservation(taskId)) {
                    case Some(r) where r.status.isActive() =>
                        let _ = p.release(taskId, clock())
                    case _ => ()
                }
            case None => ()
        }
    }

    /**
     * 提交任务。同一 taskId 相同规格幂等返回既有句柄；不同规格抛 TaskConflictException。
     * 不自动启动 worker，调用方需先 `start()`（或在构造后立即 start）。
     */
    public func submit(spec: TaskSpec): TaskHandle {
        let now = clock()
        synchronized(mutex) {
            match (records.get(spec.taskId)) {
                case Some(existing) =>
                    if (!sameSpec(existing.spec, spec)) {
                        throw TaskConflictException("任务 ${spec.taskId} 已提交过不同规格（禁止重复执行/覆盖）")
                    }
                    return TaskHandle(this, spec.taskId)
                case None => ()
            }
            if (running + queue.size >= maxPending) {
                throw TaskQueueFullException(
                    "任务队列已满（running=${running} pending=${queue.size} max=${maxPending}）")
            }
            // 规格校验：处理器必须已注册
            let _ = registry.require(spec.kind, spec.version)
            let rec = TaskRecord(spec)
            if (spec.deadlineAt > 0 && now >= spec.deadlineAt) {
                rec.state = TaskState.Expired
                rec.error = "任务超过截止时间"
                records[spec.taskId] = rec
                order.add(spec.taskId)
                idleCond.notifyAll()
                return TaskHandle(this, spec.taskId)
            }
            // 提交时就准备资源组预留（不足直接抛 ResourceExhaustedException，任务不入队、无泄漏）
            match (pool) {
                case Some(p) =>
                    let _ = p.prepare(spec.taskId, ResourceRequest.fromSpec(spec), now,
                        priority: spec.priority, ttlMillis: 30_000)
                case None => ()
            }
            records[spec.taskId] = rec
            order.add(spec.taskId)
            queue.addLast(spec.taskId)
            cond.notify()
            TaskHandle(this, spec.taskId)
        }
    }

    private func sameSpec(a: TaskSpec, b: TaskSpec): Bool {
        a.taskId == b.taskId && a.kind == b.kind && a.version == b.version && a.input == b.input &&
            a.cpu == b.cpu && a.memoryBytes == b.memoryBytes && a.gpuCount == b.gpuCount &&
            a.gpuType == b.gpuType && a.priority == b.priority && a.deadlineAt == b.deadlineAt &&
            a.retryClass == b.retryClass && a.region == b.region && a.deps == b.deps
    }

    /** 等待任务结束（有超时）；超时返回当前状态（非终态） */
    public func awaitResult(taskId: String, timeout: Duration): TaskResult {
        let deadline = MonoTime.now() + timeout
        var finished: Option<TaskResult> = None<TaskResult>
        var timedOut: Option<TaskResult> = None<TaskResult>
        synchronized(mutex) {
            while (true) {
                let rec = match (records.get(taskId)) {
                    case Some(r) => r
                    case None => throw TaskException("任务 ${taskId} 未提交")
                }
                if (rec.state.isTerminal()) {
                    finished = Some(rec.result())
                    break
                }
                let remaining = deadline - MonoTime.now()
                if (remaining <= Duration.Zero) {
                    timedOut = Some(rec.result())
                    break
                }
                idleCond.wait(timeout: remaining)
            }
        }
        match (finished) {
            case Some(r) => r
            case None => timedOut.getOrThrow()
        }
    }

    public func resultOf(taskId: String): Option<TaskResult> {
        synchronized(mutex) {
            match (records.get(taskId)) {
                case Some(r) => Some(r.result())
                case None => None<TaskResult>
            }
        }
    }

    public func specOf(taskId: String): TaskSpec {
        synchronized(mutex) {
            match (records.get(taskId)) {
                case Some(r) => r.spec
                case None => throw TaskException("任务 ${taskId} 未提交")
            }
        }
    }

    public func stateOf(taskId: String): Option<TaskState> {
        synchronized(mutex) {
            match (records.get(taskId)) {
                case Some(r) => Some(r.state)
                case None => None<TaskState>
            }
        }
    }

    /** 抢占一个尚未完成的任务（通过资源池抢占对应预留；worker 派发时会观察到 Preempted） */
    public func preempt(taskId: String): Bool {
        match (pool) {
            case Some(p) =>
                match (p.reservation(taskId)) {
                    case Some(r) where r.status.isActive() =>
                        let _ = p.preempt(taskId, clock())
                        true
                    case _ => false
                }
            case None => false
        }
    }

    /** 回收资源池里的孤儿预留（提交后未派发/执行前过期的） */
    public func expireOrphans(): Array<String> {
        match (pool) {
            case Some(p) => p.expireOrphans(clock())
            case None => Array<String>()
        }
    }

    public func completedTotal(): Int64 {
        completedCount.load()
    }

    public func pendingCount(): Int64 {
        synchronized(mutex) { queue.size + running }
    }

    public func toString(): String {
        "LocalTaskExecutor(workers=${workerCount} maxPending=${maxPending})"
    }
}

/** 同 taskId 提交了不同规格 */
public class TaskConflictException <: TaskException {
    public init(message: String) {
        super(message)
    }
}

/** 任务已超过截止时间 */
public class TaskExpiredException <: TaskException {
    public init(message: String) {
        super(message)
    }
}
