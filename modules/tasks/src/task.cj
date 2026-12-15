/*
 * CActor Tasks - TaskSpec 与处理器注册表（计划 20261213 §6）
 */
package cactor_tasks

import std.collection.*

/** 任务层异常基类 */
public open class TaskException <: Exception {
    public init(message: String) {
        super(message)
    }
}

/** 任务规格非法 */
public class TaskSpecException <: TaskException {
    public init(message: String) {
        super(message)
    }
}

/** 处理器未注册 / 版本不符 */
public class TaskHandlerNotFoundException <: TaskException {
    public init(kind: String, version: Int64) {
        super("任务处理器未注册：${kind} v${version}")
    }
}

/** 资源组不可满足（预留失败） */
public class ResourceExhaustedException <: TaskException {
    public init(message: String) {
        super(message)
    }
}

/** 预留状态非法/不存在/已过期 */
public class ReservationException <: TaskException {
    public init(message: String) {
        super(message)
    }
}

/** 任务队列满（背压） */
public class TaskQueueFullException <: TaskException {
    public init(message: String) {
        super(message)
    }
}

/** 任务重试类别（重试只由一方负责：执行器或调用方） */
public enum TaskRetryClass <: ToString & Equatable<TaskRetryClass> {
    | NoRetry
    | RetryTransient
    | RetryOperator

    public func toString(): String {
        match (this) {
            case NoRetry => "no-retry"
            case RetryTransient => "retry-transient"
            case RetryOperator => "retry-operator"
        }
    }

    public operator func ==(other: TaskRetryClass): Bool {
        toString() == other.toString()
    }

    public operator func !=(other: TaskRetryClass): Bool {
        !(this == other)
    }
}

/** 任务声明（不可变） */
public class TaskSpec <: ToString {
    public let taskId: String
    public let kind: String
    public let version: Int64
    public let deps: Array<String>
    public let retryClass: TaskRetryClass
    public let cpu: Int64
    public let memoryBytes: Int64
    public let gpuCount: Int64
    public let gpuType: String
    public let region: String
    public let priority: Int64
    public let deadlineAt: Int64
    public let input: String

    public init(taskId: String, kind: String, version: Int64, deps!: Array<String> = Array<String>(),
        retryClass!: TaskRetryClass = TaskRetryClass.NoRetry, cpu!: Int64 = 1, memoryBytes!: Int64 = 64 * 1024,
        gpuCount!: Int64 = 0, gpuType!: String = "", region!: String = "", priority!: Int64 = 0,
        deadlineAt!: Int64 = 0, input!: String = "") {
        if (taskId.isEmpty()) {
            throw TaskSpecException("taskId 不能为空")
        }
        if (kind.isEmpty()) {
            throw TaskSpecException("kind 不能为空")
        }
        if (version <= 0) {
            throw TaskSpecException("version 必须为正: ${version}")
        }
        if (cpu < 0 || memoryBytes < 0 || gpuCount < 0) {
            throw TaskSpecException("资源声明不能为负")
        }
        if (cpu == 0 && memoryBytes == 0 && gpuCount == 0) {
            throw TaskSpecException("任务必须声明至少一种资源（cpu/memory/gpu）")
        }
        if (gpuCount > 0 && gpuType.isEmpty()) {
            throw TaskSpecException("声明 GPU 数量时必须给出 gpuType")
        }
        if (deps.contains(taskId)) {
            throw TaskSpecException("任务 ${taskId} 不能依赖自身")
        }
        this.taskId = taskId
        this.kind = kind
        this.version = version
        this.deps = deps
        this.retryClass = retryClass
        this.cpu = cpu
        this.memoryBytes = memoryBytes
        this.gpuCount = gpuCount
        this.gpuType = gpuType
        this.region = region
        this.priority = priority
        this.deadlineAt = deadlineAt
        this.input = input
    }

    public func toString(): String {
        "TaskSpec(${taskId} ${kind}@${version} cpu=${cpu} mem=${memoryBytes} gpu=${gpuCount}:${gpuType})"
    }
}

/** 处理器函数签名：输入文本 → 输出文本（同步；在本地执行器工作线程上运行） */
public type TaskHandler = (String) -> String

/**
 * 处理器注册表：kind@version → 处理器。
 * 任务只能引用已注册的 kind/version，禁止远端序列化任意闭包执行。
 */
public class TaskHandlerRegistry {
    private let handlers = HashMap<String, TaskHandler>()

    public init() {}

    private func keyOf(kind: String, version: Int64): String {
        "${kind}@${version}"
    }

    public func register(kind: String, version: Int64, handler: TaskHandler): Unit {
        if (kind.isEmpty()) {
            throw TaskSpecException("kind 不能为空")
        }
        if (version <= 0) {
            throw TaskSpecException("version 必须为正: ${version}")
        }
        let key = keyOf(kind, version)
        if (handlers.contains(key)) {
            throw TaskSpecException("处理器 ${key} 已注册（禁止静默覆盖）")
        }
        handlers[key] = handler
    }

    public func lookup(kind: String, version: Int64): Option<TaskHandler> {
        handlers.get(keyOf(kind, version))
    }

    public func require(kind: String, version: Int64): TaskHandler {
        match (lookup(kind, version)) {
            case Some(h) => h
            case None => throw TaskHandlerNotFoundException(kind, version)
        }
    }

    public func registered(): Array<String> {
        handlers.keys().toArray()
    }
}
