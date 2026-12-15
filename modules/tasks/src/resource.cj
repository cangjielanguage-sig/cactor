/*
 * CActor Tasks - 资源组原子预留（计划 20261213 §6）
 *
 * 状态机：Prepared --commit--> Committed --dispatch--> Dispatched --release--> Released
 *         Prepared/Committed/Dispatched --expire/preempt/fail--> Expired/Preempted/Released
 * 不变量：
 *   - 全部资源类型同时满足才预留成功（原子；任一不足整体失败，不部分占用）；
 *   - 释放/到期/抢占/失败都恰好归还一次占用（不重复归还、不泄漏）；
 *   - orphan（Prepared/Committed 超过 ttl 未推进）可由 expireOrphans 回收；
 *   - 多节点调度器无法提供原子预留时不得假装 gang 成功——本层本地 pool 只做单进程原子。
 * 时间由注入的 `nowMillis` 参数/回调提供，测试用假时间做到期与抢占。
 */
package cactor_tasks

import std.collection.*

/** 资源请求 */
public class ResourceRequest <: ToString {
    public let cpu: Int64
    public let memoryBytes: Int64
    public let gpuCount: Int64
    public let gpuType: String

    public init(cpu!: Int64 = 0, memoryBytes!: Int64 = 0, gpuCount!: Int64 = 0, gpuType!: String = "") {
        if (cpu < 0 || memoryBytes < 0 || gpuCount < 0) {
            throw TaskSpecException("资源请求不能为负")
        }
        if (cpu == 0 && memoryBytes == 0 && gpuCount == 0) {
            throw TaskSpecException("资源请求必须至少声明一种资源")
        }
        if (gpuCount > 0 && gpuType.isEmpty()) {
            throw TaskSpecException("请求 GPU 时必须给出 gpuType")
        }
        this.cpu = cpu
        this.memoryBytes = memoryBytes
        this.gpuCount = gpuCount
        this.gpuType = gpuType
    }

    public static func fromSpec(spec: TaskSpec): ResourceRequest {
        ResourceRequest(cpu: spec.cpu, memoryBytes: spec.memoryBytes, gpuCount: spec.gpuCount,
            gpuType: spec.gpuType)
    }

    public func toString(): String {
        "ResourceRequest(cpu=${cpu} mem=${memoryBytes} gpu=${gpuCount}:${gpuType})"
    }
}

/** 预留状态 */
public enum ReservationStatus <: ToString & Equatable<ReservationStatus> {
    | Prepared
    | Committed
    | Dispatched
    | Released
    | Preempted
    | Expired

    public func isActive(): Bool {
        match (this) {
            case Prepared | Committed | Dispatched => true
            case _ => false
        }
    }

    public func toString(): String {
        match (this) {
            case Prepared => "prepared"
            case Committed => "committed"
            case Dispatched => "dispatched"
            case Released => "released"
            case Preempted => "preempted"
            case Expired => "expired"
        }
    }

    public operator func ==(other: ReservationStatus): Bool {
        toString() == other.toString()
    }

    public operator func !=(other: ReservationStatus): Bool {
        !(this == other)
    }
}

/** 一笔资源预留 */
public class ResourceReservation <: ToString {
    public let reservationId: String
    public let request: ResourceRequest
    public let priority: Int64
    public let expiresAt: Int64
    public let status: ReservationStatus
    public let createdAt: Int64

    public init(reservationId: String, request: ResourceRequest, priority: Int64, expiresAt: Int64,
        status: ReservationStatus, createdAt: Int64) {
        this.reservationId = reservationId
        this.request = request
        this.priority = priority
        this.expiresAt = expiresAt
        this.status = status
        this.createdAt = createdAt
    }

    public func toString(): String {
        "Reservation(${reservationId} ${status.toString()} ${request.toString()} prio=${priority})"
    }
}

/** 资源池容量 */
public class ResourcePool <: ToString {
    private let totalCpu: Int64
    private let totalMemoryBytes: Int64
    private let totalGpu: Int64
    private let gpuType: String
    private var usedCpu: Int64 = 0
    private var usedMemoryBytes: Int64 = 0
    private var usedGpu: Int64 = 0
    private let reservations = HashMap<String, ResourceReservation>()
    private let history = ArrayList<ResourceReservation>()
    private var defaultTtlMillis: Int64

    public init(totalCpu: Int64, totalMemoryBytes: Int64, totalGpu!: Int64 = 0, gpuType!: String = "",
        defaultTtlMillis!: Int64 = 30_000) {
        if (totalCpu < 0 || totalMemoryBytes < 0 || totalGpu < 0) {
            throw TaskSpecException("资源池容量不能为负")
        }
        if (totalGpu > 0 && gpuType.isEmpty()) {
            throw TaskSpecException("GPU 池必须给出 gpuType")
        }
        if (defaultTtlMillis <= 0) {
            throw TaskSpecException("defaultTtlMillis 必须为正")
        }
        this.totalCpu = totalCpu
        this.totalMemoryBytes = totalMemoryBytes
        this.totalGpu = totalGpu
        this.gpuType = gpuType
        this.defaultTtlMillis = defaultTtlMillis
    }

    public func totalCpuValue(): Int64 { totalCpu }
    public func totalMemoryValue(): Int64 { totalMemoryBytes }
    public func totalGpuValue(): Int64 { totalGpu }
    public func usedCpuValue(): Int64 { usedCpu }
    public func usedMemoryValue(): Int64 { usedMemoryBytes }
    public func usedGpuValue(): Int64 { usedGpu }
    public func availableCpu(): Int64 { totalCpu - usedCpu }
    public func availableMemory(): Int64 { totalMemoryBytes - usedMemoryBytes }
    public func availableGpu(): Int64 { totalGpu - usedGpu }

    public func reservation(id: String): Option<ResourceReservation> {
        reservations.get(id)
    }

    public func activeCount(): Int64 {
        var n: Int64 = 0
        for ((_, r) in reservations) {
            if (r.status.isActive()) {
                n++
            }
        }
        n
    }

    private func fits(request: ResourceRequest): Bool {
        if (request.cpu > totalCpu - usedCpu || request.memoryBytes > totalMemoryBytes - usedMemoryBytes) {
            return false
        }
        if (request.gpuCount > 0) {
            if (request.gpuCount > totalGpu - usedGpu || request.gpuType != gpuType) {
                return false
            }
        }
        true
    }

    private func occupy(request: ResourceRequest): Unit {
        usedCpu += request.cpu
        usedMemoryBytes += request.memoryBytes
        usedGpu += request.gpuCount
    }

    private func free(request: ResourceRequest): Unit {
        usedCpu -= request.cpu
        usedMemoryBytes -= request.memoryBytes
        usedGpu -= request.gpuCount
    }

    private func updateState(id: String, status: ReservationStatus, nowMillis: Int64): ResourceReservation {
        let old = reservations.get(id).getOrThrow()
        let updated = ResourceReservation(old.reservationId, old.request, old.priority, old.expiresAt,
            status, old.createdAt)
        reservations[id] = updated
        history.add(updated)
        let _ = nowMillis
        updated
    }

    /**
     * 准备预留（原子）：资源足够则占用并返回 Prepared；不足抛 ResourceExhaustedException，
     * 不占用任何资源、不留下记录（无泄漏）。
     */
    public func prepare(reservationId: String, request: ResourceRequest, nowMillis: Int64,
        priority!: Int64 = 0, ttlMillis!: Int64 = 0): ResourceReservation {
        if (reservationId.isEmpty()) {
            throw ReservationException("reservationId 不能为空")
        }
        if (reservations.contains(reservationId)) {
            throw ReservationException("预留 ${reservationId} 已存在")
        }
        let ttl = if (ttlMillis > 0) { ttlMillis } else { defaultTtlMillis }
        if (!fits(request)) {
            throw ResourceExhaustedException(
                "资源不足：需要 ${request.toString()}，可用 cpu=${availableCpu()} mem=${availableMemory()} gpu=${availableGpu()}")
        }
        occupy(request)
        let res = ResourceReservation(reservationId, request, priority, nowMillis + ttl,
            ReservationStatus.Prepared, nowMillis)
        reservations[reservationId] = res
        history.add(res)
        res
    }

    private func active(id: String): ResourceReservation {
        let res = match (reservations.get(id)) {
            case Some(r) => r
            case None => throw ReservationException("预留 ${id} 不存在")
        }
        if (!res.status.isActive()) {
            throw ReservationException("预留 ${id} 已结束（${res.status.toString()}）")
        }
        res
    }

    /** 提交：Prepared → Committed（全部参与者预留成功才派发的语义） */
    public func commit(reservationId: String, nowMillis: Int64): ResourceReservation {
        let res = active(reservationId)
        if (res.status != ReservationStatus.Prepared) {
            throw ReservationException("只有 Prepared 可提交，${reservationId} 当前 ${res.status.toString()}")
        }
        updateState(reservationId, ReservationStatus.Committed, nowMillis)
    }

    /** 派发：Committed → Dispatched（仍在占用资源） */
    public func dispatch(reservationId: String, nowMillis: Int64): ResourceReservation {
        let res = active(reservationId)
        if (res.status != ReservationStatus.Committed) {
            throw ReservationException("只有 Committed 可派发，${reservationId} 当前 ${res.status.toString()}")
        }
        updateState(reservationId, ReservationStatus.Dispatched, nowMillis)
    }

    /** 释放（任务完成/失败时归还资源；重复释放拒绝，防止重复归还） */
    public func release(reservationId: String, nowMillis: Int64): ResourceReservation {
        let res = active(reservationId)
        free(res.request)
        updateState(reservationId, ReservationStatus.Released, nowMillis)
    }

    /** 抢占：立即归还资源并置 Preempted（仅 Prepared/Committed/Dispatched 可用） */
    public func preempt(reservationId: String, nowMillis: Int64): ResourceReservation {
        let res = active(reservationId)
        free(res.request)
        updateState(reservationId, ReservationStatus.Preempted, nowMillis)
    }

    /**
     * 按优先级抢占换取空间：只抢占 priority 严格更低的活跃预留，直到满足请求；
     * 若仍无法满足（或无法释放足够容量）返回 false 且不抢占任何预留（回滚）。
     */
    public func preemptFor(request: ResourceRequest, nowMillis: Int64, minPriority: Int64): Bool {
        // 候选：priority < minPriority，按 (priority 升序, reservationId) 排序
        let candidates = ArrayList<ResourceReservation>()
        for ((_, r) in reservations) {
            if (r.status.isActive() && r.priority < minPriority) {
                candidates.add(r)
            }
        }
        // 简单插入排序
        let arr = candidates.toArray()
        for (i in 1..arr.size) {
            let cur = arr[i]
            var j = i - 1
            while (j >= 0 && (arr[j].priority > cur.priority ||
                (arr[j].priority == cur.priority && arr[j].reservationId > cur.reservationId))) {
                arr[j + 1] = arr[j]
                j--
            }
            arr[j + 1] = cur
        }
        // 先模拟释放
        var freeCpu = totalCpu - usedCpu
        var freeMem = totalMemoryBytes - usedMemoryBytes
        var freeGpu = totalGpu - usedGpu
        let picked = ArrayList<ResourceReservation>()
        for (r in arr) {
            if (freeCpu >= request.cpu && freeMem >= request.memoryBytes &&
                (request.gpuCount == 0 || (freeGpu >= request.gpuCount && request.gpuType == gpuType))) {
                break
            }
            picked.add(r)
            freeCpu += r.request.cpu
            freeMem += r.request.memoryBytes
            freeGpu += r.request.gpuCount
        }
        if (freeCpu < request.cpu || freeMem < request.memoryBytes ||
            (request.gpuCount > 0 && (freeGpu < request.gpuCount || request.gpuType != gpuType))) {
            return false // 容量不足，不抢占（原子回滚）
        }
        for (r in picked) {
            free(r.request)
            updateState(r.reservationId, ReservationStatus.Preempted, nowMillis)
        }
        true
    }

    /** 回收孤儿预留：活跃状态中 now >= expiresAt 的置 Expired 并归还资源，返回被回收的 id（确定性排序） */
    public func expireOrphans(nowMillis: Int64): Array<String> {
        let expired = ArrayList<String>()
        for ((id, r) in reservations) {
            if (r.status.isActive() && nowMillis >= r.expiresAt) {
                expired.add(id)
            }
        }
        let arr = expired.toArray()
        for (i in 1..arr.size) {
            let cur = arr[i]
            var j = i - 1
            while (j >= 0 && arr[j] > cur) {
                arr[j + 1] = arr[j]
                j--
            }
            arr[j + 1] = cur
        }
        for (id in arr) {
            let r = reservations.get(id).getOrThrow()
            free(r.request)
            updateState(id, ReservationStatus.Expired, nowMillis)
        }
        arr
    }

    /** 对账检查：已占用 == 所有活跃预留之和（不变量） */
    public func checkInvariant(): Bool {
        var cpu: Int64 = 0
        var mem: Int64 = 0
        var gpu: Int64 = 0
        for ((_, r) in reservations) {
            if (r.status.isActive()) {
                cpu += r.request.cpu
                mem += r.request.memoryBytes
                gpu += r.request.gpuCount
            }
        }
        cpu == usedCpu && mem == usedMemoryBytes && gpu == usedGpu &&
            usedCpu <= totalCpu && usedMemoryBytes <= totalMemoryBytes && usedGpu <= totalGpu &&
            usedCpu >= 0 && usedMemoryBytes >= 0 && usedGpu >= 0
    }

    public func toString(): String {
        "ResourcePool(cpu=${usedCpu}/${totalCpu} mem=${usedMemoryBytes}/${totalMemoryBytes} gpu=${usedGpu}/${totalGpu})"
    }
}
