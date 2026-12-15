/*
 * CActor Ops - 独立组件健康状态（计划 20261213 §7 / 20261212 §10.3）
 *
 * "控制面故障、目录过期、证书失效、对象存储不可用各有独立健康状态。"
 * 每个组件单独报告 Healthy / Degraded / Unhealthy；聚合规则显式且确定：
 *   - 任一 required（关键）组件 Unhealthy → 整体 Unhealthy；
 *   - 任一 optional 组件 Unhealthy 或组件 Degraded → 整体 Degraded；
 *   - 否则 Healthy。
 * `CertificateExpiryGuard` 按注入的 nowMillis 判定证书到期：已过期 → Unhealthy，
 * 剩余时间低于警戒窗口 → Degraded（提醒轮换），未提供证书时间不影响。
 */
package cactor_ops

import std.collection.*
import std.sync.*

/** 组件健康级别 */
public enum HealthStatus <: ToString & Equatable<HealthStatus> {
    | Healthy
    | Degraded
    | Unhealthy

    public func worst(other: HealthStatus): HealthStatus {
        let a = rank()
        let b = other.rank()
        if (a >= b) { this } else { other }
    }

    private func rank(): Int64 {
        match (this) {
            case Healthy => 0
            case Degraded => 1
            case Unhealthy => 2
        }
    }

    public func toString(): String {
        match (this) {
            case Healthy => "healthy"
            case Degraded => "degraded"
            case Unhealthy => "unhealthy"
        }
    }

    public operator func ==(other: HealthStatus): Bool {
        toString() == other.toString()
    }

    public operator func !=(other: HealthStatus): Bool {
        !(this == other)
    }
}

/** 一个组件的健康结果 */
public class ComponentHealth <: ToString {
    public let component: String
    public let status: HealthStatus
    public let detail: String
    public let checkedAt: Int64
    public let required: Bool

    public init(component: String, status: HealthStatus, detail: String, checkedAt: Int64,
        required!: Bool = true) {
        if (component.isEmpty()) {
            throw OpsException("component 不能为空")
        }
        this.component = component
        this.status = status
        this.detail = detail
        this.checkedAt = checkedAt
        this.required = required
    }

    public func toString(): String {
        "${component}:${status.toString()}${if (required) { "" } else { "(optional)" }} ${detail}"
    }
}

/** 整体健康报告（各组件独立状态 + 聚合级别） */
public class HealthReport <: ToString {
    public let overall: HealthStatus
    public let components: Array<ComponentHealth>

    public init(overall: HealthStatus, components: Array<ComponentHealth>) {
        this.overall = overall
        this.components = components
    }

    public func component(name: String): Option<ComponentHealth> {
        for (c in components) {
            if (c.component == name) {
                return Some(c)
            }
        }
        None<ComponentHealth>
    }

    /** 渲染为 JSON（组件按名排序，确定性；字段值经转义） */
    public func renderJson(): String {
        let sorted = components.clone()
        for (i in 1..sorted.size) {
            let cur = sorted[i]
            var j = i - 1
            while (j >= 0 && sorted[j].component > cur.component) {
                sorted[j + 1] = sorted[j]
                j--
            }
            sorted[j + 1] = cur
        }
        let sb = StringBuilder()
        sb.append("{\"overall\":\"${overall.toString()}\",\"components\":[")
        var first = true
        for (c in sorted) {
            if (!first) {
                sb.append(",")
            }
            first = false
            sb.append("{\"component\":\"${jsonEscape(c.component)}\",")
            sb.append("\"status\":\"${c.status.toString()}\",")
            sb.append("\"required\":${if (c.required) { "true" } else { "false" }},")
            sb.append("\"detail\":\"${jsonEscape(c.detail)}\",")
            sb.append("\"checkedAt\":${c.checkedAt}}")
        }
        sb.append("]}")
        sb.toString()
    }

    public func toString(): String {
        "HealthReport(${overall.toString()} components=${components.size})"
    }
}

/** 注册式健康检查器：每个组件独立状态，不因一个组件故障而丢失其它组件的观测 */
public class HealthRegistry <: ToString {
    private let mutex = Mutex()
    private let components = HashMap<String, ComponentHealth>()

    public init() {}

    /** 注册或更新组件状态 */
    public func report(component: String, status: HealthStatus, detail: String, checkedAt: Int64,
        required!: Bool = true): Unit {
        if (component.isEmpty()) {
            throw OpsException("component 不能为空")
        }
        synchronized(mutex) {
            components[component] = ComponentHealth(component, status, detail, checkedAt, required: required)
        }
    }

    /** 标记为不健康（快捷） */
    public func markUnhealthy(component: String, detail: String, checkedAt: Int64, required!: Bool = true): Unit {
        report(component, HealthStatus.Unhealthy, detail, checkedAt, required: required)
    }

    public func markHealthy(component: String, checkedAt: Int64, required!: Bool = true): Unit {
        report(component, HealthStatus.Healthy, "ok", checkedAt, required: required)
    }

    /** 聚合当前全部组件状态 */
    public func overall(): HealthReport {
        synchronized(mutex) {
            let names = ArrayList<String>()
            for ((name, _) in components) {
                names.add(name)
            }
            let arr = names.toArray()
            for (i in 1..arr.size) {
                let cur = arr[i]
                var j = i - 1
                while (j >= 0 && arr[j] > cur) {
                    arr[j + 1] = arr[j]
                    j--
                }
                arr[j + 1] = cur
            }
            let list = ArrayList<ComponentHealth>()
            var overall = HealthStatus.Healthy
            for (name in arr) {
                let c = components.get(name).getOrThrow()
                list.add(c)
                if (c.status == HealthStatus.Unhealthy) {
                    if (c.required) {
                        overall = HealthStatus.Unhealthy
                    } else if (overall == HealthStatus.Healthy) {
                        overall = HealthStatus.Degraded
                    }
                } else if (c.status == HealthStatus.Degraded && overall == HealthStatus.Healthy) {
                    overall = HealthStatus.Degraded
                }
            }
            HealthReport(overall, list.toArray())
        }
    }

    public func componentHealth(name: String): Option<ComponentHealth> {
        synchronized(mutex) {
            components.get(name)
        }
    }

    public func toString(): String {
        "HealthRegistry(components=${components.size})"
    }
}

/** 证书到期检查（注入 nowMillis，测试用虚拟时间） */
public class CertificateExpiryGuard <: ToString {
    private let component: String
    private let subject: String
    private let notAfterMillis: Int64
    private let warnWindowMillis: Int64

    public init(component: String, subject: String, notAfterMillis: Int64,
        warnWindowMillis!: Int64 = 7 * 24 * 3600 * 1000) {
        if (component.isEmpty() || subject.isEmpty()) {
            throw OpsException("component / subject 不能为空")
        }
        if (warnWindowMillis <= 0) {
            throw OpsException("warnWindowMillis 必须为正")
        }
        this.component = component
        this.subject = subject
        this.notAfterMillis = notAfterMillis
        this.warnWindowMillis = warnWindowMillis
    }

    public func evaluate(nowMillis: Int64): ComponentHealth {
        let remaining = notAfterMillis - nowMillis
        if (remaining <= 0) {
            return ComponentHealth(component, HealthStatus.Unhealthy,
                "证书 ${subject} 已过期（notAfter=${notAfterMillis}）", nowMillis)
        }
        if (remaining <= warnWindowMillis) {
            return ComponentHealth(component, HealthStatus.Degraded,
                "证书 ${subject} 即将到期（剩余 ${remaining}ms）", nowMillis)
        }
        ComponentHealth(component, HealthStatus.Healthy, "证书 ${subject} 有效", nowMillis)
    }

    public func reportInto(registry: HealthRegistry, nowMillis: Int64): Unit {
        let h = evaluate(nowMillis)
        registry.report(component, h.status, h.detail, nowMillis)
    }

    public func toString(): String {
        "${component}(${subject} until ${notAfterMillis})"
    }
}

func jsonEscape(text: String): String {
    let sb = StringBuilder()
    for (b in text.toArray()) {
        match (b) {
            case 34u8 => sb.append("\\\"")
            case 92u8 => sb.append("\\\\")
            case 10u8 => sb.append("\\n")
            case 13u8 => sb.append("\\r")
            case 9u8 => sb.append("\\t")
            case _ =>
                if (b < 32u8) {
                    sb.append("?")
                } else {
                    sb.append(Rune(UInt32(b)))
                }
        }
    }
    sb.toString()
}
