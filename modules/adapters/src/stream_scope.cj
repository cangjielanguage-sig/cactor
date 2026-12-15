/*
 * CActor Adapters - 租户流作用域（计划 20261213 §5 DurableStream 补强）
 *
 * 在既有 `cactor_platform.durable.DurableStreamRegistry` 之上加**租户命名空间隔离**与
 * 游标续读契约：
 *   - 每个流路径固定为 `tenant/<tenant>/<name>`；tenant 与 name 都拒绝路径分隔符、`..`、
 *     空白与控制字符，避免通过名称逃逸到其它租户命名空间；
 *   - `readPage` 按游标有界分页（`maxRows` 限制在 1..MAX_READ_ROWS），返回的 `nextOffset`
 *     可直接用于重连后的 `resume`；重复读同一游标不会跳号或重复消费；
 *   - `readByPath` 只允许本作用域前缀的路径，跨租户路径明确拒绝（`TenantIsolationException`）。
 * 租户长期/情节记忆与向量索引不在 CActor；这里只做流隔离与恢复契约。
 */
package cactor_adapters

import std.collection.*
import cactor_platform.durable.{
    DurableStreamRegistry, DurableStream, StreamRead, StreamRecord, MAX_READ_ROWS
}

/** 租户隔离违规（跨租户路径 / 非法 tenant / 非法流名） */
public class TenantIsolationException <: Exception {
    public init(message: String) {
        super(message)
    }
}

/** 租户流作用域 */
public class TenantStreamScope <: ToString {
    private let registry: DurableStreamRegistry
    private let tenantValue: String

    public init(registry: DurableStreamRegistry, tenant: String) {
        checkTenantName(tenant)
        this.registry = registry
        this.tenantValue = tenant
    }

    public func tenant(): String {
        tenantValue
    }

    /** 本租户某条流的完整路径 */
    public func pathOf(name: String): String {
        validateName(name)
        "tenant/${tenantValue}/${name}"
    }

    private func validateName(name: String): Unit {
        checkStreamName(name)
    }

    private func ensureOwnedPath(path: String): Unit {
        let prefix = "tenant/${tenantValue}/"
        if (!path.startsWith(prefix)) {
            throw TenantIsolationException("路径 ${path} 不属于租户 ${tenantValue}")
        }
        let rest = path[prefix.size..]
        if (rest.isEmpty()) {
            throw TenantIsolationException("路径 ${path} 缺少流名")
        }
        validateName(rest)
        // 禁止路径穿越段
        for (segment in path.split("/")) {
            if (segment.isEmpty() || segment == "." || segment == "..") {
                throw TenantIsolationException("路径含非法段: ${path}")
            }
        }
    }

    /** 取得（不存在则创建）本租户流 */
    public func stream(name: String, ttlSeconds!: Int64 = 0): DurableStream {
        registry.stream(pathOf(name), ttlSeconds: ttlSeconds)
    }

    /** 追加一条记录，返回 offset */
    public func append(name: String, payload: String, producerId!: String = "anonymous"): Int64 {
        stream(name).append(payload, producerId: producerId)
    }

    /**
     * 按游标有界分页读（断线恢复契约）：
     * 同一游标重复读返回同一批记录；maxRows 被限制在 1..MAX_READ_ROWS。
     */
    public func readPage(name: String, fromOffset: Int64, maxRows!: Int64 = 64): StreamRead {
        if (fromOffset < 0) {
            throw TenantIsolationException("游标不能为负: ${fromOffset}")
        }
        if (maxRows <= 0) {
            throw TenantIsolationException("maxRows 必须为正: ${maxRows}")
        }
        let rows = min(maxRows, MAX_READ_ROWS)
        stream(name).read(fromOffset: fromOffset, maxRows: rows)
    }

    /** 断线重连：从上次 `nextOffset` 续读 */
    public func resume(name: String, nextOffsetFromLastPage: Int64, maxRows!: Int64 = 64): StreamRead {
        readPage(name, nextOffsetFromLastPage, maxRows: maxRows)
    }

    public func exists(name: String): Bool {
        registry.exists(pathOf(name))
    }

    public func delete(name: String): Unit {
        if (registry.exists(pathOf(name))) {
            stream(name).delete()
        }
    }

    /** 只读本租户路径；跨租户路径明确拒绝 */
    public func readByPath(path: String, fromOffset: Int64, maxRows!: Int64 = 64): StreamRead {
        ensureOwnedPath(path)
        if (fromOffset < 0) {
            throw TenantIsolationException("游标不能为负: ${fromOffset}")
        }
        if (maxRows <= 0) {
            throw TenantIsolationException("maxRows 必须为正: ${maxRows}")
        }
        registry.stream(path).read(fromOffset: fromOffset, maxRows: min(maxRows, MAX_READ_ROWS))
    }

    public func toString(): String {
        "TenantStreamScope(${tenantValue})"
    }
}

func checkTenantName(tenant: String): Unit {
    if (tenant.isEmpty()) {
        throw TenantIsolationException("tenant 不能为空")
    }
    checkSegment(tenant, "tenant")
}

func checkStreamName(name: String): Unit {
    if (name.isEmpty()) {
        throw TenantIsolationException("流名不能为空")
    }
    if (name.startsWith("/") || name.endsWith("/") || name.contains("//")) {
        throw TenantIsolationException("流名不能以 '/' 开头/结尾或含空段: ${name}")
    }
    for (segment in name.split("/")) {
        if (segment.isEmpty() || segment == "." || segment == "..") {
            throw TenantIsolationException("流名含非法段: ${name}")
        }
        checkSegment(segment, "流名段")
    }
}

func checkSegment(segment: String, what: String): Unit {
    for (b in segment.toArray()) {
        if (b == 47u8 || b == 92u8 || b == 46u8 || b == 0u8 || b == 10u8 || b == 13u8 ||
            b == 32u8 || b == 9u8) {
            throw TenantIsolationException("${what} 不能包含 '/' '\\' '.' 空白 换行 NUL: ${segment}")
        }
    }
}


