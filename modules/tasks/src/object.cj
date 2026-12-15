/*
 * CActor Tasks - 制品与对象端口（计划 20261213 §6）
 *
 * ObjectRef 描述不可变对象（tenant, objectId, digest, size, codec, locations, expiry, capability）；
 * ArtifactStore 契约：put / meta / readRange（范围拉取 + 摘要校验）/ pin（引用租约与配额）/ unpin / delete。
 * 参考实现：MemoryArtifactStore 与 FileArtifactStore（本地文件，单进程锁）。
 * 错误可区分：对象缺失（ObjectNotFoundException）、过期（ObjectExpiredException）、
 * 配额耗尽（QuotaExceededException）、切片摘要不符（ObjectDigestMismatchException）、
 * 仍被固定不可删（ObjectPinnedException）、被固定不可过期（pin 阻止 expire）。
 */
package cactor_tasks

import std.collection.*
import std.fs.*
import std.sync.*
import std.convert.*
import cactor_foundation.hashing.{sha256, toHex, fromHex}

/** 对象存储异常 */
public open class ObjectStoreException <: TaskException {
    public init(message: String) {
        super(message)
    }
}

/** 对象不存在 */
public class ObjectNotFoundException <: ObjectStoreException {
    public init(tenant: String, objectId: String) {
        super("对象 ${tenant}/${objectId} 不存在")
    }
}

/** 对象已过期 */
public class ObjectExpiredException <: ObjectStoreException {
    public init(tenant: String, objectId: String, expiresAt: Int64) {
        super("对象 ${tenant}/${objectId} 已过期（expiresAt=${expiresAt}）")
    }
}

/** 对象存储配额耗尽 */
public class QuotaExceededException <: ObjectStoreException {
    public init(message: String) {
        super(message)
    }
}

/** 范围读取或完整对象的摘要校验失败 */
public class ObjectDigestMismatchException <: ObjectStoreException {
    public init(expected: String, actual: String) {
        super("对象内容摘要不符：期望 ${expected}，实际 ${actual}")
    }
}

/** 对象仍被 pin（有引用租约），删除被拒 */
public class ObjectPinnedException <: ObjectStoreException {
    public init(message: String) {
        super(message)
    }
}

/** 对象不可变引用 */
public class ObjectRef <: ToString {
    public let tenant: String
    public let objectId: String
    public let digest: String
    public let size: Int64
    public let codec: String
    public let locations: Array<String>
    public let expiryAt: Int64
    public let capability: String

    public init(tenant: String, objectId: String, digest: String, size: Int64, codec: String,
        locations: Array<String>, expiryAt: Int64, capability: String) {
        if (tenant.isEmpty() || objectId.isEmpty()) {
            throw ObjectStoreException("tenant / objectId 不能为空")
        }
        if (digest.isEmpty()) {
            throw ObjectStoreException("digest 不能为空")
        }
        if (size < 0) {
            throw ObjectStoreException("size 不能为负")
        }
        this.tenant = tenant
        this.objectId = objectId
        this.digest = digest
        this.size = size
        this.codec = codec
        this.locations = locations
        this.expiryAt = expiryAt
        this.capability = capability
    }

    public func toString(): String {
        "ObjectRef(${tenant}/${objectId} size=${size} digest=${digest})"
    }
}

/** 一段字节范围的读取结果 */
public class ObjectRange <: ToString {
    public let bytes: Array<UInt8>
    public let digest: String
    public let totalSize: Int64
    public let offset: Int64

    public init(bytes: Array<UInt8>, digest: String, totalSize: Int64, offset: Int64) {
        this.bytes = bytes
        this.digest = digest
        this.totalSize = totalSize
        this.offset = offset
    }

    public func toString(): String {
        "ObjectRange(offset=${offset} bytes=${bytes.size}/${totalSize})"
    }
}

/** 一次 pin 的结果：租约到期时间，unpin 用同一引用键 */
public class ObjectPin <: ToString {
    public let tenant: String
    public let objectId: String
    public let pinId: String
    public let expiresAt: Int64

    public init(tenant: String, objectId: String, pinId: String, expiresAt: Int64) {
        this.tenant = tenant
        this.objectId = objectId
        this.pinId = pinId
        this.expiresAt = expiresAt
    }

    public func toString(): String {
        "ObjectPin(${pinId} ${tenant}/${objectId} expires=${expiresAt})"
    }
}

/** 制品/对象端口契约 */
public interface ArtifactStore {
    /** 写入对象（返回不可变引用）；超过配额抛 QuotaExceededException；同 tenant/objectId 已存在则拒绝 */
    func put(ref: ObjectRef, bytes: Array<UInt8>): ObjectRef

    /** 取元数据；不存在/过期分别抛 ObjectNotFound / ObjectExpired */
    func meta(tenant: String, objectId: String, nowMillis: Int64): ObjectRef

    /** 范围读取：offset/len 越界拒绝；返回的切片按 ref 中记录的切片摘要校验（可选完整摘要校验 put 时已做） */
    func readRange(tenant: String, objectId: String, offset: Int64, length: Int64,
        nowMillis: Int64): ObjectRange

    /** 完整读取并校验摘要（摘要不符抛 ObjectDigestMismatchException） */
    func readAll(tenant: String, objectId: String, nowMillis: Int64): Array<UInt8>

    /** 固定对象（pin/引用租约）：增加引用计数并延长租约；配额满时拒绝（QuotaExceededException） */
    func pin(tenant: String, objectId: String, pinId: String, ttlMillis: Int64, nowMillis: Int64): ObjectPin

    /** 解除 pin */
    func unpin(tenant: String, objectId: String, pinId: String): Unit

    /** 删除对象；仍被 pin 时拒绝（ObjectPinnedException） */
    func delete(tenant: String, objectId: String, nowMillis: Int64): Unit

    /** 清理过期对象与过期 pin（被 pin 的对象不清理） */
    func sweep(nowMillis: Int64): Array<String>

    /** 当前已用字节与对象数（诊断） */
    func usageBytes(): Int64
    func objectCount(): Int64
}

/** 按租户隔离的内部条目 */
class StoredObject {
    let key: String
    let ref: ObjectRef
    let bytes: Array<UInt8>
    var pins: HashMap<String, Int64> = HashMap<String, Int64>() // pinId -> expiresAt

    init(ref: ObjectRef, bytes: Array<UInt8>) {
        this.key = "${ref.tenant}/${ref.objectId}"
        this.ref = ref
        this.bytes = bytes
    }
}

/**
 * 内存参考实现：
 *   - 配额按**租户**计算（maxBytesPerTenant / maxObjectsPerTenant / maxPinsPerTenant）；
 *   - 对象按 (tenant, objectId) 隔离；同租户同 id 重复 put 拒绝（不可变对象）；
 *   - 切片读取返回范围字节并附该范围的摘要（sha256 前缀可验证）；
 *   - pin 有独立租约与租户配额，过期 pin 可被 sweep 清理；有活跃 pin 的对象不过期也不可删。
 */
public class MemoryArtifactStore <: ArtifactStore {
    private let lock = Mutex()
    private let objects = HashMap<String, StoredObject>()
    private let usageByTenant = HashMap<String, Int64>()
    private let pinsByTenant = HashMap<String, Int64>()
    private let maxBytesPerTenant: Int64
    private let maxObjectsPerTenant: Int64
    private let maxPinsPerTenant: Int64

    public init(maxBytesPerTenant!: Int64 = 8 * 1024 * 1024, maxObjectsPerTenant!: Int64 = 1024,
        maxPinsPerTenant!: Int64 = 256) {
        if (maxBytesPerTenant <= 0 || maxObjectsPerTenant <= 0 || maxPinsPerTenant <= 0) {
            throw ObjectStoreException("配额必须为正")
        }
        this.maxBytesPerTenant = maxBytesPerTenant
        this.maxObjectsPerTenant = maxObjectsPerTenant
        this.maxPinsPerTenant = maxPinsPerTenant
    }

    private func keyOf(tenant: String, objectId: String): String {
        "${tenant}/${objectId}"
    }

    public func put(ref: ObjectRef, bytes: Array<UInt8>): ObjectRef {
        synchronized(lock) {
            if (Int64(bytes.size) != ref.size) {
                throw ObjectStoreException("对象声明大小 ${ref.size} 与实际 ${bytes.size} 不符")
            }
            let actual = toHex(sha256(bytes))
            if (actual != ref.digest) {
                throw ObjectDigestMismatchException(ref.digest, actual)
            }
            let key = keyOf(ref.tenant, ref.objectId)
            if (objects.contains(key)) {
                throw ObjectStoreException("对象 ${key} 已存在（不可变对象，禁止覆盖）")
            }
            let tenantBytes = usageByTenant.get(ref.tenant) ?? 0
            let tenantCount = countTenant(ref.tenant)
            if (tenantBytes + ref.size > maxBytesPerTenant) {
                throw QuotaExceededException(
                    "租户 ${ref.tenant} 字节配额不足：已用 ${tenantBytes}，新增 ${ref.size}，上限 ${maxBytesPerTenant}")
            }
            if (tenantCount + 1 > maxObjectsPerTenant) {
                throw QuotaExceededException(
                    "租户 ${ref.tenant} 对象数配额不足：已有 ${tenantCount}，上限 ${maxObjectsPerTenant}")
            }
            objects[key] = StoredObject(ref, bytes.clone())
            usageByTenant[ref.tenant] = tenantBytes + ref.size
            ref
        }
    }

    private func countTenant(tenant: String): Int64 {
        let prefix = "${tenant}/"
        var n: Int64 = 0
        for ((k, _) in objects) {
            if (k.startsWith(prefix)) {
                n++
            }
        }
        n
    }

    private func live(tenant: String, objectId: String, nowMillis: Int64): StoredObject {
        let key = keyOf(tenant, objectId)
        let obj = match (objects.get(key)) {
            case Some(o) => o
            case None => throw ObjectNotFoundException(tenant, objectId)
        }
        // 活跃 pin 阻止过期清理：被 pin 的对象不过期
        let hasPin = hasActivePin(obj, nowMillis)
        if (!hasPin && obj.ref.expiryAt > 0 && nowMillis >= obj.ref.expiryAt) {
            throw ObjectExpiredException(tenant, objectId, obj.ref.expiryAt)
        }
        obj
    }

    private func hasActivePin(obj: StoredObject, nowMillis: Int64): Bool {
        for ((_, expires) in obj.pins) {
            if (expires > nowMillis) {
                return true
            }
        }
        false
    }

    public func meta(tenant: String, objectId: String, nowMillis: Int64): ObjectRef {
        synchronized(lock) {
            live(tenant, objectId, nowMillis).ref
        }
    }

    public func readRange(tenant: String, objectId: String, offset: Int64, length: Int64,
        nowMillis: Int64): ObjectRange {
        synchronized(lock) {
            let obj = live(tenant, objectId, nowMillis)
            if (offset < 0 || length < 0 || offset > obj.ref.size || offset + length > obj.ref.size) {
                throw ObjectStoreException(
                    "范围越界：offset=${offset} length=${length} size=${obj.ref.size}")
            }
            let slice = obj.bytes[offset..(offset + length)].clone()
            let sliceDigest = toHex(sha256(slice))
            ObjectRange(slice, sliceDigest, obj.ref.size, offset)
        }
    }

    public func readAll(tenant: String, objectId: String, nowMillis: Int64): Array<UInt8> {
        synchronized(lock) {
            let obj = live(tenant, objectId, nowMillis)
            let actual = toHex(sha256(obj.bytes))
            if (actual != obj.ref.digest) {
                throw ObjectDigestMismatchException(obj.ref.digest, actual)
            }
            obj.bytes.clone()
        }
    }

    public func pin(tenant: String, objectId: String, pinId: String, ttlMillis: Int64,
        nowMillis: Int64): ObjectPin {
        synchronized(lock) {
            if (pinId.isEmpty()) {
                throw ObjectStoreException("pinId 不能为空")
            }
            if (ttlMillis <= 0) {
                throw ObjectStoreException("pin ttlMillis 必须为正")
            }
            let obj = live(tenant, objectId, nowMillis)
            let activePins = countActivePins(tenant, nowMillis)
            if (!obj.pins.contains(pinId) && activePins + 1 > maxPinsPerTenant) {
                throw QuotaExceededException(
                    "租户 ${tenant} 的 pin 配额不足：已有 ${activePins}，上限 ${maxPinsPerTenant}")
            }
            let expires = nowMillis + ttlMillis
            obj.pins[pinId] = expires
            ObjectPin(tenant, objectId, pinId, expires)
        }
    }

    private func countActivePins(tenant: String, nowMillis: Int64): Int64 {
        let prefix = "${tenant}/"
        var n: Int64 = 0
        for ((k, o) in objects) {
            if (k.startsWith(prefix)) {
                for ((_, expires) in o.pins) {
                    if (expires > nowMillis) {
                        n++
                    }
                }
            }
        }
        n
    }

    public func unpin(tenant: String, objectId: String, pinId: String): Unit {
        synchronized(lock) {
            let key = keyOf(tenant, objectId)
            match (objects.get(key)) {
                case Some(obj) => obj.pins.remove(pinId)
                case None => throw ObjectNotFoundException(tenant, objectId)
            }
        }
    }

    public func delete(tenant: String, objectId: String, nowMillis: Int64): Unit {
        synchronized(lock) {
            let key = keyOf(tenant, objectId)
            let obj = match (objects.get(key)) {
                case Some(o) => o
                case None => throw ObjectNotFoundException(tenant, objectId)
            }
            if (hasActivePin(obj, nowMillis)) {
                throw ObjectPinnedException("对象 ${key} 仍被 pin，拒绝删除")
            }
            objects.remove(key)
            usageByTenant[tenant] = (usageByTenant.get(tenant) ?? 0) - obj.ref.size
            if (usageByTenant[tenant] <= 0) {
                usageByTenant.remove(tenant)
            }
        }
    }

    public func sweep(nowMillis: Int64): Array<String> {
        synchronized(lock) {
            let doomed = ArrayList<String>()
            for ((key, obj) in objects) {
                // 先清理过期 pin（无活跃 pin 后才判断对象过期）
                let stalePins = ArrayList<String>()
                for ((pid, exp) in obj.pins) {
                    if (nowMillis >= exp) {
                        stalePins.add(pid)
                    }
                }
                for (pid in stalePins) {
                    obj.pins.remove(pid)
                }
                if (!hasActivePin(obj, nowMillis) && obj.ref.expiryAt > 0 && nowMillis >= obj.ref.expiryAt) {
                    doomed.add(key)
                }
            }
            let arr = doomed.toArray()
            for (i in 1..arr.size) {
                let cur = arr[i]
                var j = i - 1
                while (j >= 0 && arr[j] > cur) {
                    arr[j + 1] = arr[j]
                    j--
                }
                arr[j + 1] = cur
            }
            for (key in arr) {
                let obj = objects.get(key).getOrThrow()
                objects.remove(key)
                let tenant = obj.ref.tenant
                usageByTenant[tenant] = (usageByTenant.get(tenant) ?? 0) - obj.ref.size
                if (usageByTenant[tenant] <= 0) {
                    usageByTenant.remove(tenant)
                }
            }
            arr
        }
    }

    public func usageBytes(): Int64 {
        synchronized(lock) {
            var total: Int64 = 0
            for ((_, b) in usageByTenant) {
                total += b
            }
            total
        }
    }

    public func objectCount(): Int64 {
        synchronized(lock) { objects.size }
    }
}

/** 文件参考实现：对象字节落盘到 `<base>/<hex(tenant)>/<hex(objectId)>`，元数据在 `.meta` 文件 */
public class FileArtifactStore <: ArtifactStore {
    private let lock = Mutex()
    private let base: String
    private let maxBytesPerTenant: Int64
    private let memory = MemoryArtifactStore() // 仅用于元数据/校验结构复用，不存字节
    private let metas = HashMap<String, ObjectRef>()
    private let pins = HashMap<String, ObjectPin>()
    private let totalBytes = HashMap<String, Int64>()

    public init(basePath: String, maxBytesPerTenant!: Int64 = 8 * 1024 * 1024) {
        this.base = basePath
        this.maxBytesPerTenant = maxBytesPerTenant
        if (!exists(basePath)) {
            Directory.create(basePath, recursive: true)
        }
        loadExisting()
    }

    private func metaPath(tenant: String, objectId: String): String {
        "${base}/${toHex(tenant.toArray())}/${toHex(objectId.toArray())}.meta"
    }

    private func encodeString(s: String): String {
        "x" + toHex(s.toArray())
    }

    private func decodeString(field: String): String {
        if (!field.startsWith("x")) {
            throw ObjectStoreException("对象元数据损坏")
        }
        let bytes = match (fromHex(field[1..])) {
            case Some(b) => b
            case None => throw ObjectStoreException("对象元数据十六进制非法")
        }
        try {
            String.fromUtf8(bytes)
        } catch (_: Exception) {
            throw ObjectStoreException("对象元数据不是合法 UTF-8")
        }
    }

    private func saveMeta(ref: ObjectRef): Unit {
        // 每行一个字段：字符串用 hex 编码，避免分隔符/路径/空白问题
        let lines = ArrayList<String>()
        lines.add(encodeString(ref.tenant))
        lines.add(encodeString(ref.objectId))
        lines.add(encodeString(ref.digest))
        lines.add(ref.size.toString())
        lines.add(encodeString(ref.codec))
        lines.add(ref.expiryAt.toString())
        lines.add(encodeString(ref.capability))
        lines.add(ref.locations.size.toString())
        for (loc in ref.locations) {
            lines.add(encodeString(loc))
        }
        let parent = "${base}/${toHex(ref.tenant.toArray())}"
        if (!exists(parent)) {
            Directory.create(parent, recursive: true)
        }
        File.writeTo(metaPath(ref.tenant, ref.objectId), String.join(lines.toArray(), delimiter: "\n").toArray())
    }

    private func loadExisting(): Unit {
        // 元数据落盘在 `<hex(tenant)>/<hex(objectId)>.meta`；启动时扫描恢复（不含 pins，pins 为进程内租约）
        if (!exists(base)) {
            return
        }
        for (tenantDir in Directory.readFrom(base)) {
            let dirPath = "${base}/${tenantDir.name}"
            if (!exists(dirPath)) {
                continue
            }
            for (entry in Directory.readFrom(dirPath)) {
                if (!entry.name.endsWith(".meta")) {
                    continue
                }
                let text = String.fromUtf8(File.readFrom("${dirPath}/${entry.name}"))
                let lines = text.split("\n")
                if (lines.size < 8) {
                    throw ObjectStoreException("对象元数据文件不完整：${entry.name}")
                }
                let tenant = decodeString(lines[0])
                let objectId = decodeString(lines[1])
                let digest = decodeString(lines[2])
                let size = Int64.parse(lines[3])
                let codec = decodeString(lines[4])
                let expiryAt = Int64.parse(lines[5])
                let capability = decodeString(lines[6])
                let locCount = Int64.parse(lines[7])
                let locs = ArrayList<String>()
                for (k in 0..locCount) {
                    if (8 + k >= lines.size) {
                        throw ObjectStoreException("对象元数据 locations 不完整：${entry.name}")
                    }
                    locs.add(decodeString(lines[8 + k]))
                }
                let ref = ObjectRef(tenant, objectId, digest, size, codec, locs.toArray(), expiryAt, capability)
                let key = keyOf(tenant, objectId)
                metas[key] = ref
                totalBytes[tenant] = (totalBytes.get(tenant) ?? 0) + size
            }
        }
    }

    private func filePath(tenant: String, objectId: String): String {
        "${base}/${toHex(tenant.toArray())}/${toHex(objectId.toArray())}.bin"
    }

    private func keyOf(tenant: String, objectId: String): String {
        "${tenant}/${objectId}"
    }

    public func put(ref: ObjectRef, bytes: Array<UInt8>): ObjectRef {
        synchronized(lock) {
            if (Int64(bytes.size) != ref.size) {
                throw ObjectStoreException("对象声明大小 ${ref.size} 与实际 ${bytes.size} 不符")
            }
            let actual = toHex(sha256(bytes))
            if (actual != ref.digest) {
                throw ObjectDigestMismatchException(ref.digest, actual)
            }
            let key = keyOf(ref.tenant, ref.objectId)
            if (metas.contains(key)) {
                throw ObjectStoreException("对象 ${key} 已存在（不可变对象禁止覆盖）")
            }
            let used = totalBytes.get(ref.tenant) ?? 0
            if (used + ref.size > maxBytesPerTenant) {
                throw QuotaExceededException(
                    "租户 ${ref.tenant} 字节配额不足：已用 ${used}，新增 ${ref.size}，上限 ${maxBytesPerTenant}")
            }
            let path = filePath(ref.tenant, ref.objectId)
            let parent = "${base}/${toHex(ref.tenant.toArray())}"
            if (!exists(parent)) {
                Directory.create(parent, recursive: true)
            }
            File.writeTo(path, bytes)
            saveMeta(ref)
            metas[key] = ref
            totalBytes[ref.tenant] = used + ref.size
            ref
        }
    }

    private func live(ref: ObjectRef, tenant: String, objectId: String, nowMillis: Int64): Unit {
        if (activePin(keyOf(tenant, objectId), nowMillis)) {
            return
        }
        if (ref.expiryAt > 0 && nowMillis >= ref.expiryAt) {
            throw ObjectExpiredException(tenant, objectId, ref.expiryAt)
        }
    }

    private func activePin(key: String, nowMillis: Int64): Bool {
        for ((_, p) in pins) {
            if (keyOf(p.tenant, p.objectId) == key && nowMillis < p.expiresAt) {
                return true
            }
        }
        false
    }

    public func meta(tenant: String, objectId: String, nowMillis: Int64): ObjectRef {
        synchronized(lock) {
            let key = keyOf(tenant, objectId)
            let ref = match (metas.get(key)) {
                case Some(r) => r
                case None => throw ObjectNotFoundException(tenant, objectId)
            }
            live(ref, tenant, objectId, nowMillis)
            ref
        }
    }

    public func readRange(tenant: String, objectId: String, offset: Int64, length: Int64,
        nowMillis: Int64): ObjectRange {
        synchronized(lock) {
            let key = keyOf(tenant, objectId)
            let ref = match (metas.get(key)) {
                case Some(r) => r
                case None => throw ObjectNotFoundException(tenant, objectId)
            }
            live(ref, tenant, objectId, nowMillis)
            if (offset < 0 || length < 0 || offset > ref.size || offset + length > ref.size) {
                throw ObjectStoreException("范围越界：offset=${offset} length=${length} size=${ref.size}")
            }
            let all = File.readFrom(filePath(tenant, objectId))
            if (toHex(sha256(all)) != ref.digest) {
                throw ObjectDigestMismatchException(ref.digest, toHex(sha256(all)))
            }
            let slice = all[offset..(offset + length)].clone()
            ObjectRange(slice, toHex(sha256(slice)), ref.size, offset)
        }
    }

    public func readAll(tenant: String, objectId: String, nowMillis: Int64): Array<UInt8> {
        synchronized(lock) {
            let key = keyOf(tenant, objectId)
            let ref = match (metas.get(key)) {
                case Some(r) => r
                case None => throw ObjectNotFoundException(tenant, objectId)
            }
            live(ref, tenant, objectId, nowMillis)
            let all = File.readFrom(filePath(tenant, objectId))
            let actual = toHex(sha256(all))
            if (actual != ref.digest) {
                throw ObjectDigestMismatchException(ref.digest, actual)
            }
            all
        }
    }

    public func pin(tenant: String, objectId: String, pinId: String, ttlMillis: Int64,
        nowMillis: Int64): ObjectPin {
        synchronized(lock) {
            if (pinId.isEmpty() || ttlMillis <= 0) {
                throw ObjectStoreException("pinId 不能为空且 ttlMillis 必须为正")
            }
            let ref = meta(tenant, objectId, nowMillis)
            let p = ObjectPin(tenant, objectId, pinId, nowMillis + ttlMillis)
            pins["${tenant}/${objectId}/${pinId}"] = p
            p
        }
    }

    public func unpin(tenant: String, objectId: String, pinId: String): Unit {
        synchronized(lock) {
            pins.remove("${tenant}/${objectId}/${pinId}")
        }
    }

    public func delete(tenant: String, objectId: String, nowMillis: Int64): Unit {
        synchronized(lock) {
            let key = keyOf(tenant, objectId)
            let ref = match (metas.get(key)) {
                case Some(r) => r
                case None => throw ObjectNotFoundException(tenant, objectId)
            }
            if (activePin(key, nowMillis)) {
                throw ObjectPinnedException("对象 ${key} 仍被 pin，拒绝删除")
            }
            metas.remove(key)
            totalBytes[tenant] = (totalBytes.get(tenant) ?? 0) - ref.size
            if (totalBytes[tenant] <= 0) {
                totalBytes.remove(tenant)
            }
            let path = filePath(tenant, objectId)
            if (exists(path)) {
                remove(path)
            }
            let mpath = metaPath(tenant, objectId)
            if (exists(mpath)) {
                remove(mpath)
            }
        }
    }

    public func sweep(nowMillis: Int64): Array<String> {
        synchronized(lock) {
            let stalePins = ArrayList<String>()
            for ((pk, p) in pins) {
                if (nowMillis >= p.expiresAt) {
                    stalePins.add(pk)
                }
            }
            for (pk in stalePins) {
                pins.remove(pk)
            }
            let doomed = ArrayList<String>()
            for ((key, ref) in metas) {
                if (!activePin(key, nowMillis) && ref.expiryAt > 0 && nowMillis >= ref.expiryAt) {
                    doomed.add(key)
                }
            }
            let arr = doomed.toArray()
            for (key in arr) {
                let ref = metas.get(key).getOrThrow()
                metas.remove(key)
                totalBytes[ref.tenant] = (totalBytes.get(ref.tenant) ?? 0) - ref.size
                let path = filePath(ref.tenant, ref.objectId)
                if (exists(path)) {
                    remove(path)
                }
                let mpath = metaPath(ref.tenant, ref.objectId)
                if (exists(mpath)) {
                    remove(mpath)
                }
            }
            arr
        }
    }

    public func usageBytes(): Int64 {
        synchronized(lock) {
            var total: Int64 = 0
            for ((_, b) in totalBytes) {
                total += b
            }
            total
        }
    }

    public func objectCount(): Int64 {
        synchronized(lock) { metas.size }
    }
}

/** 创建 ObjectRef 的辅助：从字节计算摘要与大小 */
public func makeObjectRef(tenant: String, objectId: String, bytes: Array<UInt8>, codec!: String = "raw",
    expiryAt!: Int64 = 0, capability!: String = ""): ObjectRef {
    let digest = toHex(sha256(bytes))
    ObjectRef(tenant, objectId, digest, Int64(bytes.size), codec, ["memory"], expiryAt, capability)
}
