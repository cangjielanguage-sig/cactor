/*
 * Copyright (c) 2024. All rights reserved.
 * CActor Core.Protocol - 协议线格式、编解码支撑与注册表（W13，计划 §7.4）
 *
 * 线格式（大端，确定性字节，不做语言对象反射）：
 *   magic            4 字节 "CAPP"
 *   formatVersion    1 字节（当前 1）
 *   protocolId       UInt32 长度 + UTF-8
 *   schemaVersion    UInt64（8 字节）
 *   typeId           UInt64（8 字节）
 *   fieldCount       UInt32（4 字节）
 *   每个字段（按 fieldId 升序写出）：
 *     fieldId        UInt64（8 字节）
 *     flags          UInt8（bit0=optional）
 *     typeTag        UInt8（ProtocolFieldType.tag()）
 *     payloadLength  UInt32（4 字节）
 *     payload        payloadLength 字节（值编码走 MessageFieldWriter/Reader）
 *
 * 解码规则（计划 §7.4）：
 *   - 协议 id / schema 版本不符 → `SchemaMismatchException`（明确拒绝，不猜）；
 *   - 未知字段：optional 标记为 1 时跳过并累计 `skippedExtensions`；标记为 0（必需）时
 *     `UnknownRequiredFieldException`（拒绝，不静默丢数据）；
 *   - 字段重复、类型标签与清单不符、可选性与清单不符、长度越界、尾部多余字节 →
 *     `ProtocolException`；
 *   - 缺少清单里的必需字段 → `ProtocolException`；可选字段缺省按类型默认值补齐；
 *   - 先校验长度上界与剩余字节再分配，避免伪造长度触发巨量分配。
 */
package cactor_core.protocol

import std.collection.*
import std.sync.*
import cactor_core.message.{Message, MessageFieldWriter, MessageFieldReader}

let PROTOCOL_MAGIC: Array<UInt8> = [67u8, 65u8, 80u8, 80u8] // "CAPP"
let PROTOCOL_FORMAT_VERSION: UInt8 = 1u8
/** 单帧协议负载上限（8 MiB）：解码前先检查，防止伪造长度 */
public let PROTOCOL_MAX_PAYLOAD: Int64 = 8 * 1024 * 1024

/** 协议编解码器（由 `@Protocol` 宏生成，也可手写实现） */
public interface ProtocolCodec {
    /** 本编解码器对应的协议清单 */
    func manifest(): ProtocolManifest

    /** 编码一条协议消息（消息类型必须是本协议清单里的类型） */
    func encode(message: Message): Array<UInt8>

    /** 解码一条协议消息（必须是已知协议版本且字段符合清单） */
    func decode(payload: Array<UInt8>): Message

    /**
     * 解码并给出统计信息（跳过的可选扩展字段数等）。
     * 默认转交 decode，扩展字段计数为 0（手写实现可覆盖）。
     */
    func decodeWithStats(payload: Array<UInt8>): ProtocolDecoded {
        ProtocolDecoded(decode(payload), 0, manifest().id, manifest().schemaVersion, -1)
    }
}

/** 解码结果与统计 */
public class ProtocolDecoded {
    public let message: Message
    /** 被跳过的未知可选扩展字段数 */
    public let skippedExtensions: Int64
    public let protocolId: String
    public let schemaVersion: Int64
    public let typeId: Int64

    public init(message: Message, skippedExtensions: Int64, protocolId: String, schemaVersion: Int64,
        typeId: Int64) {
        this.message = message
        this.skippedExtensions = skippedExtensions
        this.protocolId = protocolId
        this.schemaVersion = schemaVersion
        this.typeId = typeId
    }

    public func toString(): String {
        "ProtocolDecoded(${protocolId}@${schemaVersion} type=${typeId} skipped=${skippedExtensions})"
    }
}

/** 已解析的协议头（用于多版本路由） */
public class ProtocolHeader {
    public let protocolId: String
    public let schemaVersion: Int64
    public let typeId: Int64
    public let fieldCount: Int64

    public init(protocolId: String, schemaVersion: Int64, typeId: Int64, fieldCount: Int64) {
        this.protocolId = protocolId
        this.schemaVersion = schemaVersion
        this.typeId = typeId
        this.fieldCount = fieldCount
    }

    public func toString(): String {
        "${protocolId}@${schemaVersion} type=${typeId} fields=${fieldCount}"
    }
}

/** 大端写出工具（编解码内部使用） */
class ProtocolByteSink {
    private var buf: Array<UInt8> = Array<UInt8>(64, repeat: 0)
    private var pos: Int64 = 0

    init() {}

    private func ensure(n: Int64): Unit {
        let required = pos + n
        if (required > buf.size) {
            var cap = buf.size * 2
            while (cap < required) {
                cap *= 2
            }
            let grown = Array<UInt8>(cap, repeat: 0)
            buf.copyTo(grown, 0, 0, pos)
            buf = grown
        }
    }

    func u8(v: UInt8): Unit {
        ensure(1)
        buf[pos] = v
        pos++
    }

    @OverflowWrapping
    func u32(v: Int64): Unit {
        ensure(4)
        let u = UInt64(v)
        buf[pos] = UInt8((u >> 24) & 0xFF)
        buf[pos + 1] = UInt8((u >> 16) & 0xFF)
        buf[pos + 2] = UInt8((u >> 8) & 0xFF)
        buf[pos + 3] = UInt8(u & 0xFF)
        pos += 4
    }

    @OverflowWrapping
    func u64(v: Int64): Unit {
        ensure(8)
        let u = UInt64(v)
        buf[pos] = UInt8((u >> 56) & 0xFF)
        buf[pos + 1] = UInt8((u >> 48) & 0xFF)
        buf[pos + 2] = UInt8((u >> 40) & 0xFF)
        buf[pos + 3] = UInt8((u >> 32) & 0xFF)
        buf[pos + 4] = UInt8((u >> 24) & 0xFF)
        buf[pos + 5] = UInt8((u >> 16) & 0xFF)
        buf[pos + 6] = UInt8((u >> 8) & 0xFF)
        buf[pos + 7] = UInt8(u & 0xFF)
        pos += 8
    }

    func bytes(data: Array<UInt8>): Unit {
        ensure(data.size)
        data.copyTo(buf, 0, pos, data.size)
        pos += data.size
    }

    func length(): Int64 {
        pos
    }

    func toArray(): Array<UInt8> {
        buf[0..pos].clone()
    }
}

/** 大端读入工具（带边界检查） */
class ProtocolByteCursor {
    private let data: Array<UInt8>
    private var pos: Int64 = 0

    init(data: Array<UInt8>) {
        this.data = data
    }

    func offset(): Int64 {
        pos
    }

    func remaining(): Int64 {
        data.size - pos
    }

    private func need(n: Int64): Unit {
        if (n < 0 || pos + n > data.size) {
            throw ProtocolException("协议数据不完整：位置 ${pos} 需要 ${n} 字节，共 ${data.size} 字节")
        }
    }

    func u8(): UInt8 {
        need(1)
        let v = data[pos]
        pos++
        v
    }

    func u32(): Int64 {
        need(4)
        let v = (Int64(data[pos]) << 24) | (Int64(data[pos + 1]) << 16) |
            (Int64(data[pos + 2]) << 8) | Int64(data[pos + 3])
        pos += 4
        v
    }

    @OverflowWrapping
    func u64(): Int64 {
        need(8)
        var v: Int64 = 0
        for (i in 0..8) {
            v = (v << 8) | Int64(data[pos + i])
        }
        pos += 8
        v
    }

    func slice(n: Int64): Array<UInt8> {
        need(n)
        let out = data[pos..(pos + n)].clone()
        pos += n
        out
    }
}

/**
 * 协议字段编码器：按 fieldId 追加字段（顺序不限，`finish()` 排序后写出）。
 *
 * 生成的编解码器每写一个字段前都会校验清单里的字段编号/类型/可选性与调用一致，
 * 防止字段写错位置或类型漂移。
 */
public class ProtocolFieldWriter {
    private let manifest: ProtocolManifest
    private let typeId: Int64
    private let sink = ProtocolByteSink()
    private var fieldIds = ArrayList<Int64>()
    private var flags = ArrayList<UInt8>()
    private var tags = ArrayList<UInt8>()
    private var values = ArrayList<Array<UInt8>>()

    public init(manifest: ProtocolManifest, typeId: Int64) {
        match (manifest.typeByTypeId(typeId)) {
            case Some(_) => ()
            case None => throw ProtocolException("协议 ${manifest.id} 没有类型编号 ${typeId}")
        }
        this.manifest = manifest
        this.typeId = typeId
    }

    private func specOf(fieldId: Int64): ProtocolFieldSpec {
        let typeSpec = match (manifest.typeByTypeId(typeId)) {
            case Some(t) => t
            case None => throw ProtocolException("协议 ${manifest.id} 没有类型编号 ${typeId}")
        }
        match (typeSpec.field(fieldId)) {
            case Some(f) => f
            case None => throw ProtocolException(
                "协议 ${manifest.id} 类型 ${typeSpec.name} 没有字段编号 ${fieldId}")
        }
    }

    private func checkDuplicate(fieldId: Int64): Unit {
        for (id in fieldIds) {
            if (id == fieldId) {
                throw ProtocolException("协议 ${manifest.id} 的字段 ${fieldId} 重复写入")
            }
        }
    }

    private func addField(fieldId: Int64, expectedType: ProtocolFieldType, valueBytes: Array<UInt8>,
        optional: Bool): Unit {
        let spec = specOf(fieldId)
        if (spec.fieldType != expectedType) {
            throw ProtocolException(
                "协议 ${manifest.id} 字段 ${fieldId} (${spec.name}) 声明为 ${spec.fieldType.toString()}，" +
                "写入的是 ${expectedType.toString()}")
        }
        if (spec.optional != optional) {
            throw ProtocolException(
                "协议 ${manifest.id} 字段 ${fieldId} (${spec.name}) 的可选性与声明不符")
        }
        checkDuplicate(fieldId)
        fieldIds.add(fieldId)
        flags.add(if (optional) { 1u8 } else { 0u8 })
        tags.add(expectedType.tag())
        values.add(valueBytes)
        let _ = sink
    }

    private func writeValue(writer: MessageFieldWriter): Unit {
        let _ = writer
    }

    /**
     * 写入一个字符串字段。
     * @param optional 调用方的可选性标记；必须与清单声明一致，否则拒绝
     */
    public func writeString(fieldId: Int64, value: String, optional!: Bool = false): ProtocolFieldWriter {
        let w = MessageFieldWriter()
        w.writeString(value)
        addField(fieldId, ProtocolFieldType.StringType, w.toArray(), optional)
        this
    }

    public func writeInt64(fieldId: Int64, value: Int64, optional!: Bool = false): ProtocolFieldWriter {
        let w = MessageFieldWriter()
        w.writeInt64(value)
        addField(fieldId, ProtocolFieldType.Int64Type, w.toArray(), optional)
        this
    }

    public func writeFloat64(fieldId: Int64, value: Float64, optional!: Bool = false): ProtocolFieldWriter {
        let w = MessageFieldWriter()
        w.writeFloat64(value)
        addField(fieldId, ProtocolFieldType.Float64Type, w.toArray(), optional)
        this
    }

    public func writeBool(fieldId: Int64, value: Bool, optional!: Bool = false): ProtocolFieldWriter {
        let w = MessageFieldWriter()
        w.writeBool(value)
        addField(fieldId, ProtocolFieldType.BoolType, w.toArray(), optional)
        this
    }

    public func writeStrings(fieldId: Int64, value: Array<String>, optional!: Bool = false): ProtocolFieldWriter {
        let w = MessageFieldWriter()
        w.writeStrings(value)
        addField(fieldId, ProtocolFieldType.StringsType, w.toArray(), optional)
        this
    }

    public func writeInt64s(fieldId: Int64, value: Array<Int64>, optional!: Bool = false): ProtocolFieldWriter {
        let w = MessageFieldWriter()
        w.writeInt64s(value)
        addField(fieldId, ProtocolFieldType.Int64sType, w.toArray(), optional)
        this
    }

    public func writeFloat64s(fieldId: Int64, value: Array<Float64>, optional!: Bool = false): ProtocolFieldWriter {
        let w = MessageFieldWriter()
        w.writeFloat64s(value)
        addField(fieldId, ProtocolFieldType.Float64sType, w.toArray(), optional)
        this
    }

    public func writeBools(fieldId: Int64, value: Array<Bool>, optional!: Bool = false): ProtocolFieldWriter {
        let w = MessageFieldWriter()
        w.writeBools(value)
        addField(fieldId, ProtocolFieldType.BoolsType, w.toArray(), optional)
        this
    }

    public func writeOptionString(fieldId: Int64, value: Option<String>, optional!: Bool = false): ProtocolFieldWriter {
        let w = MessageFieldWriter()
        w.writeOptionString(value)
        addField(fieldId, ProtocolFieldType.OptionStringType, w.toArray(), optional)
        this
    }

    public func writeOptionInt64(fieldId: Int64, value: Option<Int64>, optional!: Bool = false): ProtocolFieldWriter {
        let w = MessageFieldWriter()
        w.writeOptionInt64(value)
        addField(fieldId, ProtocolFieldType.OptionInt64Type, w.toArray(), optional)
        this
    }

    public func writeOptionFloat64(fieldId: Int64, value: Option<Float64>, optional!: Bool = false): ProtocolFieldWriter {
        let w = MessageFieldWriter()
        w.writeOptionFloat64(value)
        addField(fieldId, ProtocolFieldType.OptionFloat64Type, w.toArray(), optional)
        this
    }

    public func writeOptionBool(fieldId: Int64, value: Option<Bool>, optional!: Bool = false): ProtocolFieldWriter {
        let w = MessageFieldWriter()
        w.writeOptionBool(value)
        addField(fieldId, ProtocolFieldType.OptionBoolType, w.toArray(), optional)
        this
    }

    public func writeStringMap(fieldId: Int64, value: HashMap<String, String>, optional!: Bool = false): ProtocolFieldWriter {
        let w = MessageFieldWriter()
        w.writeStringMap(value)
        addField(fieldId, ProtocolFieldType.StringMapType, w.toArray(), optional)
        this
    }

    public func writeInt64Map(fieldId: Int64, value: HashMap<String, Int64>, optional!: Bool = false): ProtocolFieldWriter {
        let w = MessageFieldWriter()
        w.writeInt64Map(value)
        addField(fieldId, ProtocolFieldType.Int64MapType, w.toArray(), optional)
        this
    }

    public func writeFloat64Map(fieldId: Int64, value: HashMap<String, Float64>, optional!: Bool = false): ProtocolFieldWriter {
        let w = MessageFieldWriter()
        w.writeFloat64Map(value)
        addField(fieldId, ProtocolFieldType.Float64MapType, w.toArray(), optional)
        this
    }

    public func writeBoolMap(fieldId: Int64, value: HashMap<String, Bool>, optional!: Bool = false): ProtocolFieldWriter {
        let w = MessageFieldWriter()
        w.writeBoolMap(value)
        addField(fieldId, ProtocolFieldType.BoolMapType, w.toArray(), optional)
        this
    }

    /** 校验必需字段齐全后，按 fieldId 升序写出完整帧 */
    public func finish(): Array<UInt8> {
        let typeSpec = match (manifest.typeByTypeId(typeId)) {
            case Some(t) => t
            case None => throw ProtocolException("协议 ${manifest.id} 没有类型编号 ${typeId}")
        }
        let n = fieldIds.size
        for (spec in typeSpec.fields) {
            var found = false
            for (id in fieldIds) {
                if (id == spec.fieldId) {
                    found = true
                }
            }
            if (!found && !spec.optional) {
                throw ProtocolException(
                    "协议 ${manifest.id} 类型 ${typeSpec.name} 缺少必需字段 ${spec.fieldId} (${spec.name})")
            }
        }
        // 排序（按 fieldId 升序，字段来源已校验无重复）
        let order = Array<Int64>(n, { i => i })
        for (i in 1..order.size) {
            let cur = order[i]
            var j = i - 1
            while (j >= 0 && fieldIds[order[j]] > fieldIds[cur]) {
                order[j + 1] = order[j]
                j--
            }
            order[j + 1] = cur
        }
        sink.bytes(PROTOCOL_MAGIC)
        sink.u8(PROTOCOL_FORMAT_VERSION)
        let idBytes = manifest.id.toArray()
        sink.u32(idBytes.size)
        sink.bytes(idBytes)
        sink.u64(manifest.schemaVersion)
        sink.u64(typeId)
        sink.u32(n)
        for (k in 0..n) {
            let idx = order[k]
            sink.u64(fieldIds[idx])
            sink.u8(flags[idx])
            sink.u8(tags[idx])
            sink.u32(values[idx].size)
            sink.bytes(values[idx])
        }
        sink.toArray()
    }
}

/** 协议字段读取器：按 fieldId 读值（可选字段缺省时返回类型默认值） */
public class ProtocolFieldReader {
    private let fields: HashMap<Int64, (UInt8, Array<UInt8>)>
    private let skipped: Int64

    init(fields: HashMap<Int64, (UInt8, Array<UInt8>)>, skipped: Int64) {
        this.fields = fields
        this.skipped = skipped
    }

    public func skippedExtensions(): Int64 {
        skipped
    }

    private func payloadOf(fieldId: Int64, expected: ProtocolFieldType): Array<UInt8> {
        match (fields.get(fieldId)) {
            case Some((tag, data)) =>
                if (tag != expected.tag()) {
                    throw ProtocolException("字段 ${fieldId} 类型标签 ${tag} 与期望 ${expected.toString()} 不符")
                }
                data
            case None =>
                // 可选字段缺省：返回该类型的默认编码
                defaultPayload(expected)
        }
    }

    private func defaultPayload(fieldType: ProtocolFieldType): Array<UInt8> {
        let w = MessageFieldWriter()
        match (fieldType) {
            case StringType => w.writeString("")
            case Int64Type => w.writeInt64(0)
            case Float64Type => w.writeFloat64(0.0)
            case BoolType => w.writeBool(false)
            case StringsType => w.writeStrings(Array<String>())
            case Int64sType => w.writeInt64s(Array<Int64>())
            case Float64sType => w.writeFloat64s(Array<Float64>())
            case BoolsType => w.writeBools(Array<Bool>())
            case OptionStringType => w.writeOptionString(None<String>)
            case OptionInt64Type => w.writeOptionInt64(None<Int64>)
            case OptionFloat64Type => w.writeOptionFloat64(None<Float64>)
            case OptionBoolType => w.writeOptionBool(None<Bool>)
            case StringMapType => w.writeStringMap(HashMap<String, String>())
            case Int64MapType => w.writeInt64Map(HashMap<String, Int64>())
            case Float64MapType => w.writeFloat64Map(HashMap<String, Float64>())
            case BoolMapType => w.writeBoolMap(HashMap<String, Bool>())
        }
        w.toArray()
    }

    private func readerOf(fieldId: Int64, expected: ProtocolFieldType): MessageFieldReader {
        MessageFieldReader(payloadOf(fieldId, expected))
    }

    public func readString(fieldId: Int64): String {
        readerOf(fieldId, ProtocolFieldType.StringType).readString()
    }

    public func readInt64(fieldId: Int64): Int64 {
        readerOf(fieldId, ProtocolFieldType.Int64Type).readInt64()
    }

    public func readFloat64(fieldId: Int64): Float64 {
        readerOf(fieldId, ProtocolFieldType.Float64Type).readFloat64()
    }

    public func readBool(fieldId: Int64): Bool {
        readerOf(fieldId, ProtocolFieldType.BoolType).readBool()
    }

    public func readStrings(fieldId: Int64): Array<String> {
        readerOf(fieldId, ProtocolFieldType.StringsType).readStrings()
    }

    public func readInt64s(fieldId: Int64): Array<Int64> {
        readerOf(fieldId, ProtocolFieldType.Int64sType).readInt64s()
    }

    public func readFloat64s(fieldId: Int64): Array<Float64> {
        readerOf(fieldId, ProtocolFieldType.Float64sType).readFloat64s()
    }

    public func readBools(fieldId: Int64): Array<Bool> {
        readerOf(fieldId, ProtocolFieldType.BoolsType).readBools()
    }

    public func readOptionString(fieldId: Int64): Option<String> {
        readerOf(fieldId, ProtocolFieldType.OptionStringType).readOptionString()
    }

    public func readOptionInt64(fieldId: Int64): Option<Int64> {
        readerOf(fieldId, ProtocolFieldType.OptionInt64Type).readOptionInt64()
    }

    public func readOptionFloat64(fieldId: Int64): Option<Float64> {
        readerOf(fieldId, ProtocolFieldType.OptionFloat64Type).readOptionFloat64()
    }

    public func readOptionBool(fieldId: Int64): Option<Bool> {
        readerOf(fieldId, ProtocolFieldType.OptionBoolType).readOptionBool()
    }

    public func readStringMap(fieldId: Int64): HashMap<String, String> {
        readerOf(fieldId, ProtocolFieldType.StringMapType).readStringMap()
    }

    public func readInt64Map(fieldId: Int64): HashMap<String, Int64> {
        readerOf(fieldId, ProtocolFieldType.Int64MapType).readInt64Map()
    }

    public func readFloat64Map(fieldId: Int64): HashMap<String, Float64> {
        readerOf(fieldId, ProtocolFieldType.Float64MapType).readFloat64Map()
    }

    public func readBoolMap(fieldId: Int64): HashMap<String, Bool> {
        readerOf(fieldId, ProtocolFieldType.BoolMapType).readBoolMap()
    }
}

/** 解析协议头（不检查清单，供多版本路由与错误分类） */
public func readProtocolHeader(payload: Array<UInt8>): ProtocolHeader {
    let c = ProtocolByteCursor(payload)
    for (b in PROTOCOL_MAGIC) {
        if (c.u8() != b) {
            throw ProtocolException("协议魔数不符（不是 CAPP 帧）")
        }
    }
    let fmt = c.u8()
    if (fmt != PROTOCOL_FORMAT_VERSION) {
        throw ProtocolException("不支持的协议格式版本 ${fmt}")
    }
    let idLen = c.u32()
    if (idLen < 0 || idLen > PROTOCOL_MAX_PAYLOAD) {
        throw ProtocolException("协议 id 长度非法: ${idLen}")
    }
    let idBytes = c.slice(idLen)
    let id = try {
        String.fromUtf8(idBytes)
    } catch (_: Exception) {
        throw ProtocolException("协议 id 不是合法的 UTF-8")
    }
    let version = c.u64()
    let typeId = c.u64()
    let fieldCount = c.u32()
    ProtocolHeader(id, version, typeId, fieldCount)
}

/**
 * 按清单解码协议帧。
 *
 * 构造时解析并校验帧头、字段记录与必需字段齐全；生成的编解码器随后按 `typeId()`
 * 分支用 `fields()` 读取各字段值，最后调用 `decoded(message)` 组装结果。
 */
public class ProtocolDecoder {
    private let manifest: ProtocolManifest
    private let headerId: String
    private let headerVersion: Int64
    private let typeIdValue: Int64
    private let fieldReader: ProtocolFieldReader
    private let skipped: Int64

    public init(payload: Array<UInt8>, manifest: ProtocolManifest) {
        if (payload.size > PROTOCOL_MAX_PAYLOAD) {
            throw ProtocolException("协议数据超过上限 ${PROTOCOL_MAX_PAYLOAD} 字节: ${payload.size}")
        }
        let c = ProtocolByteCursor(payload)
        for (b in PROTOCOL_MAGIC) {
            if (c.u8() != b) {
                throw ProtocolException("协议魔数不符（不是 CAPP 帧）")
            }
        }
        let fmt = c.u8()
        if (fmt != PROTOCOL_FORMAT_VERSION) {
            throw ProtocolException("不支持的协议格式版本 ${fmt}")
        }
        let idLen = c.u32()
        if (idLen < 0 || idLen > PROTOCOL_MAX_PAYLOAD) {
            throw ProtocolException("协议 id 长度非法: ${idLen}")
        }
        let idBytes = c.slice(idLen)
        let frameId = try {
            String.fromUtf8(idBytes)
        } catch (_: Exception) {
            throw ProtocolException("协议 id 不是合法的 UTF-8")
        }
        if (frameId != manifest.id) {
            throw SchemaMismatchException("协议 id 不符：帧为 ${frameId}，本端为 ${manifest.id}")
        }
        let version = c.u64()
        if (version != manifest.schemaVersion) {
            throw SchemaMismatchException(
                "协议 ${manifest.id} 的 schema 版本不符：帧为 ${version}，本端为 ${manifest.schemaVersion}")
        }
        let typeId = c.u64()
        let typeSpec = match (manifest.typeByTypeId(typeId)) {
            case Some(t) => t
            case None => throw ProtocolException("协议 ${manifest.id} 没有类型编号 ${typeId}")
        }
        let fieldCount = c.u32()
        // 每条记录最小 14 字节（8 id + 1 flags + 1 tag + 4 len）
        if (fieldCount < 0 || fieldCount > c.remaining() / 14) {
            throw ProtocolException("协议字段数 ${fieldCount} 与剩余数据不匹配")
        }
        let seen = HashSet<Int64>()
        let fields = HashMap<Int64, (UInt8, Array<UInt8>)>()
        var skipped: Int64 = 0
        for (_ in 0..fieldCount) {
            let fieldId = c.u64()
            let flags = c.u8()
            let typeTag = c.u8()
            let length = c.u32()
            if (length < 0 || length > c.remaining()) {
                throw ProtocolException("字段 ${fieldId} 的长度 ${length} 越界")
            }
            let data = c.slice(length)
            if ((flags & 0xFEu8) != 0u8) {
                throw ProtocolException("字段 ${fieldId} 的标志位非法: ${flags}")
            }
            let optional = (flags & 1u8) == 1u8
            if (seen.contains(fieldId)) {
                throw ProtocolException("字段 ${fieldId} 重复出现")
            }
            seen.add(fieldId)
            match (typeSpec.field(fieldId)) {
                case Some(spec) =>
                    if (spec.optional != optional) {
                        throw ProtocolException(
                            "字段 ${fieldId} (${spec.name}) 的可选性与清单不符")
                    }
                    if (spec.fieldType.tag() != typeTag) {
                        throw ProtocolException(
                            "字段 ${fieldId} (${spec.name}) 类型标签 ${typeTag} 与清单 ${spec.fieldType.toString()} 不符")
                    }
                    fields[fieldId] = (typeTag, data)
                case None =>
                    if (!optional) {
                        throw UnknownRequiredFieldException("未知必需字段 ${fieldId}（协议 ${manifest.id} 类型 ${typeSpec.name}）")
                    }
                    // 未知可选扩展字段：跳过并计数（不交付给业务）
                    skipped++
            }
        }
        // 尾部不能有多余字节
        if (c.offset() != payload.size) {
            throw ProtocolException("协议帧尾部有多余 ${payload.size - c.offset()} 字节")
        }
        // 必需字段必须齐全
        for (spec in typeSpec.fields) {
            if (!spec.optional && !fields.contains(spec.fieldId)) {
                throw ProtocolException(
                    "缺少必需字段 ${spec.fieldId} (${spec.name})（协议 ${manifest.id} 类型 ${typeSpec.name}）")
            }
        }
        this.manifest = manifest
        this.headerId = frameId
        this.headerVersion = version
        this.typeIdValue = typeId
        this.skipped = skipped
        this.fieldReader = ProtocolFieldReader(fields, skipped)
    }

    public func typeId(): Int64 {
        typeIdValue
    }

    public func protocolId(): String {
        headerId
    }

    public func schemaVersion(): Int64 {
        headerVersion
    }

    public func skippedExtensions(): Int64 {
        skipped
    }

    public func fields(): ProtocolFieldReader {
        fieldReader
    }

    /** 组装解码结果与统计 */
    public func decoded(message: Message): ProtocolDecoded {
        ProtocolDecoded(message, skipped, headerId, headerVersion, typeIdValue)
    }
}

/**
 * 协议编解码器注册表（按 `protocolId@schemaVersion` 登记）。
 *
 * 冲突检测：同一个 `protocolId@schemaVersion` 用不同清单（schema 摘要不同）注册时抛异常，
 * 不静默覆盖；同摘要重复注册无害。
 */
public class ProtocolCodecRegistry {
    private static let codecs: HashMap<String, ProtocolCodec> = HashMap<String, ProtocolCodec>()
    private static let digests: HashMap<String, String> = HashMap<String, String>()
    private static let lock: Mutex = Mutex()

    private static func keyOf(protocolId: String, schemaVersion: Int64): String {
        "${protocolId}@${schemaVersion}"
    }

    /** 注册一个协议编解码器 */
    public static func register(codec: ProtocolCodec): Unit {
        let manifest = codec.manifest()
        let key = keyOf(manifest.id, manifest.schemaVersion)
        synchronized(lock) {
            match (digests.get(key)) {
                case Some(existing) =>
                    if (existing != manifest.digest()) {
                        throw ProtocolException(
                            "协议 ${key} 已注册且 schema 摘要不同（已注册 ${existing}，新注册 ${manifest.digest()}）")
                    }
                    // 同摘要重复注册：幂等
                    codecs[key] = codec
                case None =>
                    digests[key] = manifest.digest()
                    codecs[key] = codec
            }
        }
    }

    /** 按协议 id 与 schema 版本查找 */
    public static func lookup(protocolId: String, schemaVersion: Int64): Option<ProtocolCodec> {
        synchronized(lock) {
            codecs.get(keyOf(protocolId, schemaVersion))
        }
    }

    /** 编码并写出帧 */
    public static func encode(protocolId: String, schemaVersion: Int64, message: Message): Array<UInt8> {
        let codec = match (lookup(protocolId, schemaVersion)) {
            case Some(c) => c
            case None => throw ProtocolException("未注册的协议 ${protocolId}@${schemaVersion}")
        }
        codec.encode(message)
    }

    /** 按帧头里的协议 id 与版本查找编解码器并解码 */
    public static func decode(payload: Array<UInt8>): ProtocolDecoded {
        let header = readProtocolHeader(payload)
        let codec = match (lookup(header.protocolId, header.schemaVersion)) {
            case Some(c) => c
            case None => throw SchemaMismatchException(
                "本端不支持协议 ${header.protocolId}@${header.schemaVersion}")
        }
        codec.decodeWithStats(payload)
    }

    /** 已注册的协议键（用于观测与测试） */
    public static func registeredKeys(): Array<String> {
        synchronized(lock) {
            codecs.keys().toArray()
        }
    }
}
