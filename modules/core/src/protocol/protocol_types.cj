/*
 * Copyright (c) 2024. All rights reserved.
 * CActor Core.Protocol - 协议清单、字段类型与 Schema 快照（W13，计划 §7.4 / §9）
 *
 * 设计要点（对照 docs/plan/20261212.md §4.2 / §7.4 / §9）：
 *   - 业务信封字段含 `protocolId、schemaVersion、typeId、payload`：协议身份与类型编号显式声明，
 *     不依赖语言对象的反射或类名哈希；
 *   - **稳定编号显式分配**：类型 id 与字段 id 由协议清单给出，删除字段后编号保留
 *     （`SchemaDiff` 校验），禁止拿枚举顺序当永久 wire ID；
 *   - 清单只包含声明式数据（协议 id、版本、类型、字段），宏或手写都能构造；
 *   - 本文件不依赖宏、不依赖远程层，也没有外部依赖（核心层零外部依赖约束）。
 */
package cactor_core.protocol

import std.collection.*
import cactor_foundation.hashing.{sha256, toHex}

/** 协议编解码/清单错误 */
public open class ProtocolException <: Exception {
    public init(message: String) {
        super(message)
    }
}

/** 协议 id 不符或 schema 版本不符（对端数据来自另一版本） */
public class SchemaMismatchException <: ProtocolException {
    public init(message: String) {
        super(message)
    }
}

/** 未知的必需字段：不能跳过，必须拒绝 */
public class UnknownRequiredFieldException <: ProtocolException {
    public init(message: String) {
        super(message)
    }
}

/**
 * 协议字段类型。
 *
 * 每个类型对应一个固定的线上标签（`tag()`）和一组 MessageFieldWriter/Reader 编解码方法后缀。
 * 新增类型必须追加新标签，不能改变已有标签。
 */
public enum ProtocolFieldType <: ToString & Equatable<ProtocolFieldType> {
    | StringType
    | Int64Type
    | Float64Type
    | BoolType
    | StringsType
    | Int64sType
    | Float64sType
    | BoolsType
    | OptionStringType
    | OptionInt64Type
    | OptionFloat64Type
    | OptionBoolType
    | StringMapType
    | Int64MapType
    | Float64MapType
    | BoolMapType

    /** 线上类型标签（1..16，稳定不变） */
    public func tag(): UInt8 {
        match (this) {
            case StringType => 1u8
            case Int64Type => 2u8
            case Float64Type => 3u8
            case BoolType => 4u8
            case StringsType => 5u8
            case Int64sType => 6u8
            case Float64sType => 7u8
            case BoolsType => 8u8
            case OptionStringType => 9u8
            case OptionInt64Type => 10u8
            case OptionFloat64Type => 11u8
            case OptionBoolType => 12u8
            case StringMapType => 13u8
            case Int64MapType => 14u8
            case Float64MapType => 15u8
            case BoolMapType => 16u8
        }
    }

    /** 按标签还原类型；未知标签返回 None */
    public static func fromTag(tag: UInt8): Option<ProtocolFieldType> {
        match (tag) {
            case 1 => Some(StringType)
            case 2 => Some(Int64Type)
            case 3 => Some(Float64Type)
            case 4 => Some(BoolType)
            case 5 => Some(StringsType)
            case 6 => Some(Int64sType)
            case 7 => Some(Float64sType)
            case 8 => Some(BoolsType)
            case 9 => Some(OptionStringType)
            case 10 => Some(OptionInt64Type)
            case 11 => Some(OptionFloat64Type)
            case 12 => Some(OptionBoolType)
            case 13 => Some(StringMapType)
            case 14 => Some(Int64MapType)
            case 15 => Some(Float64MapType)
            case 16 => Some(BoolMapType)
            case _ => None<ProtocolFieldType>
        }
    }

    /** 对应 MessageFieldWriter/Reader 的方法后缀（writeString / readString 等） */
    public func codecSuffix(): String {
        match (this) {
            case StringType => "String"
            case Int64Type => "Int64"
            case Float64Type => "Float64"
            case BoolType => "Bool"
            case StringsType => "Strings"
            case Int64sType => "Int64s"
            case Float64sType => "Float64s"
            case BoolsType => "Bools"
            case OptionStringType => "OptionString"
            case OptionInt64Type => "OptionInt64"
            case OptionFloat64Type => "OptionFloat64"
            case OptionBoolType => "OptionBool"
            case StringMapType => "StringMap"
            case Int64MapType => "Int64Map"
            case Float64MapType => "Float64Map"
            case BoolMapType => "BoolMap"
        }
    }

    public func toString(): String {
        match (this) {
            case StringType => "String"
            case Int64Type => "Int64"
            case Float64Type => "Float64"
            case BoolType => "Bool"
            case StringsType => "Array<String>"
            case Int64sType => "Array<Int64>"
            case Float64sType => "Array<Float64>"
            case BoolsType => "Array<Bool>"
            case OptionStringType => "Option<String>"
            case OptionInt64Type => "Option<Int64>"
            case OptionFloat64Type => "Option<Float64>"
            case OptionBoolType => "Option<Bool>"
            case StringMapType => "HashMap<String, String>"
            case Int64MapType => "HashMap<String, Int64>"
            case Float64MapType => "HashMap<String, Float64>"
            case BoolMapType => "HashMap<String, Bool>"
        }
    }

    public operator func ==(other: ProtocolFieldType): Bool {
        tag() == other.tag()
    }

    public operator func !=(other: ProtocolFieldType): Bool {
        !(this == other)
    }
}

/** 一个字段的声明 */
public class ProtocolFieldSpec <: ToString {
    public let fieldId: Int64
    public let name: String
    public let fieldType: ProtocolFieldType
    /** 可选字段在线上可以缺省；缺省时按类型默认值解码。必需字段缺省则拒绝 */
    public let optional: Bool

    public init(fieldId: Int64, name: String, fieldType: ProtocolFieldType, optional!: Bool = false) {
        if (fieldId <= 0) {
            throw IllegalArgumentException("字段编号必须为正: ${fieldId}")
        }
        if (name.isEmpty()) {
            throw IllegalArgumentException("字段名不能为空")
        }
        this.fieldId = fieldId
        this.name = name
        this.fieldType = fieldType
        this.optional = optional
    }

    public func toString(): String {
        "${fieldId}:${name}:${fieldType.toString()}:${if (optional) { "optional" } else { "required" }}"
    }
}

/** 一个类型（消息/命令）的声明 */
public class ProtocolTypeSpec <: ToString {
    public let typeId: Int64
    public let name: String
    public let fields: Array<ProtocolFieldSpec>

    public init(typeId: Int64, name: String, fields: Array<ProtocolFieldSpec>) {
        if (typeId <= 0) {
            throw IllegalArgumentException("类型编号必须为正: ${typeId}")
        }
        if (name.isEmpty()) {
            throw IllegalArgumentException("类型名不能为空")
        }
        let seenIds = HashSet<Int64>()
        let seenNames = HashSet<String>()
        for (f in fields) {
            if (seenIds.contains(f.fieldId)) {
                throw IllegalArgumentException("类型 ${name} 的字段编号 ${f.fieldId} 重复")
            }
            if (seenNames.contains(f.name)) {
                throw IllegalArgumentException("类型 ${name} 的字段名 ${f.name} 重复")
            }
            seenIds.add(f.fieldId)
            seenNames.add(f.name)
        }
        this.typeId = typeId
        this.name = name
        this.fields = fields
    }

    public func field(fieldId: Int64): Option<ProtocolFieldSpec> {
        for (f in fields) {
            if (f.fieldId == fieldId) {
                return Some(f)
            }
        }
        None<ProtocolFieldSpec>
    }

    public func toString(): String {
        "type ${typeId} ${name}(${fields.size} 字段)"
    }
}

/**
 * 协议清单：协议 id、schema 版本与全部类型/字段声明。
 *
 * `digest()` 返回清单的规范摘要（类型与字段都按键排序后编码，与声明顺序无关）：
 *   - 同一份清单在不同进程/不同顺序构造出的摘要一致，可作为 schemaDigest 协商；
 *   - schema 差异比较用摘要快速判断"是否完全相同"。
 */
public class ProtocolManifest <: ToString {
    public let id: String
    public let schemaVersion: Int64
    public let types: Array<ProtocolTypeSpec>

    public init(id: String, schemaVersion: Int64, types: Array<ProtocolTypeSpec>) {
        if (id.isEmpty()) {
            throw IllegalArgumentException("协议 id 不能为空")
        }
        if (schemaVersion <= 0) {
            throw IllegalArgumentException("schema 版本必须为正: ${schemaVersion}")
        }
        if (types.isEmpty()) {
            throw IllegalArgumentException("协议 ${id} 的类型清单不能为空")
        }
        let seenIds = HashSet<Int64>()
        let seenNames = HashSet<String>()
        for (t in types) {
            if (seenIds.contains(t.typeId)) {
                throw IllegalArgumentException("协议 ${id} 的类型编号 ${t.typeId} 重复")
            }
            if (seenNames.contains(t.name)) {
                throw IllegalArgumentException("协议 ${id} 的类型名 ${t.name} 重复")
            }
            seenIds.add(t.typeId)
            seenNames.add(t.name)
        }
        this.id = id
        this.schemaVersion = schemaVersion
        this.types = types
    }

    public func typeByTypeId(typeId: Int64): Option<ProtocolTypeSpec> {
        for (t in types) {
            if (t.typeId == typeId) {
                return Some(t)
            }
        }
        None<ProtocolTypeSpec>
    }

    public func typeByName(name: String): Option<ProtocolTypeSpec> {
        for (t in types) {
            if (t.name == name) {
                return Some(t)
            }
        }
        None<ProtocolTypeSpec>
    }

    public func typeIdOf(name: String): Option<Int64> {
        match (typeByName(name)) {
            case Some(t) => Some(t.typeId)
            case None => None<Int64>
        }
    }

    /** 规范编码（类型与字段排序后按带长度前缀的文本编码，避免分隔符歧义） */
    public func canonicalBytes(): Array<UInt8> {
        let text = StringBuilder()
        text.append("CActorProtocolManifest/v1\n")
        appendToken(text, id)
        text.append("|${schemaVersion}\n")
        let sortedTypes = ArrayList<ProtocolTypeSpec>()
        for (t in types) {
            sortedTypes.add(t)
        }
        // 简单插入排序：类型数量少，避免依赖 std.sort 的比较器签名差异
        let typeArr = sortedTypes.toArray()
        for (i in 1..typeArr.size) {
            let cur = typeArr[i]
            var j = i - 1
            while (j >= 0 && typeArr[j].typeId > cur.typeId) {
                typeArr[j + 1] = typeArr[j]
                j--
            }
            typeArr[j + 1] = cur
        }
        for (t in typeArr) {
            text.append("T|${t.typeId}|")
            appendToken(text, t.name)
            text.append("|${t.fields.size}\n")
            let sortedFields = ArrayList<ProtocolFieldSpec>()
            for (f in t.fields) {
                sortedFields.add(f)
            }
            let fieldArr = sortedFields.toArray()
            for (i in 1..fieldArr.size) {
                let cur = fieldArr[i]
                var j = i - 1
                while (j >= 0 && fieldArr[j].fieldId > cur.fieldId) {
                    fieldArr[j + 1] = fieldArr[j]
                    j--
                }
                fieldArr[j + 1] = cur
            }
            for (f in fieldArr) {
                text.append("F|${f.fieldId}|${if (f.optional) { 1 } else { 0 }}|${f.fieldType.tag()}|")
                appendToken(text, f.name)
                text.append("\n")
            }
        }
        text.toString().toArray()
    }

    private func appendToken(sb: StringBuilder, value: String): Unit {
        // 长度前缀：字段/协议名里出现任何分隔符都不会产生两种编码
        sb.append("${value.size}:${value}")
    }

    /** schema 摘要（sha256 十六进制） */
    public func digest(): String {
        toHex(sha256(canonicalBytes()))
    }

    public func toString(): String {
        "ProtocolManifest(${id} v${schemaVersion} types=${types.size})"
    }
}
