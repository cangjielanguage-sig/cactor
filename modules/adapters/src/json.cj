/*
 * CActor Adapters - 最小严格 JSON 编解码（MCP 客户端与 A2A 映射用，不引入 stdx）
 *
 * 只支持 JSON 数据模型（null/bool/int/string/array/object），对象保留键顺序、拒绝重复键；
 * 解析严格：非法转义、尾随字符、嵌套过深、非法数字都抛 JsonFormatException，不静默忽略。
 */
package cactor_adapters

import std.collection.*

/** JSON 解析/格式错误 */
public class JsonFormatException <: Exception {
    public init(message: String) {
        super(message)
    }
}

/** JSON 值（不可变展示用） */
public enum JsonNode <: ToString {
    | JNull
    | JBool(Bool)
    | JInt(Int64)
    | JStr(String)
    | JArr(Array<JsonNode>)
    | JObj(Array<(String, JsonNode)>)

    public func get(key: String): Option<JsonNode> {
        match (this) {
            case JObj(entries) =>
                for ((k, v) in entries) {
                    if (k == key) {
                        return Some(v)
                    }
                }
                None<JsonNode>
            case _ => None<JsonNode>
        }
    }

    public func asString(): Option<String> {
        match (this) {
            case JStr(s) => Some(s)
            case _ => None<String>
        }
    }

    public func asInt(): Option<Int64> {
        match (this) {
            case JInt(n) => Some(n)
            case _ => None<Int64>
        }
    }

    public func asBool(): Option<Bool> {
        match (this) {
            case JBool(b) => Some(b)
            case _ => None<Bool>
        }
    }

    public func asArray(): Option<Array<JsonNode>> {
        match (this) {
            case JArr(items) => Some(items)
            case _ => None<Array<JsonNode>>
        }
    }

    public func encode(): String {
        match (this) {
            case JNull => "null"
            case JBool(b) => if (b) { "true" } else { "false" }
            case JInt(n) => n.toString()
            case JStr(s) => encodeJsonString(s)
            case JArr(items) =>
                let sb = StringBuilder()
                sb.append("[")
                var first = true
                for (item in items) {
                    if (!first) {
                        sb.append(",")
                    }
                    first = false
                    sb.append(item.encode())
                }
                sb.append("]")
                sb.toString()
            case JObj(entries) =>
                let sb = StringBuilder()
                sb.append("{")
                var first = true
                for ((k, v) in entries) {
                    if (!first) {
                        sb.append(",")
                    }
                    first = false
                    sb.append(encodeJsonString(k))
                    sb.append(":")
                    sb.append(v.encode())
                }
                sb.append("}")
                sb.toString()
        }
    }

    public func toString(): String {
        encode()
    }

    /** 严格解析；失败抛 JsonFormatException */
    public static func parse(text: String): JsonNode {
        let parser = JsonParser(text)
        let v = parser.parseValue(0)
        parser.skipSpace()
        if (!parser.atEnd()) {
            throw JsonFormatException("JSON 尾部有多余内容（位置 ${parser.pos()}）")
        }
        v
    }
}


/** 取字段，缺失返回 JNull（用于统一缺省处理） */
public func jget(node: JsonNode, key: String): JsonNode {
    match (node.get(key)) {
        case Some(v) => v
        case None => JsonNode.JNull
    }
}

/** 取字符串字段，缺失或类型不符返回默认值 */
public func jstr(node: JsonNode, key: String, fallback!: String = ""): String {
    match (jget(node, key).asString()) {
        case Some(s) => s
        case None => fallback
    }
}

/** 是否为 JSON 对象 */
public func jisObject(node: JsonNode): Bool {
    match (node) {
        case JObj(_) => true
        case _ => false
    }
}

func encodeJsonString(s: String): String {
    // 按 UTF-8 字节输出：只转义引号、反斜杠与控制字符，其它字节原样保留（非 ASCII 原样 UTF-8，
    // 不能对单字节调用 Rune.toString()，否则每个字节会被再次 UTF-8 编码导致乱码）
    let out = ArrayList<UInt8>()
    out.add(34u8)
    for (b in s.toArray()) {
        match (b) {
            case 34u8 =>
                out.add(92u8)
                out.add(34u8)
            case 92u8 =>
                out.add(92u8)
                out.add(92u8)
            case 10u8 =>
                out.add(92u8)
                out.add(110u8)
            case 13u8 =>
                out.add(92u8)
                out.add(114u8)
            case 9u8 =>
                out.add(92u8)
                out.add(116u8)
            case 8u8 =>
                out.add(92u8)
                out.add(98u8)
            case 12u8 =>
                out.add(92u8)
                out.add(102u8)
            case _ =>
                if (b < 32u8) {
                    let hex = "0123456789abcdef"
                    out.add(92u8)
                    out.add(117u8)
                    out.add(48u8)
                    out.add(48u8)
                    out.add(UInt8(hex[Int64(b >> 4)]))
                    out.add(UInt8(hex[Int64(b & 0x0F)]))
                } else {
                    out.add(b)
                }
        }
    }
    out.add(34u8)
    String.fromUtf8(out.toArray())
}

class JsonParser {
    private let bytes: Array<UInt8>
    private var offset: Int64 = 0

    init(text: String) {
        this.bytes = text.toArray()
    }

    func atEnd(): Bool {
        offset >= bytes.size
    }

    func pos(): Int64 {
        offset
    }

    func skipSpace(): Unit {
        while (offset < bytes.size) {
            let b = bytes[offset]
            if (b == 32u8 || b == 10u8 || b == 13u8 || b == 9u8) {
                offset++
            } else {
                break
            }
        }
    }

    private func expect(c: UInt8, what: String): Unit {
        if (offset >= bytes.size || bytes[offset] != c) {
            throw JsonFormatException("JSON 期望 ${what}（位置 ${offset}）")
        }
        offset++
    }

    func parseValue(depth: Int64): JsonNode {
        if (depth > 64) {
            throw JsonFormatException("JSON 嵌套过深")
        }
        skipSpace()
        if (atEnd()) {
            throw JsonFormatException("JSON 意外结束")
        }
        let b = bytes[offset]
        match (b) {
            case 123u8 => parseObject(depth)
            case 91u8 => parseArray(depth)
            case 34u8 => JStr(parseString())
            case 116u8 => parseLiteral("true", JBool(true))
            case 102u8 => parseLiteral("false", JBool(false))
            case 110u8 => parseLiteral("null", JNull)
            case _ =>
                if (b == 45u8 || (b >= 48u8 && b <= 57u8)) {
                    parseInt()
                } else {
                    throw JsonFormatException("JSON 意外字符（位置 ${offset}）")
                }
        }
    }

    private func parseLiteral(text: String, value: JsonNode): JsonNode {
        let arr = text.toArray()
        if (offset + arr.size > bytes.size) {
            throw JsonFormatException("JSON 字面量不完整（位置 ${offset}）")
        }
        for (i in 0..arr.size) {
            if (bytes[offset + i] != arr[i]) {
                throw JsonFormatException("JSON 字面量非法（位置 ${offset}）")
            }
        }
        offset += arr.size
        value
    }

    private func parseInt(): JsonNode {
        let start = offset
        if (bytes[offset] == 45u8) {
            offset++
        }
        if (offset >= bytes.size || bytes[offset] < 48u8 || bytes[offset] > 57u8) {
            throw JsonFormatException("JSON 数字非法（位置 ${start}）")
        }
        if (bytes[offset] == 48u8 && offset + 1 < bytes.size && bytes[offset + 1] >= 48u8 &&
            bytes[offset + 1] <= 57u8) {
            throw JsonFormatException("JSON 数字不允许前导零（位置 ${start}）")
        }
        var value: Int64 = 0
        while (offset < bytes.size && bytes[offset] >= 48u8 && bytes[offset] <= 57u8) {
            let digit = Int64(bytes[offset] - 48u8)
            if (value > (Int64.Max - digit) / 10) {
                throw JsonFormatException("JSON 整数超出 Int64 范围（位置 ${start}）")
            }
            value = value * 10 + digit
            offset++
        }
        if (offset < bytes.size) {
            let next = bytes[offset]
            if (next == 46u8 || next == 101u8 || next == 69u8) {
                throw JsonFormatException("JSON 只支持整数（位置 ${start}）")
            }
        }
        JInt(if (bytes[start] == 45u8) { -value } else { value })
    }

    private func parseString(): String {
        expect(34u8, "\"")
        let out = ArrayList<UInt8>()
        while (true) {
            if (atEnd()) {
                throw JsonFormatException("JSON 字符串未闭合")
            }
            let b = bytes[offset]
            offset++
            if (b == 34u8) {
                break
            }
            if (b == 92u8) {
                if (atEnd()) {
                    throw JsonFormatException("JSON 转义不完整")
                }
                let e = bytes[offset]
                offset++
                match (e) {
                    case 34u8 => out.add(34u8)
                    case 92u8 => out.add(92u8)
                    case 47u8 => out.add(47u8)
                    case 110u8 => out.add(10u8)
                    case 114u8 => out.add(13u8)
                    case 116u8 => out.add(9u8)
                    case 98u8 => out.add(8u8)
                    case 102u8 => out.add(12u8)
                    case 117u8 => appendUnicodeEscape(out)
                    case _ => throw JsonFormatException("JSON 非法转义（位置 ${offset - 1}）")
                }
            } else if (b < 32u8) {
                throw JsonFormatException("JSON 字符串含未转义控制字符（位置 ${offset - 1}）")
            } else {
                out.add(b)
            }
        }
        try {
            String.fromUtf8(out.toArray())
        } catch (_: Exception) {
            throw JsonFormatException("JSON 字符串不是合法 UTF-8")
        }
    }

    private func appendUnicodeEscape(out: ArrayList<UInt8>): Unit {
        if (offset + 4 > bytes.size) {
            throw JsonFormatException("JSON \\u 转义不完整")
        }
        var code: Int64 = 0
        for (_ in 0..4) {
            let c = bytes[offset]
            offset++
            let d = if (c >= 48u8 && c <= 57u8) {
                Int64(c - 48u8)
            } else if (c >= 65u8 && c <= 70u8) {
                Int64(c - 55u8)
            } else if (c >= 97u8 && c <= 102u8) {
                Int64(c - 87u8)
            } else {
                throw JsonFormatException("JSON \\u 转义含非法十六进制")
            }
            code = code * 16 + d
        }
        let encoded = try {
            Rune(UInt32(code)).toString().toArray()
        } catch (_: Exception) {
            throw JsonFormatException("JSON \\u 转义码点非法")
        }
        out.add(all: encoded)
    }

    private func parseArray(depth: Int64): JsonNode {
        expect(91u8, "[")
        let items = ArrayList<JsonNode>()
        skipSpace()
        if (!atEnd() && bytes[offset] == 93u8) {
            offset++
            return JArr(items.toArray())
        }
        while (true) {
            items.add(parseValue(depth + 1))
            skipSpace()
            if (atEnd()) {
                throw JsonFormatException("JSON 数组未闭合")
            }
            let b = bytes[offset]
            if (b == 44u8) {
                offset++
                continue
            }
            if (b == 93u8) {
                offset++
                break
            }
            throw JsonFormatException("JSON 数组期望 ',' 或 ']'（位置 ${offset}）")
        }
        JArr(items.toArray())
    }

    private func parseObject(depth: Int64): JsonNode {
        expect(123u8, "{")
        let entries = ArrayList<(String, JsonNode)>()
        let seen = HashSet<String>()
        skipSpace()
        if (!atEnd() && bytes[offset] == 125u8) {
            offset++
            return JObj(entries.toArray())
        }
        while (true) {
            skipSpace()
            if (atEnd() || bytes[offset] != 34u8) {
                throw JsonFormatException("JSON 对象键必须是字符串（位置 ${offset}）")
            }
            let key = parseString()
            if (seen.contains(key)) {
                throw JsonFormatException("JSON 对象键重复: ${key}")
            }
            seen.add(key)
            skipSpace()
            expect(58u8, ":")
            let value = parseValue(depth + 1)
            entries.add((key, value))
            skipSpace()
            if (atEnd()) {
                throw JsonFormatException("JSON 对象未闭合")
            }
            let b = bytes[offset]
            if (b == 44u8) {
                offset++
                continue
            }
            if (b == 125u8) {
                offset++
                break
            }
            throw JsonFormatException("JSON 对象期望 ',' 或 '}'（位置 ${offset}）")
        }
        JObj(entries.toArray())
    }
}
