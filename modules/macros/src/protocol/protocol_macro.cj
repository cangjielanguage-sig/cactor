/*
 * Copyright (c) 2024. All rights reserved.
 * CActor - @Protocol 宏（W13，计划 §9）
 *
 * 用法（属性宏）：
 *
 *   @Protocol[id = "orders", version = 1, typeIds = [Submit = 1, Cancel = 2]]
 *   public enum OrderCmd {
 *       | Submit(orderId: String, amount: Int64)
 *       | Cancel(reason: String)
 *   }
 *
 * 生成内容：
 *   1. `OrderCmdProtocolCodec <: ProtocolCodec`：manifest / encode / decode / decodeWithStats，
 *      以及 `static func register()` 向 `ProtocolCodecRegistry` 登记；
 *   2. `extend OrderCmd <: ProtocolMessage`：protocolId / protocolSchemaVersion / protocolTypeId /
 *      messageType；
 *   3. 顶层清单构造函数 `func buildOrderCmdProtocolManifest(): ProtocolManifest`（确定性、只读）。
 *
 * 稳定编号规则（计划 §9）：
 *   - 每个枚举构造器的类型编号必须由 `typeIds = [名字 = 编号, ...]` **显式分配**，
 *     不得依赖声明顺序；构造器清单缺项/多项/重复编号都在编译期报错；
 *   - 字段编号按构造器参数位置从 1 开始显式写入清单；
 *   - 字段类型必须是协议支持的 16 种类型之一（String/Int64/Float64/Bool、Array<T>、
 *     Option<T>、HashMap<String, T>），不支持的类型编译期报错并定位到该构造器参数；
 *   - 枚举不能手写 messageType / protocolId / protocolSchemaVersion / protocolTypeId（宏会生成）。
 *
 * 说明：本宏只检查语法树里可靠可得的信息（字段类型名、构造器名、显式编号），
 * 不做跨包类型解析。
 */
macro package cactor_macros.protocol

import std.ast.*
import std.collection.*
import std.convert.*
import cactor_macros.common.*

public macro Protocol(attr: Tokens, input: Tokens): Tokens {
    let decl = parseDecl(input)
    let enumDecl = match (decl) {
        case e: EnumDecl => e
        case _ => throw ASTException("@Protocol 只能用于 enum（类型协议就是一个 enum）")
    }
    let enumName = enumDecl.identifier.value
    let spec = parseProtocolAttr(attr, enumName)
    let enumId = enumDecl.identifier
    let ctors = enumDecl.constructors
    let ctorParams = ArrayList<Array<ProtocolParam>>()
    for (c in ctors) {
        ctorParams.add(parseConstructorParams(c))
    }

    for (d in enumDecl.decls) {
        match (d) {
            case f: FuncDecl =>
                let n = f.identifier.value
                if (n == "messageType" || n == "protocolId" || n == "protocolSchemaVersion" ||
                    n == "protocolTypeId") {
                    throw ASTException("@Protocol: ${enumName} 不能手写 ${n}，宏会生成")
                }
            case _ => ()
        }
    }
    if (ctors.isEmpty()) {
        throw ASTException("@Protocol: ${enumName} 没有任何枚举构造器")
    }

    // 构造器与显式类型编号逐一核对：不得缺项、多项或重复
    let seenCtorNames = ArrayList<String>()
    for (c in ctors) {
        let name = c.identifier.value
        seenCtorNames.add(name)
        if (spec.idOf(name).isNone()) {
            throw ASTException(
                "@Protocol: ${enumName} 的构造器 ${name} 没有显式类型编号（在 typeIds = [${name} = <编号>] 中分配）")
        }
    }
    for ((k, _) in spec.typeIds) {
        if (!seenCtorNames.contains(k)) {
            throw ASTException("@Protocol: ${enumName} 的 typeIds 列出了不存在的构造器 ${k}")
        }
    }

    // 预生成每个构造器的编码/解码/清单片段
    var typeSpecsTokens = quote()
    var encodeArms = quote()
    var decodeArms = quote()
    var typeIdArms = quote()
    var messageTypeArms = quote()
    var firstTypeSpec = true

    for (ci in 0..ctors.size) {
        let c = ctors[ci]
        let params = ctorParams[ci]
        let ctorName = c.identifier.value
        let typeId = spec.idOf(ctorName).getOrThrow()
        let typeIdTok = Token(TokenKind.INTEGER_LITERAL, "${typeId}")
        let ctorNameTok = Token(TokenKind.IDENTIFIER, ctorName)

        var fieldSpecs = quote()
        var writerLines = quote()
        var decodeArgs = quote()
        var patternBindings = ArrayList<String>()
        var firstField = true
        var fieldIndex: Int64 = 0
        for (p in params) {
            fieldIndex++
            let pname = p.name
            let ptypeText = p.typeText
            let fieldType = protocolFieldTypeOf(ptypeText)
            let ftName = match (fieldType) {
                case Some(n) => n
                case None =>
                    throw ASTException("@Protocol: ${enumName}.${ctorName} 的参数 ${pname} 的类型 ${ptypeText} 不支持（支持 String/Int64/Float64/Bool、Array<T>、Option<T>、HashMap<String, T>）")
            }
            let fidTok = Token(TokenKind.INTEGER_LITERAL, "${fieldIndex}")
            let pnameStrTok = Token(TokenKind.STRING_LITERAL, "${pname}")
            let ftTok = Token(TokenKind.IDENTIFIER, "ProtocolFieldType") + Token(TokenKind.DOT, ".") +
                Token(TokenKind.IDENTIFIER, ftName)
            let specExpr = quote(ProtocolFieldSpec($fidTok, $pnameStrTok, $ftTok))
            if (firstField) {
                fieldSpecs = specExpr
                firstField = false
            } else {
                fieldSpecs = quote($fieldSpecs, $specExpr)
            }
            let binding = "__f${fieldIndex}"
            patternBindings.add(binding)
            let bindingTok = Token(TokenKind.IDENTIFIER, binding)
            let writerTok = Token(TokenKind.IDENTIFIER, "write${ftNameToSuffix(ftName)}")
            writerLines = quote($writerLines
                w.$writerTok($fidTok, $bindingTok)
            )
            let readerTok = Token(TokenKind.IDENTIFIER, "read${ftNameToSuffix(ftName)}")
            let readExpr = quote(f.$readerTok($fidTok))
            if (fieldIndex == 1) {
                decodeArgs = readExpr
            } else {
                decodeArgs = quote($decodeArgs, $readExpr)
            }
        }
        let fieldsArray = if (params.size == 0) {
            quote(Array<ProtocolFieldSpec>())
        } else {
            quote([$fieldSpecs])
        }
        let nameTok = Token(TokenKind.STRING_LITERAL, "${ctorName}")
        let typeSpecExpr = quote(ProtocolTypeSpec($typeIdTok, $nameTok, $fieldsArray))
        if (firstTypeSpec) {
            typeSpecsTokens = typeSpecExpr
            firstTypeSpec = false
        } else {
            typeSpecsTokens = quote($typeSpecsTokens, $typeSpecExpr)
        }

        // 编码分支
        let pat = buildPattern(ctorName, patternBindings)
        encodeArms = quote($encodeArms
            case $pat =>
                let w = ProtocolFieldWriter(m, $typeIdTok)
                $writerLines
                w.finish()
        )
        // protocolTypeId / messageType 分支
        let patType = buildPatternWithUnderscores(ctorName, params.size)
        typeIdArms = quote($typeIdArms
            case $patType => $typeIdTok
        )
        let mtTok = Token(TokenKind.STRING_LITERAL, "${spec.id}.${ctorName}")
        messageTypeArms = quote($messageTypeArms
            case $patType => $mtTok
        )
        // 解码分支
        let ctorExpr = buildDecodeCtorCall(enumId, ctorName, decodeArgs, params.size)
        decodeArms = quote($decodeArms
            case $typeIdTok =>
                let f = d.fields()
                $ctorExpr
        )
    }

    let idStrTok = Token(TokenKind.STRING_LITERAL, "${spec.id}")
    let versionTok = Token(TokenKind.INTEGER_LITERAL, "${spec.version}")
    let manifestFnId = Token(TokenKind.IDENTIFIER, "build${enumName}ProtocolManifest")
    let typeSpecsArray = quote([$typeSpecsTokens])
    let manifestFn2 = quote(
        public func $manifestFnId(): ProtocolManifest {
            ProtocolManifest($idStrTok, $versionTok, $typeSpecsArray)
        }
    )
    let extendDecl = quote(
        extend $enumId <: ProtocolMessage {
            public func protocolId(): String {
                $idStrTok
            }

            public func protocolSchemaVersion(): Int64 {
                $versionTok
            }

            public func protocolTypeId(): Int64 {
                match (this) {
                    $typeIdArms
                }
            }

            public func messageType(): String {
                match (this) {
                    $messageTypeArms
                }
            }
        }
    )
    let codecId = Token(TokenKind.IDENTIFIER, "${enumName}ProtocolCodec")
    let enumNameTok = Token(TokenKind.STRING_LITERAL, "${enumName}")
    let codecClass = quote(
        public class $codecId <: ProtocolCodec {
            public init() {}

            public func manifest(): ProtocolManifest {
                $manifestFnId()
            }

            public func encode(message: Message): Array<UInt8> {
                let m = manifest()
                match (message as $enumId) {
                    case Some(e) =>
                        match (e) {
                            $encodeArms
                        }
                    case None => throw ProtocolException(message.messageType() + " 不是 " + $enumNameTok)
                }
            }

            public func decode(payload: Array<UInt8>): Message {
                decodeWithStats(payload).message
            }

            public func decodeWithStats(payload: Array<UInt8>): ProtocolDecoded {
                let d = ProtocolDecoder(payload, manifest())
                let __msg: $enumId = match (d.typeId()) {
                    $decodeArms
                    case _ => throw ProtocolException("协议 " + $idStrTok + " 没有类型编号 " + d.typeId().toString())
                }
                d.decoded(__msg)
            }

            public static func register(): Unit {
                ProtocolCodecRegistry.register($codecId())
            }
        }
    )
    let _ = manifestFnId
    quote(
        $(enumDecl.toTokens())
        $extendDecl
        $manifestFn2
        $codecClass
    )
}

/** 字段类型枚举名（StringType 等）→ 编解码方法后缀（String 等，去掉 Type） */
func ftNameToSuffix(ftName: String): String {
    match (ftName) {
        case "StringType" => "String"
        case "Int64Type" => "Int64"
        case "Float64Type" => "Float64"
        case "BoolType" => "Bool"
        case "StringsType" => "Strings"
        case "Int64sType" => "Int64s"
        case "Float64sType" => "Float64s"
        case "BoolsType" => "Bools"
        case "OptionStringType" => "OptionString"
        case "OptionInt64Type" => "OptionInt64"
        case "OptionFloat64Type" => "OptionFloat64"
        case "OptionBoolType" => "OptionBool"
        case "StringMapType" => "StringMap"
        case "Int64MapType" => "Int64Map"
        case "Float64MapType" => "Float64Map"
        case "BoolMapType" => "BoolMap"
        case _ => ""
    }
}

/** 解析后的 @Protocol 属性 */
class ProtocolSpec {
    var id: String = ""
    var version: Int64 = 0
    let typeIds: ArrayList<(String, Int64)> = ArrayList<(String, Int64)>()

    func idOf(name: String): Option<Int64> {
        for ((k, v) in typeIds) {
            if (k == name) {
                return Some(v)
            }
        }
        None<Int64>
    }
}

/** 字段类型映射（语法树里的类型名 → ProtocolFieldType 构造器名） */
func protocolFieldTypeOf(typeText: String): Option<String> {
    match (typeText) {
        case "String" => Some("StringType")
        case "Int64" => Some("Int64Type")
        case "Float64" => Some("Float64Type")
        case "Bool" => Some("BoolType")
        case "Array<String>" => Some("StringsType")
        case "Array<Int64>" => Some("Int64sType")
        case "Array<Float64>" => Some("Float64sType")
        case "Array<Bool>" => Some("BoolsType")
        case "Option<String>" => Some("OptionStringType")
        case "Option<Int64>" => Some("OptionInt64Type")
        case "Option<Float64>" => Some("OptionFloat64Type")
        case "Option<Bool>" => Some("OptionBoolType")
        case "HashMap<String,String>" => Some("StringMapType")
        case "HashMap<String,Int64>" => Some("Int64MapType")
        case "HashMap<String,Float64>" => Some("Float64MapType")
        case "HashMap<String,Bool>" => Some("BoolMapType")
        case _ => None<String>
    }
}

func parseProtocolAttr(attr: Tokens, enumName: String): ProtocolSpec {
    let spec = ProtocolSpec()
    let tokens = stripNewlines(attr)
    var i: Int64 = 0
    var hasId = false
    var hasVersion = false
    var hasTypeIds = false
    while (i < tokens.size) {
        while (i < tokens.size && tokens[i].kind == TokenKind.COMMA) {
            i++
        }
        if (i >= tokens.size) {
            break
        }
        let key = tokens[i]
        if (key.kind != TokenKind.IDENTIFIER) {
            throw ASTException("@Protocol: ${enumName} 的属性格式错误，期望键名（id / version / typeIds）")
        }
        let keyName = key.value
        if (keyName != "id" && keyName != "version" && keyName != "typeIds") {
            throw ASTException(
                "@Protocol: ${enumName} 不认识属性 ${keyName}（可用：id = \"...\"、version = 1、typeIds = [名字 = 编号, ...]）")
        }
        i++
        if (i >= tokens.size || tokens[i].kind != TokenKind.ASSIGN) {
            throw ASTException("@Protocol: ${enumName} 的属性 ${keyName} 后面需要 '='")
        }
        i++
        if (i >= tokens.size) {
            throw ASTException("@Protocol: ${enumName} 的属性 ${keyName} 缺少取值")
        }
        if (keyName == "id") {
            if (hasId) {
                throw ASTException("@Protocol: ${enumName} 的属性 id 重复出现")
            }
            hasId = true
            if (tokens[i].kind != TokenKind.STRING_LITERAL) {
                throw ASTException("@Protocol: ${enumName} 的 id 需要字符串字面量")
            }
            var v = tokens[i].value
            if (v.size >= 2 && v.startsWith("\"") && v.endsWith("\"")) {
                v = v[1..v.size - 1]
            }
            if (v.isEmpty()) {
                throw ASTException("@Protocol: ${enumName} 的 id 不能为空")
            }
            spec.id = v
            i++
        } else if (keyName == "version") {
            if (hasVersion) {
                throw ASTException("@Protocol: ${enumName} 的属性 version 重复出现")
            }
            hasVersion = true
            if (tokens[i].kind != TokenKind.INTEGER_LITERAL) {
                throw ASTException("@Protocol: ${enumName} 的 version 需要正整数")
            }
            let parsed = Int64.tryParse(tokens[i].value)
            match (parsed) {
                case Some(n) where n > 0 => spec.version = n
                case _ => throw ASTException("@Protocol: ${enumName} 的 version 需要正整数，实际 ${tokens[i].value}")
            }
            i++
        } else {
            if (hasTypeIds) {
                throw ASTException("@Protocol: ${enumName} 的属性 typeIds 重复出现")
            }
            hasTypeIds = true
            if (tokens[i].kind != TokenKind.LSQUARE) {
                throw ASTException("@Protocol: ${enumName} 的 typeIds 需要写成 [名字 = 编号, ...]")
            }
            i++
            while (i < tokens.size && tokens[i].kind != TokenKind.RSQUARE) {
                if (tokens[i].kind != TokenKind.IDENTIFIER) {
                    throw ASTException("@Protocol: ${enumName} 的 typeIds 每项必须是 构造器名 = 正整数")
                }
                let ctorName = tokens[i].value
                i++
                if (i >= tokens.size || tokens[i].kind != TokenKind.ASSIGN) {
                    throw ASTException("@Protocol: ${enumName} 的 typeIds 项 ${ctorName} 后面需要 '='")
                }
                i++
                if (i >= tokens.size || tokens[i].kind != TokenKind.INTEGER_LITERAL) {
                    throw ASTException("@Protocol: ${enumName} 的 typeIds 项 ${ctorName} 需要正整数编号")
                }
                let num = match (Int64.tryParse(tokens[i].value)) {
                    case Some(n) => n
                    case None => throw ASTException("@Protocol: ${enumName} 的 typeIds 项 ${ctorName} 编号不是整数")
                }
                if (num <= 0) {
                    throw ASTException("@Protocol: ${enumName} 的 typeIds 项 ${ctorName} 编号必须为正，实际 ${num}")
                }
                i++
                for ((k, _) in spec.typeIds) {
                    if (k == ctorName) {
                        throw ASTException("@Protocol: ${enumName} 的 typeIds 里 ${ctorName} 重复列出")
                    }
                }
                for ((k, v) in spec.typeIds) {
                    if (v == num) {
                        throw ASTException(
                            "@Protocol: ${enumName} 的 typeIds 里编号 ${num} 被 ${k} 与 ${ctorName} 重复使用")
                    }
                }
                spec.typeIds.add((ctorName, num))
                if (i < tokens.size && tokens[i].kind == TokenKind.COMMA) {
                    i++
                }
            }
            if (i >= tokens.size) {
                throw ASTException("@Protocol: ${enumName} 的 typeIds 缺少右方括号 ']'")
            }
            i++
        }
    }
    if (!hasId) {
        throw ASTException("@Protocol: ${enumName} 必须给出 id = \"协议名\"")
    }
    if (!hasVersion) {
        throw ASTException("@Protocol: ${enumName} 必须给出 version = 1")
    }
    if (!hasTypeIds) {
        throw ASTException("@Protocol: ${enumName} 必须给出 typeIds = [构造器 = 编号, ...]（稳定编号显式分配）")
    }
    spec
}


/** 枚举构造器参数（从 toTokens 文本解析：名字 + 类型文本） */
class ProtocolParam {
    let name: String
    let typeText: String
    init(name: String, typeText: String) {
        this.name = name
        this.typeText = typeText
    }
}

/**
 * 解析枚举构造器的参数列表。
 *
 * 仓颉枚举构造器采用位置参数（`| Submit(String, Int64)`），std.ast 的 Constructor 不公开
 * 参数类型列表，这里从构造器 token 流里读并做类型文本归一化；字段名按位置固定为
 * `field1`、`field2`……（清单与生成代码共用同一套名字）。
 */
func parseConstructorParams(c: Constructor): Array<ProtocolParam> {
    let toks = c.toTokens()
    let flat = ArrayList<Token>()
    for (t in toks) {
        if (t.kind != TokenKind.NL) {
            flat.add(t)
        }
    }
    let out = ArrayList<ProtocolParam>()
    var start = -1
    for (i in 0..flat.size) {
        if (flat[i].kind == TokenKind.LPAREN) {
            start = i
            break
        }
    }
    if (start < 0) {
        return out.toArray()
    }
    var i = start + 1
    var index: Int64 = 0
    var typeToks = ArrayList<Token>()
    var depth: Int64 = 0
    while (i < flat.size) {
        let text = flat[i].value
        if (depth == 0 && (text == ")")) {
            if (!typeToks.isEmpty()) {
                index++
                out.add(ProtocolParam("field${index}", tokensToNormalizedType(typeToks)))
            }
            break
        }
        if (depth == 0 && text == ",") {
            if (typeToks.isEmpty()) {
                throw ASTException("枚举构造器参数列表有空的类型")
            }
            index++
            out.add(ProtocolParam("field${index}", tokensToNormalizedType(typeToks)))
            typeToks = ArrayList<Token>()
            i++
            continue
        }
        if (text == "<") {
            depth++
        } else if (text == ">") {
            depth--
        }
        // 兼容将来出现 `name: Type` 写法：跳过名字与冒号，只取类型部分
        if (depth == 0 && text == ":") {
            typeToks = ArrayList<Token>()
            i++
            continue
        }
        typeToks.add(flat[i])
        i++
    }
    out.toArray()
}

func tokensToNormalizedType(typeToks: ArrayList<Token>): String {
    let sb = StringBuilder()
    for (t in typeToks) {
        sb.append(t.value)
    }
    normalizeTypeName(sb.toString())
}

/** 生成绑定模式：Submit(__f1, __f2) 或 Cancel */
func buildPattern(ctorName: String, bindings: ArrayList<String>): Tokens {
    let nameTok = Token(TokenKind.IDENTIFIER, ctorName)
    if (bindings.isEmpty()) {
        let single = Token(TokenKind.IDENTIFIER, ctorName)
        return quote($single)
    }
    var body = quote()
    var first = true
    for (b in bindings) {
        let bTok = Token(TokenKind.IDENTIFIER, b)
        if (first) {
            body = quote($bTok)
            first = false
        } else {
            body = quote($body, $bTok)
        }
    }
    nameTok + Token(TokenKind.LPAREN, "(") + body + Token(TokenKind.RPAREN, ")")
}

/** 生成通配模式：Submit(_, _) 或 Cancel */
func buildPatternWithUnderscores(ctorName: String, count: Int64): Tokens {
    let nameTok = Token(TokenKind.IDENTIFIER, ctorName)
    if (count == 0) {
        let single = Token(TokenKind.IDENTIFIER, ctorName)
        return quote($single)
    }
    var body = quote()
    for (i in 0..count) {
        let uTok = Token(TokenKind.IDENTIFIER, "_")
        if (i == 0) {
            body = quote($uTok)
        } else {
            body = quote($body, $uTok)
        }
    }
    nameTok + Token(TokenKind.LPAREN, "(") + body + Token(TokenKind.RPAREN, ")")
}

/** 生成解码构造表达式：EnumName.Ctor(f.read..., ...) */
func buildDecodeCtorCall(enumId: Token, ctorName: String, args: Tokens, count: Int64): Tokens {
    let prefix = enumId + Token(TokenKind.DOT, ".") + Token(TokenKind.IDENTIFIER, ctorName)
    if (count == 0) {
        return prefix
    }
    prefix + Token(TokenKind.LPAREN, "(") + args + Token(TokenKind.RPAREN, ")")
}
