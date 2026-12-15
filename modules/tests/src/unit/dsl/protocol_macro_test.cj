/*
 * CActor - W13 协议宏与 schema 演进测试（计划 §9）
 *
 * 验证：
 *   1. @Protocol 生成清单、编解码器与 ProtocolMessage 实现，覆盖全部 16 种字段类型；
 *   2. 稳定类型编号显式分配：构造器声明顺序变化不改变编号与清单摘要；
 *   3. 确定性线格式 + 运行时字节黄金样本；
 *   4. 解码严格性：协议 id/schema 版本不符、未知必需字段拒绝、未知可选扩展跳过并计数、
 *      重复字段/类型标签不符/可选性不符/缺少必需字段/尾部多余字节/截断拒绝；
 *   5. 注册表冲突检测与按帧头路由；
 *   6. SchemaDiff 兼容/破坏性判定、编号复用检测与版本冲突；
 */
package cactor_tests.unit.dsl

import std.collection.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_core.protocol.*
import cactor_core.message.*
import cactor_foundation.hashing.{toHex}
import cactor_macros.*

// ---------- 全字段类型协议 ----------

// 点击辅助：SubmitHelper 指向 NormalOrderCmd.Submit 值（验证 ProtocolMessage 接口与稳定编号）
let SubmitHelper: ProtocolMessage = NormalOrderCmd.SubmitB("", 0)
let CancelHelper: ProtocolMessage = NormalOrderCmd.CancelB("")




@Protocol[id = "w13.all", version = 1, typeIds = [
    AllTypes = 10,
    Plain = 20,
    Secondary = 30
]]
public enum AllTypesCmd {
    | AllTypes(String, Int64, Float64, Bool, Array<String>, Array<Int64>, Array<Float64>, Array<Bool>,
        Option<String>, Option<Int64>, Option<Float64>, Option<Bool>,
        HashMap<String, String>, HashMap<String, Int64>, HashMap<String, Float64>, HashMap<String, Bool>)
    | Plain
    | Secondary(String, Int64)
}

// 同协议、编号相同但声明顺序相反：编号与清单摘要必须一致
@Protocol[id = "w13.order", version = 2, typeIds = [CancelA = 2, SubmitA = 1]]
public enum ReorderedOrderCmd {
    | CancelA(String)
    | SubmitA(String, Int64)
}

@Protocol[id = "w13.order", version = 2, typeIds = [SubmitB = 1, CancelB = 2]]
public enum NormalOrderCmd {
    | SubmitB(String, Int64)
    | CancelB(String)
}

// 供确定性黄金字节样本使用的最小协议
@Protocol[id = "w13.golden", version = 1, typeIds = [Ping = 7]]
public enum GoldenCmd {
    | Ping(String, Int64, Bool)
}

// 扩展版本：新增可选扩展字段（id=4）与必需字段（id=5）用于验证未知字段处理
public func manifestWithField(typeId: Int64, typeName: String, fieldId: Int64, fieldName: String,
    fieldType: ProtocolFieldType, optional: Bool): ProtocolManifest {
    let base = buildGoldenCmdProtocolManifest()
    let old = base.typeByTypeId(typeId).getOrThrow()
    let fields = ArrayList<ProtocolFieldSpec>()
    for (f in old.fields) {
        fields.add(f)
    }
    fields.add(ProtocolFieldSpec(fieldId, fieldName, fieldType, optional: optional))
    ProtocolManifest(base.id, base.schemaVersion, [ProtocolTypeSpec(typeId, typeName, fields.toArray())])
}

func allTypesMapS(): HashMap<String, String> {
    let m = HashMap<String, String>()
    m["a"] = "x"
    m["b"] = "中文"
    m
}

func allTypesMapI(): HashMap<String, Int64> {
    let m = HashMap<String, Int64>()
    m["k1"] = -7
    m["k2"] = Int64.Max
    m
}

func allTypesMapF(): HashMap<String, Float64> {
    let m = HashMap<String, Float64>()
    m["pi"] = 3.5
    m["zero"] = -0.25
    m
}

func allTypesMapB(): HashMap<String, Bool> {
    let m = HashMap<String, Bool>()
    m["on"] = true
    m["off"] = false
    m
}

/** 供测试的最小手写 codec（验证注册表冲突检测） */
class SimpleCodec <: ProtocolCodec {
    private let m: ProtocolManifest
    init(m: ProtocolManifest) { this.m = m }
    public func manifest(): ProtocolManifest { m }
    public func encode(message: Message): Array<UInt8> { Array<UInt8>() }
    public func decode(payload: Array<UInt8>): Message { throw ProtocolException("unused") }
}

@Test
public class ProtocolMacroTest {
    @TestCase
    public func roundTripsAllSixteenFieldTypes(): Unit {
        let codec = AllTypesCmdProtocolCodec()
        let msg: AllTypesCmd = AllTypes("hello-α", -42, 3.25, true, ["a", "", "中文"], [Int64.Min, 0, Int64.Max],
            [-1.5, 0.0, 1.0e100], [true, false], Some("opt"), Some(-9), Some(2.5), Some(false),
            allTypesMapS(), allTypesMapI(), allTypesMapF(), allTypesMapB())
        let bytes = codec.encode(msg)
        let decoded = codec.decodeWithStats(bytes)
        @Expect(decoded.protocolId, "w13.all")
        @Expect(decoded.schemaVersion, Int64(1))
        @Expect(decoded.typeId, Int64(10))
        @Expect(decoded.skippedExtensions, Int64(0))
        match (decoded.message as AllTypesCmd) {
            case Some(AllTypes(s, n, f, b, ss, ns, fs, bs, os, on, of, ob, ms, mi, mf, mb)) =>
                @Expect(s, "hello-α")
                @Expect(n, -42)
                @Expect(f, 3.25)
                @Expect(b, true)
                @Expect(ss, ["a", "", "中文"])
                @Expect(ns.size, 3)
                @Expect(ns[0], Int64.Min)
                @Expect(ns[2], Int64.Max)
                @Expect(fs[0], -1.5)
                @Expect(fs[2], 1.0e100)
                @Expect(bs, [true, false])
                @Expect(os, Some("opt"))
                @Expect(on, Some(-9))
                @Expect(of, Some(2.5))
                @Expect(ob, Some(false))
                @Expect(ms["b"], Some("中文"))
                @Expect(mi["k1"], Some(-7))
                @Expect(mf["pi"], Some(3.5))
                @Expect(mb["off"], Some(false))
            case _ => @Fail("应解码回 AllTypes")
        }
        // None 与零参构造器
        let decoded2 = codec.decodeWithStats(codec.encode(
            AllTypes("", 0, 0.0, false, [], [], [], [], None, None, None, None,
                HashMap<String, String>(), HashMap<String, Int64>(), HashMap<String, Float64>(),
                HashMap<String, Bool>())))
        match (decoded2.message as AllTypesCmd) {
            case Some(AllTypes(_, _, _, _, _, _, _, _, os, on, of, ob, _, _, _, _)) =>
                @Expect(os.isNone(), true)
                @Expect(on.isNone(), true)
                @Expect(of.isNone(), true)
                @Expect(ob.isNone(), true)
            case _ => @Fail("应解码回 AllTypes")
        }
        let decoded3 = codec.decodeWithStats(codec.encode(Plain))
        match (decoded3.message as AllTypesCmd) {
            case Some(Plain) => ()
            case _ => @Fail("应解码回 Plain")
        }
        @Expect(decoded3.typeId, Int64(20))
        let decoded4 = codec.decodeWithStats(codec.encode(Secondary("sec", 5)))
        match (decoded4.message as AllTypesCmd) {
            case Some(Secondary(a, b)) =>
                @Expect(a, "sec")
                @Expect(b, 5)
            case _ => @Fail("应解码回 Secondary")
        }
        // messageType 带协议 id 前缀；ProtocolMessage 暴露协议身份
        let sample: ProtocolMessage = SubmitHelper
        @Expect(sample.messageType(), "w13.order.SubmitB")
        @Expect(sample.protocolTypeId(), Int64(1))
        @Expect(sample.protocolSchemaVersion(), Int64(2))
        let p: AllTypesCmd = Plain
        @Expect(p.protocolId(), "w13.all")
        @Expect(p.protocolTypeId(), Int64(20))
        @Expect(p.messageType(), "w13.all.Plain")
    }

    @TestCase
    public func stableTypeIdsSurviveDeclarationReorder(): Unit {
        let ca = ReorderedOrderCmdProtocolCodec()
        let cb = NormalOrderCmdProtocolCodec()
        @Expect(ca.encode(SubmitA("id-1", 7)), cb.encode(SubmitB("id-1", 7)))
        let ra = ca.decodeWithStats(ca.encode(CancelA("why"))).message as ReorderedOrderCmd
        match (ra) {
            case Some(CancelA(reason)) => @Expect(reason, "why")
            case _ => @Fail("应解码 Cancel")
        }
        // 显式编号：Submit=1、Cancel=2，与声明顺序无关
        @Expect(SubmitHelper.protocolTypeId(), Int64(1))
        @Expect(CancelHelper.protocolTypeId(), Int64(2))
        // 清单摘要与类型声明顺序无关（同一套类型按相反顺序构造，摘要一致）
        let mForward = ProtocolManifest("w13.order", 2, [
            ProtocolTypeSpec(1, "Submit", [ProtocolFieldSpec(1, "field1", ProtocolFieldType.StringType),
                ProtocolFieldSpec(2, "field2", ProtocolFieldType.Int64Type)]),
            ProtocolTypeSpec(2, "Cancel", [ProtocolFieldSpec(1, "field1", ProtocolFieldType.StringType)])
        ])
        let mReversed = ProtocolManifest("w13.order", 2, [
            ProtocolTypeSpec(2, "Cancel", [ProtocolFieldSpec(1, "field1", ProtocolFieldType.StringType)]),
            ProtocolTypeSpec(1, "Submit", [ProtocolFieldSpec(2, "field2", ProtocolFieldType.Int64Type),
                ProtocolFieldSpec(1, "field1", ProtocolFieldType.StringType)])
        ])
        @Expect(mForward.digest(), mReversed.digest())
    }

    @TestCase
    public func goldenBytesAreDeterministic(): Unit {
        let codec = GoldenCmdProtocolCodec()
        let bytes = codec.encode(Ping("gold", 1234567890123, true))
        // 运行时字节黄金样本：magic CAPP + fmt 1 + idLen 10 + "w13.golden" + version 1 + type 7 + 3 fields
        let hex = toHex(bytes)
        let expected = GOLDEN_HEX_VALUE()
        @Expect(hex == expected, true)
        // 重复编码逐字节一致，解码回原值
        @Expect(toHex(codec.encode(Ping("gold", 1234567890123, true))), expected)
        let decoded = codec.decodeWithStats(bytes)
        @Expect(decoded.typeId, Int64(7))
        @Expect(decoded.protocolId, "w13.golden")
        match (decoded.message as GoldenCmd) {
            case Some(Ping(s, n, b)) =>
                @Expect(s, "gold")
                @Expect(n, 1234567890123)
                @Expect(b, true)
            case _ => @Fail("应解码回 Ping")
        }
        // 清单摘要稳定
        @Expect(codec.manifest().digest(), buildGoldenCmdProtocolManifest().digest())
    }

    @TestCase
    public func unknownOptionalExtensionIsSkippedAndCounted(): Unit {
        let extended = manifestWithField(7, "Ping", 4, "ext", ProtocolFieldType.StringType, true)
        let w = ProtocolFieldWriter(extended, 7)
        w.writeString(1, "g")
        w.writeInt64(2, 9)
        w.writeBool(3, false)
        w.writeString(4, "extension-data", optional: true)
        let frame = w.finish()
        // 旧版清单解码：可选扩展被跳过并计数，已知字段完整还原
        let d = ProtocolDecoder(frame, buildGoldenCmdProtocolManifest())
        @Expect(d.skippedExtensions(), Int64(1))
        let f = d.fields()
        @Expect(f.readString(1), "g")
        @Expect(f.readInt64(2), 9)
        @Expect(f.readBool(3), false)
        // 经宏生成的 codec 同样按旧版清单解码（不能调 registry lookup，因为协议版本相同但清单不同）
        // 这里直接以旧版 codec 的语义验证：用旧版清单重编码后仍可解
        let oldFrame = GoldenCmdProtocolCodec().encode(Ping("g", 9, false))
        let oldDecoded = GoldenCmdProtocolCodec().decodeWithStats(oldFrame)
        @Expect(oldDecoded.skippedExtensions, Int64(0))
    }

    @TestCase
    public func unknownRequiredFieldIsRejected(): Unit {
        let extended = manifestWithField(7, "Ping", 5, "mustKnow", ProtocolFieldType.Int64Type, false)
        let w = ProtocolFieldWriter(extended, 7)
        w.writeString(1, "g")
        w.writeInt64(2, 9)
        w.writeBool(3, false)
        w.writeInt64(5, 77)
        let frame = w.finish()
        var rejected = false
        try {
            let _ = ProtocolDecoder(frame, buildGoldenCmdProtocolManifest())
        } catch (e: UnknownRequiredFieldException) {
            rejected = true
        }
        @Expect(rejected, true)
    }

    @TestCase
    public func schemaAndProtocolMismatchAreRejected(): Unit {
        let frame = GoldenCmdProtocolCodec().encode(Ping("g", 1, true))
        // 协议 id 不符
        let other = ProtocolManifest("w13.other", 1, buildGoldenCmdProtocolManifest().types)
        var idRejected = false
        try {
            let _ = ProtocolDecoder(frame, other)
        } catch (e: SchemaMismatchException) {
            idRejected = true
        }
        @Expect(idRejected, true)
        // schema 版本不符
        let v2 = ProtocolManifest("w13.golden", 2, buildGoldenCmdProtocolManifest().types)
        var verRejected = false
        try {
            let _ = ProtocolDecoder(frame, v2)
        } catch (e: SchemaMismatchException) {
            verRejected = true
        }
        @Expect(verRejected, true)
        // 未注册协议版本：按帧头查找失败
        var regRejected = false
        try {
            let _ = ProtocolCodecRegistry.decode(frame)
        } catch (e: SchemaMismatchException) {
            regRejected = true
        }
        @Expect(regRejected, true)
    }

    @TestCase
    public func malformedFramesAreRejected(): Unit {
        let codec = GoldenCmdProtocolCodec()
        let frame = codec.encode(Ping("g", 1, true))
        // 尾部多余字节
        let withTail = Array<UInt8>(frame.size + 1, repeat: 0)
        frame.copyTo(withTail, 0, 0, frame.size)
        var tailRejected = false
        try {
            let _ = ProtocolDecoder(withTail, codec.manifest())
        } catch (e: ProtocolException) {
            tailRejected = true
        }
        @Expect(tailRejected, true)
        // 截断
        var truncRejected = false
        try {
            let _ = ProtocolDecoder(frame[0..(frame.size - 2)], codec.manifest())
        } catch (e: ProtocolException) {
            truncRejected = true
        }
        @Expect(truncRejected, true)
        // 魔数错误
        let badMagic = frame.clone()
        badMagic[0] = 88u8
        var magicRejected = false
        try {
            let _ = readProtocolHeader(badMagic)
        } catch (e: ProtocolException) {
            magicRejected = true
        }
        @Expect(magicRejected, true)
        // 类型标签与清单不符
        let manifest = codec.manifest()
        let f = manifest.typeByTypeId(7).getOrThrow()
        let fields = ArrayList<ProtocolFieldSpec>()
        fields.add(f.fields[0])
        fields.add(f.fields[1])
        fields.add(ProtocolFieldSpec(3, "field3", ProtocolFieldType.Int64Type))
        let tampered = ProtocolManifest("w13.golden", 1, [ProtocolTypeSpec(7, "Ping", fields.toArray())])
        var tagRejected = false
        try {
            let _ = ProtocolDecoder(frame, tampered)
        } catch (e: ProtocolException) {
            tagRejected = true
        }
        @Expect(tagRejected, true)
        // 缺必需字段：构造一个只写两个字段的帧（用清单允许全部字段但编码器校验会拒；直接手工编码）
        let optionalManifest = manifestWithField(7, "Ping", 4, "ext", ProtocolFieldType.StringType, true)
        let incomplete = ProtocolManifest("w13.golden", 1, [ProtocolTypeSpec(7, "Ping", [
            ProtocolFieldSpec(1, "field1", ProtocolFieldType.StringType),
            ProtocolFieldSpec(2, "field2", ProtocolFieldType.Int64Type),
            ProtocolFieldSpec(3, "field3", ProtocolFieldType.BoolType)
        ])])
        // 正常编码缺字段的清单不允许，因此用含可选字段的清单编码（字段 1 与 4，缺必需 2/3）
        var missingRejected = false
        try {
            let w = ProtocolFieldWriter(optionalManifest, 7)
            w.writeString(1, "x")
            w.writeString(4, "opt")
            let partial = w.finish()
            let _ = ProtocolDecoder(partial, optionalManifest)
            // optionalManifest 里 2/3 仍是必需字段：缺少必需字段应拒绝
        } catch (e: ProtocolException) {
            missingRejected = true
        }
        @Expect(missingRejected, true)
        // 字段重复：用 writer 重复写入
        var dupRejected = false
        try {
            let w = ProtocolFieldWriter(manifest, 7)
            w.writeString(1, "a")
            w.writeString(1, "b")
        } catch (e: ProtocolException) {
            dupRejected = true
        }
        @Expect(dupRejected, true)
        // 字段类型/可选性不符（写入时校验）
        var typeRejected = false
        try {
            let w = ProtocolFieldWriter(manifest, 7)
            w.writeString(1, "a")
            w.writeString(2, "wrong-type-for-int64")
        } catch (e: ProtocolException) {
            typeRejected = true
        }
        @Expect(typeRejected, true)
        var optRejected = false
        try {
            let w = ProtocolFieldWriter(manifest, 7)
            w.writeString(1, "a", optional: true)
        } catch (e: ProtocolException) {
            optRejected = true
        }
        @Expect(optRejected, true)
    }

    @TestCase
    public func registryDetectsConflictingSchema(): Unit {
        // 缺失构造器 / 重复编号等清单校验在构造期拒绝
        var dupCtorId = false
        try {
            let _ = ProtocolManifest("x", 1, [
                ProtocolTypeSpec(1, "A", [ProtocolFieldSpec(1, "a", ProtocolFieldType.StringType)]),
                ProtocolTypeSpec(1, "B", [])
            ])
        } catch (e: IllegalArgumentException) {
            dupCtorId = true
        }
        @Expect(dupCtorId, true)
        var dupFieldId = false
        try {
            let _ = ProtocolTypeSpec(1, "A", [
                ProtocolFieldSpec(1, "a", ProtocolFieldType.StringType),
                ProtocolFieldSpec(1, "b", ProtocolFieldType.Int64Type)
            ])
        } catch (e: IllegalArgumentException) {
            dupFieldId = true
        }
        @Expect(dupFieldId, true)
        // 注册：同摘要重复注册幂等；同 id@version 不同摘要拒绝
        let codec = GoldenCmdProtocolCodec()
        ProtocolCodecRegistry.register(codec)
        ProtocolCodecRegistry.register(codec)
        let sameIdDifferent = ProtocolManifest("w13.golden", 1, [
            ProtocolTypeSpec(7, "Ping", [ProtocolFieldSpec(1, "field1", ProtocolFieldType.StringType)])
        ])
        var conflict = false
        try {
            ProtocolCodecRegistry.register(SimpleCodec(sameIdDifferent))
        } catch (e: ProtocolException) {
            conflict = true
        }
        @Expect(conflict, true)
        // 经注册表编解码
        let encoded = ProtocolCodecRegistry.encode("w13.golden", 1, Ping("r", 3, false))
        let decoded = ProtocolCodecRegistry.decode(encoded)
        @Expect(decoded.protocolId, "w13.golden")
        @Expect(decoded.skippedExtensions, Int64(0))
        match (decoded.message as GoldenCmd) {
            case Some(Ping(s, n, b)) =>
                @Expect(s, "r")
                @Expect(n, 3)
                @Expect(b, false)
            case _ => @Fail("注册表解码应还原")
        }
    }

    @TestCase
    public func schemaDiffClassifiesCompatibleAndBreakingChanges(): Unit {
        let base = buildGoldenCmdProtocolManifest()
        let same = ProtocolManifest(base.id, base.schemaVersion, base.types)
        @Expect(SchemaDiff.diff(base, same).isEmpty(), true)
        @Expect(SchemaDiff.diff(base, same).isCompatible(), true)
        // 版本递增 + 新增可选字段：兼容
        let addOpt = ProtocolManifest("w13.golden", 2, [
            ProtocolTypeSpec(7, "Ping", [
                ProtocolFieldSpec(1, "field1", ProtocolFieldType.StringType),
                ProtocolFieldSpec(2, "field2", ProtocolFieldType.Int64Type),
                ProtocolFieldSpec(3, "field3", ProtocolFieldType.BoolType),
                ProtocolFieldSpec(4, "note", ProtocolFieldType.OptionStringType, optional: true)
            ])
        ])
        let d1 = SchemaDiff.diff(base, addOpt)
        @Expect(d1.isCompatible(), true)
        @Expect(d1.compatibleChanges().size, 1)
        @Expect(d1.changes[0].kind, "FieldAdded")
        // 新增必需字段：破坏性
        let addReq = ProtocolManifest("w13.golden", 2, [
            ProtocolTypeSpec(7, "Ping", [
                ProtocolFieldSpec(1, "field1", ProtocolFieldType.StringType),
                ProtocolFieldSpec(2, "field2", ProtocolFieldType.Int64Type),
                ProtocolFieldSpec(3, "field3", ProtocolFieldType.BoolType),
                ProtocolFieldSpec(4, "must", ProtocolFieldType.Int64Type)
            ])
        ])
        let d2 = SchemaDiff.diff(base, addReq)
        @Expect(d2.isCompatible(), false)
        @Expect(d2.breakingChanges()[0].kind, "FieldAdded")
        // 类型变化：破坏性
        let changedType = ProtocolManifest("w13.golden", 2, [
            ProtocolTypeSpec(7, "Ping", [
                ProtocolFieldSpec(1, "field1", ProtocolFieldType.StringType),
                ProtocolFieldSpec(2, "field2", ProtocolFieldType.StringType),
                ProtocolFieldSpec(3, "field3", ProtocolFieldType.BoolType)
            ])
        ])
        let d3 = SchemaDiff.diff(base, changedType)
        @Expect(d3.breakingChanges()[0].kind, "FieldTypeChanged")
        @Expect(d3.breakingChanges()[0].fieldId, Int64(2))
        // 字段编号复用：破坏性且单独标记
        let reused = ProtocolManifest("w13.golden", 2, [
            ProtocolTypeSpec(7, "Ping", [
                ProtocolFieldSpec(1, "field1", ProtocolFieldType.StringType),
                ProtocolFieldSpec(2, "renamed", ProtocolFieldType.Int64Type),
                ProtocolFieldSpec(3, "field3", ProtocolFieldType.BoolType)
            ])
        ])
        let d4 = SchemaDiff.diff(base, reused)
        @Expect(d4.isCompatible(), false)
        var sawReuse = false
        for (c in d4.changes) {
            if (c.kind == "FieldIdReused") {
                sawReuse = true
            }
        }
        @Expect(sawReuse, true)
        // 移除可选字段兼容，移除必需字段破坏性
        let removedReq = ProtocolManifest("w13.golden", 2, [
            ProtocolTypeSpec(7, "Ping", [
                ProtocolFieldSpec(1, "field1", ProtocolFieldType.StringType),
                ProtocolFieldSpec(3, "field3", ProtocolFieldType.BoolType)
            ])
        ])
        let d5 = SchemaDiff.diff(base, removedReq)
        @Expect(d5.isCompatible(), false)
        @Expect(d5.changes[0].kind, "FieldRemoved")
        @Expect(d5.changes[0].breaking, true)
        // 类型编号复用
        let reusedType = ProtocolManifest("w13.golden", 2, [
            ProtocolTypeSpec(7, "RenamedPing", base.types[0].fields)
        ])
        let d6 = SchemaDiff.diff(base, reusedType)
        @Expect(d6.breakingChanges()[0].kind, "TypeIdReused")
        // 内容变化但版本未递增：版本冲突（破坏性）
        let conflict = ProtocolManifest("w13.golden", 1, [
            ProtocolTypeSpec(7, "Ping", [
                ProtocolFieldSpec(1, "field1", ProtocolFieldType.StringType),
                ProtocolFieldSpec(2, "field2", ProtocolFieldType.Int64Type),
                ProtocolFieldSpec(3, "field3", ProtocolFieldType.BoolType),
                ProtocolFieldSpec(4, "must", ProtocolFieldType.Int64Type)
            ])
        ])
        let d7 = SchemaDiff.diff(base, conflict)
        @Expect(d7.isCompatible(), false)
        var sawConflict = false
        for (c in d7.changes) {
            if (c.kind == "SchemaVersionConflict") {
                sawConflict = true
            }
        }
        @Expect(sawConflict, true)
        // 文本摘要含每一类变更
        @Expect(d3.format().contains("FieldTypeChanged"), true)
    }
}


// 黄金字节：w13.golden v1 Ping("gold", 1234567890123, true)
// CAPP 01 | idLen=10 "w13.golden" | ver=1 | type=7 | count=3
// field1 id=1 flags=0 tag=1 len=8 (u32 4 + "gold")
// field2 id=2 flags=0 tag=2 len=8 (1234567890123 = 0x11F71FB04CB)
// field3 id=3 flags=0 tag=4 len=1 0x01
func GOLDEN_HEX_VALUE(): String {
    "43415050010000000a7731332e676f6c64656e0000000000000001" +
    "0000000000000007000000030000000000000001000100000008" +
    "00000004676f6c6400000000000000020002000000080000011f71fb04cb" +
    "000000000000000300040000000101"
}
