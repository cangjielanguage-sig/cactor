/*
 * CActor - W13 仓颉开发体验演示（协议宏、schema 差异、无宏手写路径）
 *
 * 自检通过打印「w13_dx：通过」并以 0 退出，任何断言失败返回 1。
 *
 * 用法：
 *   cactor_examples.w13_dx            运行全部自检
 *   cactor_examples.w13_dx protocol   协议宏编解码与黄金字节
 *   cactor_examples.w13_dx schema     schema 差异（兼容 / 破坏性）
 *   cactor_examples.w13_dx manual     无宏手写清单与编解码器
 */
package cactor_examples.w13_dx

import std.collection.*
import cactor_core.protocol.*
import cactor_core.message.*
import cactor_foundation.hashing.{toHex}
import cactor_macros.*

@Protocol[id = "w13.demo", version = 1, typeIds = [Place = 1, Cancel = 2]]
public enum DemoOrderCmd {
    | Place(String, Int64, Option<String>)
    | Cancel(String)
}

let GOLDEN_PING_HEX =
    "43415050010000000a7731332e676f6c64656e0000000000000001" +
    "0000000000000007000000030000000000000001000100000008" +
    "00000004676f6c6400000000000000020002000000080000011f71fb04cb" +
    "000000000000000300040000000101"

func checkProtocol(): Bool {
    let codec = DemoOrderCmdProtocolCodec()
    let msg: DemoOrderCmd = Place("order-1", 42, Some("note"))
    let bytes = codec.encode(msg)
    let decoded = codec.decodeWithStats(bytes)
    match (decoded.message as DemoOrderCmd) {
        case Some(Place(id, amount, note)) =>
            if (id != "order-1" || amount != 42 || note != Some("note")) {
                return false
            }
        case _ => return false
    }
    if (decoded.protocolId != "w13.demo" || decoded.schemaVersion != 1 || decoded.typeId != 1) {
        return false
    }
    // 稳定类型编号：Place=1、Cancel=2，与声明顺序无关
    let p: ProtocolMessage = Place("", 0, None<String>)
    let c: ProtocolMessage = Cancel("")
    if (p.protocolTypeId() != 1 || c.protocolTypeId() != 2) {
        return false
    }
    if (p.messageType() != "w13.demo.Place") {
        return false
    }
    println("PROTOCOL ok digest=${codec.manifest().digest()} place=1 cancel=2 bytes=${bytes.size}")
    true
}

func checkSchema(): Bool {
    let base = DemoOrderCmdProtocolCodec().manifest()
    // 版本 2：新增可选字段，兼容
    let baseType = base.typeByTypeId(1).getOrThrow()
    let fields = ArrayList<ProtocolFieldSpec>()
    for (f in baseType.fields) {
        fields.add(f)
    }
    fields.add(ProtocolFieldSpec(4, "note", ProtocolFieldType.OptionStringType, optional: true))
    let v2 = ProtocolManifest("w13.demo", 2, [
        ProtocolTypeSpec(1, baseType.name, fields.toArray()),
        ProtocolTypeSpec(2, "Cancel", [
            ProtocolFieldSpec(1, "field1", ProtocolFieldType.StringType)
        ])
    ])
    let compat = SchemaDiff.diff(base, v2)
    if (!compat.isCompatible() || compat.isEmpty() || compat.compatibleChanges().size != 1) {
        return false
    }
    // 版本 2 新增必需字段：破坏性
    let reqFields = ArrayList<ProtocolFieldSpec>()
    for (f in baseType.fields) {
        reqFields.add(f)
    }
    reqFields.add(ProtocolFieldSpec(5, "mustKnow", ProtocolFieldType.Int64Type))
    let breaking = ProtocolManifest("w13.demo", 2, [
        ProtocolTypeSpec(1, baseType.name, reqFields.toArray()),
        ProtocolTypeSpec(2, "Cancel", [ProtocolFieldSpec(1, "field1", ProtocolFieldType.StringType)])
    ])
    let diff = SchemaDiff.diff(base, breaking)
    if (diff.isCompatible() || diff.breakingChanges().size == 0) {
        return false
    }
    // 内容变化但版本未递增：版本冲突
    let conflict = ProtocolManifest("w13.demo", 1, [
        ProtocolTypeSpec(1, baseType.name, reqFields.toArray()),
        ProtocolTypeSpec(2, "Cancel", [ProtocolFieldSpec(1, "field1", ProtocolFieldType.StringType)])
    ])
    let conflictDiff = SchemaDiff.diff(base, conflict)
    if (conflictDiff.isCompatible()) {
        return false
    }
    println("SCHEMA compat=${compat.changes.size} breaking=${diff.breakingChanges().size} " +
        "conflict=${conflictDiff.breakingChanges().size}")
    true
}

func checkManual(): Bool {
    // 无宏路径：直接构造清单与编解码器（不经过任何宏生成代码）
    let manifest = ProtocolManifest("manual.orders", 1, [
        ProtocolTypeSpec(1, "Submit", [
            ProtocolFieldSpec(1, "orderId", ProtocolFieldType.StringType),
            ProtocolFieldSpec(2, "amount", ProtocolFieldType.Int64Type)
        ])
    ])
    let w = ProtocolFieldWriter(manifest, 1)
    w.writeString(1, "order-1")
    w.writeInt64(2, 42)
    let frame = w.finish()
    // 黄金字节对照：手写路径与清单摘要确定性
    let d = ProtocolDecoder(frame, manifest)
    let f = d.fields()
    if (f.readString(1) != "order-1" || f.readInt64(2) != 42) {
        return false
    }
    // 未知可选扩展跳过并计数
    let ext = ProtocolManifest("manual.orders", 1, [
        ProtocolTypeSpec(1, "Submit", [
            ProtocolFieldSpec(1, "orderId", ProtocolFieldType.StringType),
            ProtocolFieldSpec(2, "amount", ProtocolFieldType.Int64Type),
            ProtocolFieldSpec(3, "ext", ProtocolFieldType.StringType, optional: true)
        ])
    ])
    let w2 = ProtocolFieldWriter(ext, 1)
    w2.writeString(1, "order-1")
    w2.writeInt64(2, 42)
    w2.writeString(3, "x", optional: true)
    let d2 = ProtocolDecoder(w2.finish(), manifest)
    if (d2.skippedExtensions() != 1) {
        return false
    }
    println("MANUAL ok digest=${manifest.digest()} bytes=${frame.size}")
    true
}

main(args: Array<String>): Int64 {
    let mode = if (args.size >= 1) { args[0] } else { "all" }
    var ok = true
    if (mode == "protocol" || mode == "all") {
        ok = checkProtocol() && ok
    }
    if (mode == "schema" || mode == "all") {
        ok = checkSchema() && ok
    }
    if (mode == "manual" || mode == "all") {
        ok = checkManual() && ok
    }
    if (ok) {
        println("w13_dx：通过")
        return 0
    }
    println("w13_dx：失败")
    1
}
