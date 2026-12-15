/*
 * Copyright (c) 2024. All rights reserved.
 * CActor Core.Protocol - Schema 差异比较（W13，计划 §9）
 *
 * 计划要求："稳定编号显式分配、删除后保留，禁止以枚举顺序和类名哈希作为永久 wire ID。"
 * 本文件把两份 `ProtocolManifest` 的差异落成可检查的结果：
 *   - 逐类型/逐字段比较编号、名字、类型与可选性；
 *   - **编号复用检测**：next 里同一编号对应了不同名字/不同类型（删除旧项后把编号挪给新项）
 *     单独标记为 `TypeIdReused` / `FieldIdReused`，属于破坏性变更；
 *   - 区分兼容变更（新增可选字段、移除可选字段）与破坏性变更（新增必需字段、
 *     移除必需字段、类型变化、可选性变化）；
 *   - 输出确定性的文本摘要（便于审查与展开快照）。
 */
package cactor_core.protocol

import std.collection.*

/** 一条 schema 差异 */
public class SchemaChange <: ToString {
    public let kind: String
    public let typeId: Int64
    public let typeName: String
    public let fieldId: Int64
    public let fieldName: String
    public let detail: String
    public let breaking: Bool

    public init(kind: String, typeId: Int64, typeName: String, fieldId: Int64, fieldName: String,
        detail: String, breaking: Bool) {
        this.kind = kind
        this.typeId = typeId
        this.typeName = typeName
        this.fieldId = fieldId
        this.fieldName = fieldName
        this.detail = detail
        this.breaking = breaking
    }

    public func toString(): String {
        let scope = if (typeId > 0) {
            let f = if (fieldId > 0) { ".${fieldId}:${fieldName}" } else { "" }
            "T${typeId}:${typeName}${f}"
        } else {
            "-"
        }
        "[${kind}] ${scope} ${detail}${if (breaking) { "（breaking）" } else { "" }}"
    }
}

/** 两份协议清单的差异结果 */
public class SchemaDiff {
    public let changes: Array<SchemaChange>

    public init(changes: Array<SchemaChange>) {
        this.changes = changes
    }

    /** 是否没有差异（清单语义相同：摘要相同） */
    public func isEmpty(): Bool {
        changes.isEmpty()
    }

    /** 是否兼容（没有任何 breaking 变更） */
    public func isCompatible(): Bool {
        for (c in changes) {
            if (c.breaking) {
                return false
            }
        }
        true
    }

    /** 破坏性变更列表 */
    public func breakingChanges(): Array<SchemaChange> {
        let out = ArrayList<SchemaChange>()
        for (c in changes) {
            if (c.breaking) {
                out.add(c)
            }
        }
        out.toArray()
    }

    /** 兼容变更列表 */
    public func compatibleChanges(): Array<SchemaChange> {
        let out = ArrayList<SchemaChange>()
        for (c in changes) {
            if (!c.breaking) {
                out.add(c)
            }
        }
        out.toArray()
    }

    /** 确定性文本摘要（每行一条，按输出顺序） */
    public func format(): String {
        let sb = StringBuilder()
        for (c in changes) {
            if (sb.size > 0) {
                sb.append("\n")
            }
            sb.append(c.toString())
        }
        sb.toString()
    }

    public func toString(): String {
        "SchemaDiff(${changes.size} 项，breaking=${breakingChanges().size})"
    }

    /**
     * 比较 previous → next。
     *
     * schema 版本必须递增（next.schemaVersion > previous.schemaVersion）才允许有字段变化；
     * 同版本清单不同属于错误（返回一条 breaking 的 SchemaVersionConflict 变更）。
     */
    public static func diff(previous: ProtocolManifest, next: ProtocolManifest): SchemaDiff {
        let changes = ArrayList<SchemaChange>()
        if (previous.id != next.id) {
            changes.add(SchemaChange("ProtocolIdChanged", 0, "", 0, "",
                "协议 id 从 ${previous.id} 变为 ${next.id}", true))
        }
        if (next.schemaVersion < previous.schemaVersion) {
            changes.add(SchemaChange("SchemaVersionRollback", 0, "", 0, "",
                "schema 版本回退 ${previous.schemaVersion} -> ${next.schemaVersion}", true))
        }
        let contentChanged = previous.digest() != next.digest()
        if (contentChanged && next.schemaVersion == previous.schemaVersion) {
            changes.add(SchemaChange("SchemaVersionConflict", 0, "", 0, "",
                "清单内容变化但 schema 版本仍为 ${next.schemaVersion}（版本必须递增）", true))
        }
        // 按类型 id 合并比较（id 是稳定键，名字变化属于编号复用）
        let prevTypeIds = sortedTypeIds(previous)
        let nextTypeIds = sortedTypeIds(next)
        for (tid in prevTypeIds) {
            let prevType = previous.typeByTypeId(tid).getOrThrow()
            match (next.typeByTypeId(tid)) {
                case None =>
                    changes.add(SchemaChange("TypeRemoved", tid, prevType.name, 0, "",
                        "移除类型 ${prevType.name}（编号 ${tid} 保留不得复用）", true))
                case Some(nextType) =>
                    if (nextType.name != prevType.name) {
                        changes.add(SchemaChange("TypeIdReused", tid, nextType.name, 0, "",
                            "编号 ${tid} 原为 ${prevType.name}，现为 ${nextType.name}（编号复用）", true))
                    }
                    diffFields(prevType, nextType, changes)
            }
        }
        for (tid in nextTypeIds) {
            if (previous.typeByTypeId(tid).isNone()) {
                let nextType = next.typeByTypeId(tid).getOrThrow()
                changes.add(SchemaChange("TypeAdded", tid, nextType.name, 0, "",
                    "新增类型 ${nextType.name}（编号 ${tid}）", false))
            }
        }
        SchemaDiff(changes.toArray())
    }

    private static func sortedTypeIds(m: ProtocolManifest): Array<Int64> {
        let ids = Array<Int64>(m.types.size, { i => m.types[i].typeId })
        for (i in 1..ids.size) {
            let cur = ids[i]
            var j = i - 1
            while (j >= 0 && ids[j] > cur) {
                ids[j + 1] = ids[j]
                j--
            }
            ids[j + 1] = cur
        }
        ids
    }

    private static func sortedFieldIds(t: ProtocolTypeSpec): Array<Int64> {
        let ids = Array<Int64>(t.fields.size, { i => t.fields[i].fieldId })
        for (i in 1..ids.size) {
            let cur = ids[i]
            var j = i - 1
            while (j >= 0 && ids[j] > cur) {
                ids[j + 1] = ids[j]
                j--
            }
            ids[j + 1] = cur
        }
        ids
    }

    private static func diffFields(prev: ProtocolTypeSpec, next: ProtocolTypeSpec,
        changes: ArrayList<SchemaChange>): Unit {
        let prevIds = sortedFieldIds(prev)
        let nextIds = sortedFieldIds(next)
        for (fid in prevIds) {
            let pf = prev.field(fid).getOrThrow()
            match (next.field(fid)) {
                case None =>
                    changes.add(SchemaChange("FieldRemoved", next.typeId, next.name, fid, pf.name,
                        "移除${if (pf.optional) { "可选" } else { "必需" }}字段 ${pf.name}（编号 ${fid} 保留不得复用）",
                        !pf.optional))
                case Some(nf) =>
                    if (nf.name != pf.name) {
                        changes.add(SchemaChange("FieldIdReused", next.typeId, next.name, fid, nf.name,
                            "字段编号 ${fid} 原为 ${pf.name}，现为 ${nf.name}（编号复用）", true))
                    } else if (nf.fieldType != pf.fieldType) {
                        changes.add(SchemaChange("FieldTypeChanged", next.typeId, next.name, fid, nf.name,
                            "类型 ${pf.fieldType.toString()} -> ${nf.fieldType.toString()}", true))
                    } else if (nf.optional != pf.optional) {
                        changes.add(SchemaChange("FieldOptionalityChanged", next.typeId, next.name, fid, nf.name,
                            "可选性 ${if (pf.optional) { "optional" } else { "required" }} -> " +
                            "${if (nf.optional) { "optional" } else { "required" }}", true))
                    }
            }
        }
        for (fid in nextIds) {
            if (prev.field(fid).isNone()) {
                let nf = next.field(fid).getOrThrow()
                changes.add(SchemaChange("FieldAdded", next.typeId, next.name, fid, nf.name,
                    "新增${if (nf.optional) { "可选" } else { "必需" }}字段 ${nf.name}（${nf.fieldType.toString()}）",
                    !nf.optional))
            }
        }
    }
}
