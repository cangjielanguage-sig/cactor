/*
 * CActor Ops - 发布包清单（计划 20261213 §7 W17 "发布包"）
 *
 * `ReleaseManifest` 只描述一次发布的静态信息：版本、源提交、构建时间、占位构建参数（编译器版本、
 * 目标平台）与产物列表（文件名、角色、字节数、sha256）。`digest()` 对规范化文本取 sha256，
 * 可用于发布前后核对；不负责上传/签名/云分发（由外部发布流程使用本清单）。
 */
package cactor_ops

import std.collection.*
import std.convert.*
import cactor_foundation.hashing.{sha256, toHex}

/** 一个发布产物 */
public class ReleaseArtifact <: ToString {
    public let name: String
    public let role: String
    public let sizeBytes: Int64
    public let sha256Hex: String

    public init(name: String, role: String, sizeBytes: Int64, sha256Hex: String) {
        if (name.isEmpty() || name.contains("/") || name.contains("\\") || name.contains("..")) {
            throw OpsException("产物文件名非法: ${name}")
        }
        if (role.isEmpty()) {
            throw OpsException("产物角色不能为空")
        }
        if (sizeBytes < 0) {
            throw OpsException("产物大小不能为负")
        }
        if (sha256Hex.size != 64) {
            throw OpsException("产物 sha256 必须是 64 位十六进制: ${name}")
        }
        for (b in sha256Hex.toArray()) {
            let hex = (b >= 48u8 && b <= 57u8) || (b >= 97u8 && b <= 102u8)
            if (!hex) {
                throw OpsException("产物 sha256 含非十六进制字符: ${name}")
            }
        }
        this.name = name
        this.role = role
        this.sizeBytes = sizeBytes
        this.sha256Hex = sha256Hex
    }

    public func toString(): String {
        "ReleaseArtifact(${name} ${role} ${sizeBytes}B ${sha256Hex[0..12]})"
    }
}

/** 发布清单 */
public class ReleaseManifest <: ToString {
    public let version: String
    public let commit: String
    public let buildTime: String
    public let platform: String
    public let compiler: String
    public let artifacts: Array<ReleaseArtifact>

    public init(version: String, commit: String, buildTime: String, platform: String, compiler: String,
        artifacts: Array<ReleaseArtifact>) {
        if (version.isEmpty() || commit.isEmpty() || buildTime.isEmpty() || platform.isEmpty() ||
            compiler.isEmpty()) {
            throw OpsException("发布清单的 version/commit/buildTime/platform/compiler 不能为空")
        }
        if (artifacts.isEmpty()) {
            throw OpsException("发布清单必须至少包含一个产物")
        }
        let seen = HashSet<String>()
        for (a in artifacts) {
            if (seen.contains(a.name)) {
                throw OpsException("发布清单产物重名: ${a.name}")
            }
            seen.add(a.name)
        }
        this.version = version
        this.commit = commit
        this.buildTime = buildTime
        this.platform = platform
        this.compiler = compiler
        this.artifacts = artifacts
    }

    /** 确定性文本（产物按名字排序） */
    public func canonicalText(): String {
        let sorted = artifacts.clone()
        for (i in 1..sorted.size) {
            let cur = sorted[i]
            var j = i - 1
            while (j >= 0 && sorted[j].name > cur.name) {
                sorted[j + 1] = sorted[j]
                j--
            }
            sorted[j + 1] = cur
        }
        let sb = StringBuilder()
        sb.append("manifest=1\n")
        sb.append("version=${version}\n")
        sb.append("commit=${commit}\n")
        sb.append("buildTime=${buildTime}\n")
        sb.append("platform=${platform}\n")
        sb.append("compiler=${compiler}\n")
        for (a in sorted) {
            sb.append("artifact=${a.name}|${a.role}|${a.sizeBytes}|${a.sha256Hex}\n")
        }
        sb.toString()
    }

    public func digest(): String {
        toHex(sha256(canonicalText().toArray()))
    }

    /** 解析清单文本（严格校验字段/产物格式；未知/缺失字段拒绝） */
    public static func parse(text: String): ReleaseManifest {
        var version = ""
        var commit = ""
        var buildTime = ""
        var platform = ""
        var compiler = ""
        var sawHeader = false
        let artifacts = ArrayList<ReleaseArtifact>()
        for (line in text.split("\n")) {
            if (line.isEmpty()) {
                continue
            }
            let eq = match (line.indexOf("=")) {
                case Some(i) => i
                case None => throw OpsException("清单行缺少 '=': ${line}")
            }
            let key = line[0..eq]
            let value = line[eq + 1..]
            match (key) {
                case "manifest" =>
                    if (value != "1") {
                        throw OpsException("不支持的清单版本 ${value}")
                    }
                    sawHeader = true
                case "version" => version = value
                case "commit" => commit = value
                case "buildTime" => buildTime = value
                case "platform" => platform = value
                case "compiler" => compiler = value
                case "artifact" =>
                    let parts = value.split("|")
                    if (parts.size != 4) {
                        throw OpsException("清单产物行格式非法: ${line}")
                    }
                    let size = match (Int64.tryParse(parts[2])) {
                        case Some(n) => n
                        case None => throw OpsException("清单产物大小不是整数: ${line}")
                    }
                    artifacts.add(ReleaseArtifact(parts[0], parts[1], size, parts[3]))
                case _ => throw OpsException("清单含未知字段 ${key}")
            }
        }
        if (!sawHeader) {
            throw OpsException("清单缺少 manifest=1 头")
        }
        ReleaseManifest(version, commit, buildTime, platform, compiler, artifacts.toArray())
    }

    /** 按清单逐产物核对：实际文件（名称→大小与 sha256）必须与清单一致，无缺漏/多余 */
    public func verify(files: Array<ReleaseArtifact>): Array<String> {
        let problems = ArrayList<String>()
        let actual = HashMap<String, ReleaseArtifact>()
        for (f in files) {
            actual[f.name] = f
        }
        for (expected in artifacts) {
            match (actual.get(expected.name)) {
                case None => problems.add("缺少产物 ${expected.name}")
                case Some(got) =>
                    if (got.sizeBytes != expected.sizeBytes) {
                        problems.add("产物 ${expected.name} 大小不符：清单 ${expected.sizeBytes}，实际 ${got.sizeBytes}")
                    }
                    if (got.sha256Hex != expected.sha256Hex) {
                        problems.add("产物 ${expected.name} 摘要不符：清单 ${expected.sha256Hex}，实际 ${got.sha256Hex}")
                    }
            }
        }
        for (f in files) {
            var inManifest = false
            for (a in artifacts) {
                if (a.name == f.name) {
                    inManifest = true
                }
            }
            if (!inManifest) {
                problems.add("清单外的多余产物 ${f.name}")
            }
        }
        problems.toArray()
    }

    public func toString(): String {
        "ReleaseManifest(${version} ${commit} artifacts=${artifacts.size})"
    }
}
