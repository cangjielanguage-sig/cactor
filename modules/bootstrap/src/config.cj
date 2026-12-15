/* CActor Bootstrap - 严格 TOML 子集解析与跨键校验。
 *
 * 只接受本文件列出的键；未知键、重复键、类型错误都带 "来源:行 键路径" 报错，不会静默忽略。
 * 解析完成即执行跨键规则，因此无效配置在创建任何系统或监听器之前失败。
 */
package cactor_bootstrap

import std.collection.*
import std.convert.*
import cactor_foundation.network.NetworkAddress

public class ConfigException <: Exception {
    public let path: String
    public init(path: String, message: String) {
        super(message)
        this.path = path
    }

    public func detail(): String {
        "${path}: ${message}"
    }
}

public enum TopologyMode <: ToString {
    | Local
    | Managed
    | Mesh
    | Federated

    public func toString(): String {
        match (this) {
            case Local => "local"
            case Managed => "managed"
            case Mesh => "mesh"
            case Federated => "federated"
        }
    }

    static func parse(text: String): Option<TopologyMode> {
        match (text) {
            case "local" => Some(Local)
            case "managed" => Some(Managed)
            case "mesh" => Some(Mesh)
            case "federated" => Some(Federated)
            case _ => None<TopologyMode>
        }
    }
}

/** 经校验的配置。字段只读；语义边界见 validate 注释。 */
public struct CactorConfig {
    public let schema: Int64
    public let mode: TopologyMode
    public let links: Array<String>
    public let listen: Option<NetworkAddress>
    public let requirePeerSubject: Bool
    public let consistency: Option<String>
    public let ownership: Option<String>
    public let maxActors: Int64
    public let certFile: Option<String>
    public let keyFile: Option<String>
    public let caFile: Option<String>
    /** 区域（managed / federated） */
    public let region: Option<String>
    /** 域（federated） */
    public let domain: Option<String>
    /** 发现方式（dns-srv / signed-seeds / kubernetes / kad ...） */
    public let discovery: Array<String>
    /** 引导种子 */
    public let seeds: Array<String>
    /** 目录适配器名（etcd / dht / memory ...），未安装时装配失败 */
    public let directory: Option<String>
    /** 期望副本数（分区复制） */
    public let replicas: Option<Int64>

    init(schema: Int64, mode: TopologyMode, links: Array<String>, listen: Option<NetworkAddress>,
        requirePeerSubject: Bool, consistency: Option<String>, ownership: Option<String>, maxActors: Int64,
        certFile: Option<String>, keyFile: Option<String>, caFile: Option<String>,
        region: Option<String>, domain: Option<String>, discovery: Array<String>, seeds: Array<String>,
        directory: Option<String>, replicas: Option<Int64>) {
        this.schema = schema
        this.mode = mode
        this.links = links
        this.listen = listen
        this.requirePeerSubject = requirePeerSubject
        this.consistency = consistency
        this.ownership = ownership
        this.maxActors = maxActors
        this.certFile = certFile
        this.keyFile = keyFile
        this.caFile = caFile
        this.region = region
        this.domain = domain
        this.discovery = discovery
        this.seeds = seeds
        this.directory = directory
        this.replicas = replicas
    }
}

func isSpace(b: UInt8): Bool { b == 32u8 || b == 9u8 || b == 13u8 }

func trimAscii(s: String): String {
    var start = 0
    var end = s.size
    while (start < end && isSpace(s[start])) { start++ }
    while (end > start && isSpace(s[end - 1])) { end-- }
    s[start..end]
}

/** 去掉引号外的 # 注释；不支持转义，路径中的 # 写在引号内即可 */
func stripComment(line: String): String {
    var quoted = false
    for (i in 0..line.size) {
        let c = line[i]
        if (c == 34u8) { quoted = !quoted }
        else if (c == 35u8 && !quoted) { return line[0..i] }
    }
    line
}

func parseQuoted(value: String, path: String): String {
    if (value.size < 2 || value[0] != 34u8 || value[value.size - 1] != 34u8) {
        throw ConfigException(path, "需要双引号字符串，实际为 ${value}")
    }
    let inner = value[1..(value.size - 1)]
    if (inner.contains("\"")) {
        throw ConfigException(path, "字符串不支持内嵌双引号")
    }
    inner
}

func parseStringArray(value: String, path: String): Array<String> {
    if (!value.startsWith("[") || !value.endsWith("]")) {
        throw ConfigException(path, "需要字符串数组，实际为 ${value}")
    }
    let body = value[1..(value.size - 1)]
    let out = ArrayList<String>()
    var i = 0
    while (true) {
        while (i < body.size && isSpace(body[i])) { i++ }
        if (i >= body.size) { break }
        if (body[i] != 34u8) { throw ConfigException(path, "数组元素必须是字符串") }
        let start = i
        i++
        while (i < body.size && body[i] != 34u8) { i++ }
        if (i >= body.size) { throw ConfigException(path, "数组字符串未闭合") }
        out.add(parseQuoted(body[start..(i + 1)], path))
        i++
        while (i < body.size && isSpace(body[i])) { i++ }
        if (i < body.size) {
            if (body[i] != 44u8) { throw ConfigException(path, "数组元素之间缺少逗号") }
            i++
        }
    }
    out.toArray()
}

func parseInt(value: String, path: String): Int64 {
    match (Int64.tryParse(value)) {
        case Some(n) => n
        case None => throw ConfigException(path, "需要整数，实际为 ${value}")
    }
}

func parseBool(value: String, path: String): Bool {
    match (value) {
        case "true" => true
        case "false" => false
        case _ => throw ConfigException(path, "需要 true 或 false，实际为 ${value}")
    }
}

let KNOWN_SECTIONS = ["topology", "transport", "security", "entity", "limits"]
let KNOWN_KEYS = ["schema", "topology.mode", "topology.region", "topology.domain",
    "topology.discovery", "topology.seeds", "topology.directory",
    "transport.links", "transport.listen",
    "security.require_peer_subject", "security.cert_file", "security.key_file", "security.ca_file",
    "entity.consistency", "entity.ownership", "entity.replicas", "limits.max_actors"]
let KNOWN_LINKS = ["tcp", "tcp-mtls"]
let KNOWN_CONSISTENCY = ["crdt", "single-writer"]
let KNOWN_OWNERSHIP = ["none", "directory-lease"]

/** 解析并校验；任何错误都抛 ConfigException，调用方拿不到半成品配置 */
public func parseConfig(text: String, source!: String = "<text>"): CactorConfig {
    let raw = HashMap<String, String>()
    let sections = HashSet<String>()
    var section = ""
    let lines = text.split("\n")
    for (index in 0..lines.size) {
        let lineNo = index + 1
        let line = trimAscii(stripComment(lines[index]))
        if (line.isEmpty()) { continue }
        let location = "${source}:${lineNo}"
        if (line.startsWith("[") && line.endsWith("]")) {
            let name = trimAscii(line[1..(line.size - 1)])
            if (!KNOWN_SECTIONS.contains(name)) {
                throw ConfigException("${location} ${name}", "未知配置段")
            }
            if (sections.contains(name)) {
                // 重复段：显式拒绝，不静默"再开一段"（否则同名键的归属会被悄悄改写）
                throw ConfigException("${location} ${name}", "重复配置段")
            }
            sections.add(name)
            section = name
            continue
        }
        let eq = match (line.indexOf("=")) {
            case Some(i) => i
            case None => throw ConfigException(location, "缺少 '='：${line}")
        }
        let key = trimAscii(line[0..eq])
        if (key.isEmpty()) { throw ConfigException(location, "非法键名：${key}") }
        for (i in 0..key.size) {
            let c = key[i]
            let ok = (c >= 97u8 && c <= 122u8) || (c >= 65u8 && c <= 90u8) || (c >= 48u8 && c <= 57u8) ||
                c == 95u8 || c == 46u8
            if (!ok) { throw ConfigException(location, "键名只允许字母、数字、下划线和点：${key}") }
        }
        let full = if (section.isEmpty()) { key } else { "${section}.${key}" }
        if (!KNOWN_KEYS.contains(full)) { throw ConfigException("${location} ${full}", "未知配置键") }
        if (raw.contains(full)) { throw ConfigException("${location} ${full}", "重复配置键") }
        raw[full] = trimAscii(line[(eq + 1)..])
    }
    func required(key: String): String {
        match (raw.get(key)) {
            case Some(v) => v
            case None => throw ConfigException("${source} ${key}", "缺少必需配置键")
        }
    }
    let schema = parseInt(required("schema"), "schema")
    if (schema != 1) { throw ConfigException("schema", "只支持 schema = 1，实际为 ${schema}") }
    let modeText = parseQuoted(required("topology.mode"), "topology.mode")
    let mode = match (TopologyMode.parse(modeText)) {
        case Some(m) => m
        case None => throw ConfigException("topology.mode", "未知模式 ${modeText}，可选 local/managed/mesh/federated")
    }
    let links = match (raw.get("transport.links")) {
        case Some(v) => parseStringArray(v, "transport.links")
        case None => Array<String>()
    }
    let listen = match (raw.get("transport.listen")) {
        case Some(v) =>
            let text = parseQuoted(v, "transport.listen")
            try {
                Some(NetworkAddress.parse(text))
            } catch (_: Exception) {
                throw ConfigException("transport.listen", "非法的 host:port：${text}")
            }
        case None => None<NetworkAddress>
    }
    let requirePeerSubject = match (raw.get("security.require_peer_subject")) {
        case Some(v) => parseBool(v, "security.require_peer_subject")
        case None => false
    }
    let consistency = match (raw.get("entity.consistency")) {
        case Some(v) => Some(parseQuoted(v, "entity.consistency"))
        case None => None<String>
    }
    let ownership = match (raw.get("entity.ownership")) {
        case Some(v) => Some(parseQuoted(v, "entity.ownership"))
        case None => None<String>
    }
    let maxActors = match (raw.get("limits.max_actors")) {
        case Some(v) => parseInt(v, "limits.max_actors")
        case None => 10000
    }
    let files = ("security.cert_file", "security.key_file", "security.ca_file")
    let certFile = match (raw.get("security.cert_file")) { case Some(v) => Some(parseQuoted(v, files[0])); case None => None<String> }
    let keyFile = match (raw.get("security.key_file")) { case Some(v) => Some(parseQuoted(v, files[1])); case None => None<String> }
    let caFile = match (raw.get("security.ca_file")) { case Some(v) => Some(parseQuoted(v, files[2])); case None => None<String> }
    let region = match (raw.get("topology.region")) {
        case Some(v) => Some(parseQuoted(v, "topology.region"))
        case None => None<String>
    }
    let domain = match (raw.get("topology.domain")) {
        case Some(v) => Some(parseQuoted(v, "topology.domain"))
        case None => None<String>
    }
    let discovery = match (raw.get("topology.discovery")) {
        case Some(v) => parseStringArray(v, "topology.discovery")
        case None => Array<String>()
    }
    let seeds = match (raw.get("topology.seeds")) {
        case Some(v) => parseStringArray(v, "topology.seeds")
        case None => Array<String>()
    }
    let directory = match (raw.get("topology.directory")) {
        case Some(v) => Some(parseQuoted(v, "topology.directory"))
        case None => None<String>
    }
    let replicas = match (raw.get("entity.replicas")) {
        case Some(v) => Some(parseInt(v, "entity.replicas"))
        case None => None<Int64>
    }
    let config = CactorConfig(schema, mode, links, listen, requirePeerSubject, consistency, ownership, maxActors,
        certFile, keyFile, caFile, region, domain, discovery, seeds, directory, replicas)
    validate(config)
    config
}

/** 跨键规则：冲突组合必须在装配前失败，不能等到建连或选主时才暴露 */
func validate(config: CactorConfig): Unit {
    if (config.maxActors <= 0) {
        throw ConfigException("limits.max_actors", "必须为正数")
    }
    for (link in config.links) {
        if (!KNOWN_LINKS.contains(link)) {
            throw ConfigException("transport.links", "未知连接类型 ${link}，可选 ${String.join(KNOWN_LINKS, delimiter: ", ")}")
        }
    }
    match (config.listen) {
        case Some(_) => if (config.links.size != 1) {
            throw ConfigException("transport.listen", "指定监听地址时必须恰好配置一种连接类型")
        }
        case None => if (!config.links.isEmpty()) {
            throw ConfigException("transport.links", "配置连接类型时必须同时指定 transport.listen")
        }
    }
    let tlsFiles = [config.certFile, config.keyFile, config.caFile]
    var tlsCount = 0
    for (f in tlsFiles) {
        if (f.isSome()) { tlsCount++ }
    }
    if (tlsCount != 0 && tlsCount != 3) {
        throw ConfigException("security", "cert_file、key_file、ca_file 必须同时配置")
    }
    if (!config.links.contains("tcp-mtls") && tlsCount != 0) {
        throw ConfigException("transport.links", "配置证书文件时必须使用 tcp-mtls")
    }
    if (config.links.contains("tcp-mtls") && tlsCount != 3) {
        throw ConfigException("security", "tcp-mtls 需要 cert_file、key_file、ca_file")
    }
    if (config.requirePeerSubject && (!config.links.contains("tcp-mtls") || config.listen.isNone())) {
        throw ConfigException("security.require_peer_subject", "要求证书主体时须监听并配置 tcp-mtls")
    }
    match (config.consistency) {
        case Some(c) => if (!KNOWN_CONSISTENCY.contains(c)) {
            throw ConfigException("entity.consistency", "未知一致性 ${c}，可选 ${String.join(KNOWN_CONSISTENCY, delimiter: ", ")}")
        }
        case None => ()
    }
    match (config.ownership) {
        case Some(o) => if (!KNOWN_OWNERSHIP.contains(o)) {
            throw ConfigException("entity.ownership", "未知所有权 ${o}，可选 ${String.join(KNOWN_OWNERSHIP, delimiter: ", ")}")
        }
        case None => ()
    }
    if (isValue(config.consistency, "single-writer") && isValue(config.ownership, "none")) {
        throw ConfigException("entity", "single-writer 必须配置 directory-lease，不能用 none")
    }
    if (modeIs(config.mode, TopologyMode.Local)) {
        if (isValue(config.consistency, "single-writer") || isValue(config.ownership, "directory-lease")) {
            throw ConfigException("entity", "local 模式不支持单写租约，需要集群模式")
        }
    }
    if (modeIs(config.mode, TopologyMode.Mesh) && isValue(config.consistency, "single-writer")) {
        throw ConfigException("entity", "mesh 模式不支持 single-writer，需要目录租约（W06）")
    }
    // 副本数：只在分区复制下有意义，且必须为正
    match (config.replicas) {
        case Some(r) =>
            if (r <= 0) {
                throw ConfigException("entity.replicas", "必须为正数，实际为 ${r}")
            }
            if (!isValue(config.consistency, "crdt")) {
                throw ConfigException("entity.replicas", "只有 crdt 一致性支持副本数")
            }
        case None => ()
    }
    // 拓扑专属键：不在该模式下出现就拒绝（不静默忽略）
    validateTopologyKeys(config)
}

/**
 * 各拓扑的必填 / 禁用键。
 *
 * 计划 §5：managed 用权威目录与单写租约；mesh 无权威目录（最终一致、ownership=none）；
 * federated 有区域与域归属。这三条各自需要/禁止的键在这里显式校验。
 */
func validateTopologyKeys(config: CactorConfig): Unit {
    let isLocal = modeIs(config.mode, TopologyMode.Local)
    let isManaged = modeIs(config.mode, TopologyMode.Managed)
    let isMesh = modeIs(config.mode, TopologyMode.Mesh)
    let isFederated = modeIs(config.mode, TopologyMode.Federated)

    // 区域：managed / federated 需要；其它模式禁止
    if (config.region.isSome() && !isManaged && !isFederated) {
        throw ConfigException("topology.region", "只有 managed / federated 模式有区域")
    }
    if ((isManaged || isFederated) && config.region.isNone()) {
        throw ConfigException("topology.region", "${config.mode.toString()} 模式必须配置区域")
    }
    // 域：只有 federated 有
    if (config.domain.isSome() && !isFederated) {
        throw ConfigException("topology.domain", "只有 federated 模式有域")
    }
    if (isFederated && config.domain.isNone()) {
        throw ConfigException("topology.domain", "federated 模式必须配置域")
    }
    // 目录：managed / federated 需要权威目录；mesh 用 dht（也走目录适配器）
    if (!isLocal && config.directory.isNone()) {
        throw ConfigException("topology.directory", "${config.mode.toString()} 模式必须配置目录适配器")
    }
    if (isLocal && config.directory.isSome()) {
        throw ConfigException("topology.directory", "local 模式不配置目录")
    }
    // 发现：mesh / federated 用；managed 用 dns-srv 等
    if (isLocal && (!config.discovery.isEmpty() || !config.seeds.isEmpty())) {
        throw ConfigException("topology.discovery", "local 模式不配置发现与种子")
    }
    // mesh：目录不能是权威目录型的 etcd（mesh 没有权威服务）
    if (isMesh) {
        match (config.directory) {
            case Some(d) =>
                if (d == "etcd") {
                    throw ConfigException("topology.directory", "mesh 模式没有权威目录，不能用 etcd")
                }
            case None => ()
        }
        // mesh 的一致性模型是 CRDT，ownership 必须为 none
        if (config.ownership.isSome() && !isValue(config.ownership, "none")) {
            throw ConfigException("entity.ownership", "mesh 模式只支持 ownership=none")
        }
    }
    // managed：单写需要目录租约
    if (isManaged && isValue(config.consistency, "single-writer") && !isValue(config.ownership, "directory-lease")) {
        throw ConfigException("entity.ownership", "managed 模式的 single-writer 需要 directory-lease")
    }
}

func isValue(value: Option<String>, expected: String): Bool {
    match (value) {
        case Some(v) => v == expected
        case None => false
    }
}

func modeIs(value: TopologyMode, expected: TopologyMode): Bool {
    match ((value, expected)) {
        case (Local, Local) => true
        case (Managed, Managed) => true
        case (Mesh, Mesh) => true
        case (Federated, Federated) => true
        case _ => false
    }
}
