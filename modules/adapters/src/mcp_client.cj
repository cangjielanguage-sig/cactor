/*
 * CActor Adapters - MCP client 适配器（计划 20261213 §5）
 *
 * 只做协议适配与调用映射，不定义工具实现/工具注册表/Agent loop：
 *   - 以 `McpTransport` 抽象传输，提供 `McpServerTransport`（本地 cactor_platform.mcp.McpServer
 *     stub，无需真实网络与外部凭据）；
 *   - 远端 `tools/list` 返回的工具描述是**不可信数据**：不能自行授权。`callTool` 必须显式传入
 *     `ToolAuthorizer`，未授权工具直接拒绝且不发送请求；
 *   - 调用上下文里的上游令牌（`callerToken`）**绝不转发**给下游：请求头只携带客户端自身为
 *     该传输配置的凭据；
 *   - 错误形态与 platform MCP server 对齐：JSON-RPC error → `McpRpcException(code)`，
 *     业务失败（result.isError=true）→ 返回 `McpToolCallResult.isError=true`。
 */
package cactor_adapters

import std.collection.*
import std.sync.*
import cactor_platform.mcp.{McpServer, McpHttpResponse}

/** MCP 客户端异常基类 */
public open class McpClientException <: Exception {
    public init(message: String) {
        super(message)
    }
}

/** 协议/响应格式错误 */
public class McpProtocolException <: McpClientException {
    public init(message: String) {
        super(message)
    }
}

/** JSON-RPC 错误响应 */
public class McpRpcException <: McpClientException {
    public let code: Int64

    public init(code: Int64, message: String) {
        super("MCP JSON-RPC 错误 ${code}: ${message}")
        this.code = code
    }
}

/** 工具未被授权（远端描述不能自行授权） */
public class McpToolForbiddenException <: McpClientException {
    public init(toolName: String, reason: String) {
        super("工具 ${toolName} 未授权：${reason}")
    }
}

/** 工具参数不是合法 JSON 对象 */
public class McpToolArgumentException <: McpClientException {
    public init(message: String) {
        super(message)
    }
}

/** 传输失败（非 200 状态） */
public class McpTransportException <: McpClientException {
    public init(status: Int64, message: String) {
        super("MCP 传输失败 HTTP ${status}: ${message}")
    }
}

/** 一次 MCP 传输请求（body + 客户端显式构造的 headers） */
public class McpWireRequest <: ToString {
    public let body: String
    public let headers: HashMap<String, String>

    public init(body: String, headers!: HashMap<String, String> = HashMap<String, String>()) {
        this.body = body
        this.headers = headers
    }

    public func toString(): String {
        "McpWireRequest(headers=${headers.size} bodyBytes=${body.size})"
    }
}

/** 一次 MCP 传输响应 */
public class McpWireResponse <: ToString {
    public let status: Int64
    public let body: String

    public init(status: Int64, body: String) {
        this.status = status
        this.body = body
    }

    public func toString(): String {
        "McpWireResponse(${status} ${body.size}B)"
    }
}

/** MCP 传输抽象（HTTP/stdio/本地 stub 等由实现提供） */
public interface McpTransport {
    func send(path: String, request: McpWireRequest): McpWireResponse
}

/** 本地 stub 传输：直接调用 platform 的 `McpServer.handleRequest`（不经过网络） */
public class McpServerTransport <: McpTransport {
    private let server: McpServer

    public init(server: McpServer) {
        this.server = server
    }

    public func send(path: String, request: McpWireRequest): McpWireResponse {
        let auth = request.headers.get("Authorization")
        let resp: McpHttpResponse = server.handleRequest(path, request.body, authorization: auth)
        McpWireResponse(Int64(resp.status), resp.body)
    }
}

/** 可记录请求的传输包装（测试/审计用：验证不转发上游令牌、未授权不发送） */
public class RecordingMcpTransport <: McpTransport {
    private let inner: McpTransport
    private let mutex = Mutex()
    private let requests = ArrayList<McpWireRequest>()

    public init(inner: McpTransport) {
        this.inner = inner
    }

    public func send(path: String, request: McpWireRequest): McpWireResponse {
        synchronized(mutex) {
            requests.add(request)
        }
        inner.send(path, request)
    }

    public func recorded(): Array<McpWireRequest> {
        synchronized(mutex) { requests.toArray() }
    }

    public func count(): Int64 {
        synchronized(mutex) { requests.size }
    }
}

/** 工具授权器（由使用方提供策略；客户端的工具描述不参与授权判断） */
public interface ToolAuthorizer {
    func authorize(toolName: String, argsJson: String): Bool
}

/** 白名单授权器：只允许显式列出的工具名 */
public class AllowListAuthorizer <: ToolAuthorizer {
    private let allowed: Array<String>

    public init(allowed: Array<String>) {
        this.allowed = allowed
    }

    public func authorize(toolName: String, argsJson: String): Bool {
        allowed.contains(toolName)
    }
}

/** 一次调用的租户与主体上下文；`callerToken` 仅用于审计，绝不转发 */
public class ToolCallContext <: ToString {
    public let tenant: String
    public let subject: String
    public let callerToken: Option<String>

    public init(tenant: String, subject: String, callerToken!: Option<String> = None<String>) {
        if (tenant.isEmpty() || subject.isEmpty()) {
            throw McpToolArgumentException("tenant / subject 不能为空")
        }
        this.tenant = tenant
        this.subject = subject
        this.callerToken = callerToken
    }

    public func toString(): String {
        "ToolCallContext(${tenant}/${subject})"
    }
}

/** 远端工具描述（不可信数据：仅用于展示/选择，不授权） */
public class McpToolInfo <: ToString {
    public let name: String
    public let description: String
    public let inputSchemaJson: String

    public init(name: String, description: String, inputSchemaJson: String) {
        this.name = name
        this.description = description
        this.inputSchemaJson = inputSchemaJson
    }

    public func toString(): String {
        "McpToolInfo(${name})"
    }
}

/** 服务端初始化结果 */
public class McpClientInfo <: ToString {
    public let protocolVersion: String
    public let serverName: String
    public let serverVersion: String
    public let toolsSupported: Bool

    public init(protocolVersion: String, serverName: String, serverVersion: String, toolsSupported: Bool) {
        this.protocolVersion = protocolVersion
        this.serverName = serverName
        this.serverVersion = serverVersion
        this.toolsSupported = toolsSupported
    }

    public func toString(): String {
        "McpClientInfo(${serverName} ${serverVersion} protocol=${protocolVersion})"
    }
}

/** 工具调用结果（isError=true 表示业务失败内容，不是协议错误） */
public class McpToolCallResult <: ToString {
    public let text: String
    public let isError: Bool

    public init(text: String, isError: Bool) {
        this.text = text
        this.isError = isError
    }

    public func toString(): String {
        "McpToolCallResult(isError=${isError} ${text})"
    }
}

/**
 * MCP 客户端：initialize / tools/list / tools/call。
 *
 * `localCredential` 是客户端自身为当前传输配置的凭据（如 `Authorization: Bearer ...`），
 * 与调用上下文中的上游令牌无关；下游请求头只从这里生成。
 */
public class McpClient <: ToString {
    private let transport: McpTransport
    private let path: String
    private let clientName: String
    private let clientVersion: String
    private let localCredential: Option<String>
    private let mutex = Mutex()
    private var nextId: Int64 = 1

    public init(transport: McpTransport, path!: String = "/mcp", clientName!: String = "cactor-client",
        clientVersion!: String = "1.3.0", localCredential!: Option<String> = None<String>) {
        if (!path.startsWith("/")) {
            throw McpProtocolException("MCP path 必须以 '/' 开头: ${path}")
        }
        this.transport = transport
        this.path = path
        this.clientName = clientName
        this.clientVersion = clientVersion
        this.localCredential = localCredential
    }

    private func allocId(): Int64 {
        synchronized(mutex) {
            let id = nextId
            nextId++
            id
        }
    }

    private func headers(): HashMap<String, String> {
        let h = HashMap<String, String>()
        h["Content-Type"] = "application/json"
        match (localCredential) {
            case Some(c) => h["Authorization"] = "Bearer ${c}"
            case None => ()
        }
        h
    }

    private func rpcRequest(method: String, params: JsonNode): String {
        JsonNode.JObj([
            ("jsonrpc", JsonNode.JStr("2.0")),
            ("id", JsonNode.JInt(allocId())),
            ("method", JsonNode.JStr(method)),
            ("params", params)
        ]).encode()
    }

    private func parseResponse(response: McpWireResponse): JsonNode {
        if (response.status != 200) {
            throw McpTransportException(response.status, response.body)
        }
        let root = try {
            JsonNode.parse(response.body)
        } catch (e: JsonFormatException) {
            throw McpProtocolException("MCP 响应不是合法 JSON: ${e.message}")
        }
        match (root.get("error")) {
            case Some(err) =>
                let code = match (jget(err, "code").asInt()) {
                    case Some(n) => n
                    case None => -32603
                }
                let message = match (jget(err, "message").asString()) {
                    case Some(s) => s
                    case None => "未知错误"
                }
                throw McpRpcException(code, message)
            case None => ()
        }
        match (root.get("result")) {
            case Some(r) => r
            case None => throw McpProtocolException("MCP 响应缺少 result")
        }
    }

    /**
     * 初始化握手（initialize + notifications/initialized 通知）。
     * 协议版本由服务端返回；客户端不假设服务端能力，按返回的 capabilities 判断工具支持。
     */
    public func initialize(): McpClientInfo {
        let params = JsonNode.JObj([
            ("protocolVersion", JsonNode.JStr("2024-11-05")),
            ("capabilities", JsonNode.JObj([])),
            ("clientInfo", JsonNode.JObj([
                ("name", JsonNode.JStr(clientName)),
                ("version", JsonNode.JStr(clientVersion))
            ]))
        ])
        let resp = transport.send(path, McpWireRequest(rpcRequest("initialize", params), headers: headers()))
        let result = parseResponse(resp)
        let version = match (jget(result, "protocolVersion").asString()) {
            case Some(s) => s
            case None => throw McpProtocolException("initialize 响应缺少 protocolVersion")
        }
        var serverName = ""
        var serverVersion = ""
        match (result.get("serverInfo")) {
            case Some(info) =>
                serverName = jstr(info, "name")
                serverVersion = jstr(info, "version")
            case None => ()
        }
        let toolsSupported = match (result.get("capabilities")) {
            case Some(caps) => caps.get("tools").isSome()
            case None => false
        }
        // 通知（无 id），server 返回 202 空体；失败视为握手失败
        let note = JsonNode.JObj([
            ("jsonrpc", JsonNode.JStr("2.0")),
            ("method", JsonNode.JStr("notifications/initialized"))
        ]).encode()
        let noteResp = transport.send(path, McpWireRequest(note, headers: headers()))
        if (noteResp.status != 202 && noteResp.status != 200) {
            throw McpTransportException(noteResp.status, "notifications/initialized 未被接受")
        }
        McpClientInfo(version, serverName, serverVersion, toolsSupported)
    }

    /** 列出远端工具描述（不可信：不授权） */
    public func listTools(): Array<McpToolInfo> {
        let resp = transport.send(path,
            McpWireRequest(rpcRequest("tools/list", JsonNode.JObj([])), headers: headers()))
        let result = parseResponse(resp)
        let arr = match (jget(result, "tools").asArray()) {
            case Some(a) => a
            case None => throw McpProtocolException("tools/list 响应缺少 tools 数组")
        }
        let out = ArrayList<McpToolInfo>()
        for (item in arr) {
            let name = match (jget(item, "name").asString()) {
                case Some(s) where !s.isEmpty() => s
                case _ => throw McpProtocolException("tools/list 条目缺少 name")
            }
            let desc = jstr(item, "description")
            let schema = jget(item, "inputSchema").encode()
            out.add(McpToolInfo(name, desc, schema))
        }
        out.toArray()
    }

    /**
     * 调用工具：先由调用方策略（authorizer）授权，再发送。
     * 未授权时直接抛 `McpToolForbiddenException`，**不发送任何请求**。
     */
    public func callTool(toolName: String, argsJson: String, authorizer: ToolAuthorizer,
        context: ToolCallContext): McpToolCallResult {
        if (toolName.isEmpty()) {
            throw McpToolArgumentException("toolName 不能为空")
        }
        let args = try {
            JsonNode.parse(argsJson)
        } catch (e: JsonFormatException) {
            throw McpToolArgumentException("工具参数不是合法 JSON: ${e.message}")
        }
        if (!jisObject(args)) {
            throw McpToolArgumentException("工具参数必须是 JSON 对象")
        }
        if (!authorizer.authorize(toolName, argsJson)) {
            throw McpToolForbiddenException(toolName, "策略未授权（远端工具描述不能自行授权）")
        }
        let params = JsonNode.JObj([
            ("name", JsonNode.JStr(toolName)),
            ("arguments", args)
        ])
        // 注意：headers() 只来自客户端自身 localCredential；context.callerToken 不参与构造，
        // 避免把上游令牌原样转发给下游。
        let _ = context
        let resp = transport.send(path, McpWireRequest(rpcRequest("tools/call", params), headers: headers()))
        let result = parseResponse(resp)
        var text = ""
        var isError = false
        match (result.get("content")) {
            case Some(v) =>
                match (v.asArray()) {
                    case Some(items) =>
                        let sb = StringBuilder()
                        for (item in items) {
                            match (jget(item, "type").asString()) {
                                case Some("text") =>
                                    sb.append(jstr(item, "text"))
                                case _ => ()
                            }
                        }
                        text = sb.toString()
                    case None => throw McpProtocolException("tools/call 的 content 不是数组")
                }
            case None => ()
        }
        match (result.get("isError")) {
            case Some(v) =>
                match (v.asBool()) {
                    case Some(b) => isError = b
                    case None => ()
                }
            case None => ()
        }
        McpToolCallResult(text, isError)
    }

    public func toString(): String {
        "McpClient(${path})"
    }
}
