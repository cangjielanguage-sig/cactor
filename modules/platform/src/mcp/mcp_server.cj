/*
 * CActor Platform.MCP - MCP server（P5 / AR7）
 *
 * 只实现协议与调度，不做工具语义：
 *   initialize / notifications/initialized / ping / tools/list / tools/call
 *
 * 错误映射（可区分的三种形态，验收 mcpServerMapsErrorsExplicitly）：
 *   1. 未知工具 / 参数不是对象       → JSON-RPC -32602 invalid_params；
 *   2. 执行超时 / provider 抛异常    → JSON-RPC -32603 internal_error；
 *   3. 工具业务失败（McpToolBusinessException）→ 正常 result，content 里 isError=true。
 *
 * 传输：stdx.net.http（不新建 HTTP 栈）。`handleRequest(path, body)` 是带鉴权/限流/体积检查的单次处理（`handle` 为包内裸入口），
 * 便于嵌入式挂载与单测；`start()` 把挂载点注册到真实 HTTP server。
 *
 * 安全边界（G0-1）：
 *   - `handle(path, body)` 是进程内调用，调用方已在信任域内，不做鉴权与大小检查（兼容既有嵌入用法）；
 *   - 网络入口（`start` 注册的 HTTP 处理与 `handleRequest`）在配置了 `authGate` 时要求
 *     `Authorization: Bearer <scoped token>`：无票/坏票/过期 401，令牌不覆盖挂载路径或无 `call` scope 403，
 *     两种拒绝都不会调用 provider；
 *   - 请求体上限 `maxBodyBytes`（默认 4MB）：Content-Length 超限直接 413，分块传输按上限边读边截止，
 *     不会先把任意大的 body 读进内存再判断；
 *   - `start` 绑定非回环地址（如 0.0.0.0）且未配置鉴权时拒绝启动，除非显式
 *     `allowUnauthenticatedNonLoopback: true`——tools/call 等同远程执行，静默暴露到网络的代价远大于多写一个参数。
 *
 * 限流（G1-12 / P1-14）：构造时可选传入 `rateLimiter`（默认 None = 不启用）。启用后按调用方标识计数：
 * 已鉴权用令牌 subject，否则用对端地址；超限返回 429 并在 HTTP 响应头带 `Retry-After`（秒）。
 */
package cactor_platform.mcp

import std.collection.*
import std.io.{InputStream}
import std.sync.*
import std.time.*
import stdx.encoding.json.*
import stdx.log.{LogLevel}
import stdx.net.http.*
import cactor_core.typed.{TypedAskTimeoutException, TypedPromise}
import cactor_platform.auth.{AccessOp, AuthGate, AuthDecision}
import cactor_platform.limit.{RateLimiter}
import cactor_foundation.logging.{Logger, Logging}

let log_mcp_server: Logger = Logging.logger("cactor_platform.mcp.server")

/** HTTP 入口默认请求体上限：4MB，足够容纳正常的 JSON-RPC 调用，又不会被单个请求耗尽内存 */
public let MCP_DEFAULT_MAX_BODY_BYTES: Int64 = 4 * 1024 * 1024

/** 一次 HTTP 响应的状态与体（与框架无关，便于测试与嵌入式路由） */
public struct McpHttpResponse {
    public let status: UInt16
    public let body: String
    /** 429 时建议的等待毫秒数（>0 时 HTTP 入口写 Retry-After 头）；其余状态为 0 */
    public let retryAfterMillis: Int64

    public init(status: UInt16, body: String, retryAfterMillis!: Int64 = 0) {
        this.status = status
        this.body = body
        this.retryAfterMillis = retryAfterMillis
    }
}

/** 鉴权结果：rejection 非空表示拒绝响应；subject 是已鉴权的调用方（用于限流标识） */
struct McpAuthCheck {
    let rejection: Option<McpHttpResponse>
    let subject: Option<String>

    init(rejection: Option<McpHttpResponse>, subject: Option<String>) {
        this.rejection = rejection
        this.subject = subject
    }
}

/** 运行中的 MCP HTTP 服务：close 会关闭监听并等待后台 serve 结束 */
public class RunningMcpServer {
    public let port: UInt16
    private let server: Server
    private let worker: Future<Unit>

    init(server: Server, worker: Future<Unit>) {
        this.server = server
        this.worker = worker
        // port(0) 由系统分配：绑定发生在后台 serve() 里，这里等到实际端口可用
        let deadline = MonoTime.now() + Duration.second * 5
        while (server.port == 0 && MonoTime.now() < deadline) {
            sleep(Duration.millisecond)
        }
        this.port = server.port
    }

    public func close(): Unit {
        try {
            server.close()
        } catch (e: Exception) {
            ()
        }
        try {
            worker.get(Duration.second * 5)
        } catch (e: Exception) {
            ()
        }
    }
}

/**
 * MCP server：一个实例可挂多个路径，每个路径一个 `McpToolProvider`。
 *
 * ```cangjie
 * McpServer().mount("/mcp", provider).start()   // 阻塞由 stdx 内部管理
 * ```
 */
public class McpServer {
    private let lock = Mutex()
    private let providers = HashMap<String, McpToolProvider>()
    private let serverName: String
    private let serverVersion: String
    private let defaultTimeout: Duration
    private let authGate: Option<AuthGate>
    private let maxBodyBytes: Int64
    private let rateLimiter: Option<RateLimiter>
    private let tls: Option<McpTls>

    /**
     * @param authGate 网络入口的鉴权；None 表示不鉴权（此时 `start` 只允许绑回环地址，除非显式 opt-in）
     * @param maxBodyBytes 网络入口的请求体上限（字节），超限 413
     * @param rateLimiter 网络入口的可选限流器；None（默认）不启用
     * @param tls 网络入口的 TLS 配置（P1-13）；None（默认）为明文 HTTP，非回环绑定会在启动时 WARN
     */
    public init(serverName!: String = "cactor-mcp", serverVersion!: String = "1.3.0",
        defaultTimeout!: Duration = Duration.second * 30, authGate!: Option<AuthGate> = None,
        maxBodyBytes!: Int64 = MCP_DEFAULT_MAX_BODY_BYTES, rateLimiter!: Option<RateLimiter> = None,
        tls!: Option<McpTls> = None) {
        if (maxBodyBytes <= 0) {
            throw IllegalArgumentException("maxBodyBytes 必须为正数: ${maxBodyBytes}")
        }
        this.serverName = serverName
        this.serverVersion = serverVersion
        this.defaultTimeout = defaultTimeout
        this.authGate = authGate
        this.maxBodyBytes = maxBodyBytes
        this.rateLimiter = rateLimiter
        this.tls = tls
    }

    /** 是否启用 TLS（P1-13） */
    public func requiresTls(): Bool {
        tls.isSome()
    }

    /** 是否配置了网络入口鉴权 */
    public func requiresAuth(): Bool {
        authGate.isSome()
    }

    /**
     * 绑定该地址时是否会以明文 HTTP 对外服务（P1-13）：本库不内置 TLS，因此非回环地址即为明文。
     * 供集成方/部署检查判断"是否需要前置 TLS 网关"；`start` 在明文对外服务时也会记 WARN。
     */
    public static func servesPlaintext(address: String): Bool {
        !isLoopbackAddress(address)
    }

    /** 挂载工具提供方；path 必须以 '/' 开头（例如 "/mcp"） */
    public func mount(path: String, provider: McpToolProvider): McpServer {
        if (!path.startsWith("/")) {
            throw IllegalArgumentException("MCP 挂载路径必须以 '/' 开头: ${path}")
        }
        synchronized(lock) {
            providers[path] = provider
        }
        this
    }

    /** 单次 JSON-RPC 处理；未知路径返回 404（不是 JSON-RPC 错误） */
    internal func handle(path: String, body: String): McpHttpResponse {
        let provider = synchronized(lock) {
            providers.get(path)
        }
        match (provider) {
            case Some(p) => dispatch(p, body)
            case None => McpHttpResponse(404u16, "")
        }
    }

    /**
     * 网络入口的单次处理：先鉴权（401/403），再限流（429），再检查体积（413），通过后等同 `handle(path, body)`。
     * `authorization` 是 `Authorization` 头原文（`Bearer <token>`，也接受裸令牌）；未配置鉴权时忽略。
     * `callerId` 是调用方标识（嵌入式路由可传对端地址）；已鉴权时优先用令牌 subject。
     * 便于把 MCP 挂到其他 HTTP 框架时复用同一套检查。
     */
    public func handleRequest(path: String, body: String, authorization!: Option<String> = None,
        callerId!: Option<String> = None): McpHttpResponse {
        let auth = checkAuthDetailed(path, authorization)
        if (let Some(rejected) <- auth.rejection) {
            return rejected
        }
        if (let Some(rejected) <- checkRate(rateKey(auth.subject, callerId))) {
            return rejected
        }
        if (Int64(body.size) > maxBodyBytes) {
            return tooLarge()
        }
        handle(path, body)
    }

    /**
     * 启动真实 HTTP 服务（后台线程 serve），返回可关闭的句柄。
     * port 为 0 时由系统分配，句柄的 `port` 是实际端口。
     *
     * 绑定非回环地址且未配置 `authGate` 时抛 IllegalStateException；确实要在受信网络里裸奔
     * （例如前面另有网关做鉴权）时传 `allowUnauthenticatedNonLoopback: true`。
     */
    public func start(address!: String = "127.0.0.1", port!: UInt16 = 0,
        allowUnauthenticatedNonLoopback!: Bool = false): RunningMcpServer {
        if (authGate.isNone() && !isLoopbackAddress(address) && !allowUnauthenticatedNonLoopback) {
            throw IllegalStateException(
                "MCP server 拒绝在非回环地址 ${address} 上无鉴权启动：请配置 authGate，" +
                "或在确认前置网关已鉴权时显式传 allowUnauthenticatedNonLoopback: true")
        }
        // P1-13：未配置 TLS 且绑定非回环地址即明文过网。鉴权只保护"谁能调"，不保护"线上内容"，
        // 必须显式提醒运维开启 TLS（库内 tls 选项）或置于 TLS 网关之后（限流建议配 RateLimitPolicy.strict()）。
        if (tls.isNone() && servesPlaintext(address)) {
            log_mcp_server.warn("MCP server 在非回环地址 ${address} 上以明文 HTTP 提供服务（未配置 tls）：" +
                "Bearer 令牌与工具载荷将明文过网，请配置 McpTls 或置于 TLS 网关之后；建议配置 RateLimiter(RateLimitPolicy.strict())")
        }
        // 先校验再绑定端口：provider 为空时若先 build()，监听 socket 已经创建，抛异常无法释放（P1-27）
        if (synchronized(lock) { providers.size == 0 }) {
            throw IllegalStateException("MCP server 还没有挂载任何 provider")
        }
        var builder = ServerBuilder().addr(address).port(port)
        match (tls) {
            case Some(t) => builder = builder.tlsConfig(t.serverConfig)
            case None => ()
        }
        let server = builder.build()
        server.logger.level = LogLevel.OFF
        let me = this
        synchronized(lock) {
            for ((path, _) in providers) {
                server.distributor.register(path, { ctx => me.serveHttp(ctx, path) })
            }
        }
        let worker = spawn {
            server.serve()
        }
        RunningMcpServer(server, worker)
    }

    private func serveHttp(ctx: HttpContext, path: String): Unit {
        let resp = serveHttpInner(ctx, path)
        let builder = ctx.responseBuilder
            .status(resp.status)
            .header("Content-Type", "application/json")
        if (resp.status == 401u16) {
            builder.header("WWW-Authenticate", "Bearer")
        }
        if (resp.status == 429u16 && resp.retryAfterMillis > 0) {
            // Retry-After 用整秒，向上取整（HTTP 规范不接受小数）
            let seconds = (resp.retryAfterMillis + 999) / 1000
            builder.header("Retry-After", seconds.toString())
        }
        if (resp.status == 413u16 || resp.status == 429u16) {
            // 剩余 body 没读，连接不能复用
            builder.header("Connection", "close")
        }
        builder.body(resp.body)
    }

    private func serveHttpInner(ctx: HttpContext, path: String): McpHttpResponse {
        // 鉴权在读 body 之前：未鉴权的客户端连 body 都不该让我们读
        let auth = checkAuthDetailed(path, ctx.request.headers.getFirst("authorization"))
        if (let Some(rejected) <- auth.rejection) {
            return rejected
        }
        // 限流同样在读取 body 之前：已鉴权按 subject，否则按对端地址计数
        if (let Some(rejected) <- checkRate(rateKey(auth.subject, Some<String>(ctx.request.remoteAddr)))) {
            return rejected
        }
        if (let Some(declared) <- ctx.request.bodySize) {
            if (declared > maxBodyBytes) {
                return tooLarge()
            }
        }
        let bytes = match (readBounded(ctx.request.body, maxBodyBytes)) {
            case Some(b) => b
            case None => return tooLarge()
        }
        let body = try {
            String.fromUtf8(bytes)
        } catch (e: Exception) {
            // 非法 UTF-8 交给 JSON 解析报 -32700，与坏 JSON 同一种形态
            ""
        }
        handle(path, body)
    }

    /**
     * 鉴权：返回 (拒绝响应, 已鉴权的 subject)。未配置鉴权时总是放行且无 subject。
     * subject 用于限流标识（已鉴权按人计数，避免同一令牌换 IP 绕过限制）。
     */
    private func checkAuthDetailed(path: String, authorization: Option<String>): McpAuthCheck {
        let gate = match (authGate) {
            case Some(g) => g
            case None => return McpAuthCheck(None<McpHttpResponse>, None<String>)
        }
        // 整个挂载点按 call 授权：tools/list 也会暴露工具面，不单独放宽为 read
        match (gate.check(bearerToken(authorization), path, AccessOp.Call)) {
            case AuthDecision.Allowed(token) => McpAuthCheck(None<McpHttpResponse>, Some<String>(token.subject))
            case AuthDecision.Rejected(status, reason) =>
                McpAuthCheck(Some<McpHttpResponse>(McpHttpResponse(UInt16(status), errorBody(reason))),
                    None<String>)
        }
    }

    /** 限流标识：已鉴权按令牌 subject，否则按对端地址（嵌入式入口用 callerId） */
    private func rateKey(subject: Option<String>, callerId: Option<String>): String {
        match (subject) {
            case Some(s) => "sub:${s}"
            case None =>
                match (callerId) {
                    case Some(c) where !c.isEmpty() => "caller:${c}"
                    case _ => "caller:unknown"
                }
        }
    }

    /** 限流检查：返回 Some(429) 表示超限；未配置限流器时总是放行 */
    private func checkRate(key: String): Option<McpHttpResponse> {
        match (rateLimiter) {
            case Some(limiter) =>
                let decision = limiter.tryAcquire(key)
                if (!decision.allowed) {
                    Some<McpHttpResponse>(McpHttpResponse(429u16,
                        errorBody("请求过于频繁，请在 ${decision.retryAfterMillis}ms 后重试"),
                        retryAfterMillis: decision.retryAfterMillis))
                } else {
                    None<McpHttpResponse>
                }
            case None => None<McpHttpResponse>
        }
    }

    private func tooLarge(): McpHttpResponse {
        McpHttpResponse(413u16, errorBody("请求体超过上限 ${maxBodyBytes} 字节"))
    }

    private func dispatch(provider: McpToolProvider, body: String): McpHttpResponse {
        let parsed = parseObject(body)
        if (parsed.isNone()) {
            return McpHttpResponse(200u16, rpcError(None<JsonValue>, MCP_PARSE_ERROR, "JSON 解析失败"))
        }
        let request = parsed.getOrThrow()
        let id = request.get("id")
        // JSON-RPC 通知（无 id）不产生响应；MCP 的 notifications/initialized 走这里
        if (id.isNone()) {
            return McpHttpResponse(202u16, "")
        }
        let method = match (request.get("method")) {
            case Some(m: JsonString) => m.getValue()
            case _ => return McpHttpResponse(200u16, rpcError(id, MCP_INVALID_REQUEST, "缺少 method"))
        }
        var params = JsonObject()
        match (request.get("params")) {
            case Some(v) =>
                try {
                    params = v.asObject()
                } catch (e: JsonException) {
                    return McpHttpResponse(200u16, rpcError(id, MCP_INVALID_PARAMS, "params 必须是对象"))
                }
            case None => ()
        }
        match (method) {
            case "initialize" => McpHttpResponse(200u16, rpcResult(id, initializeResult()))
            case "ping" => McpHttpResponse(200u16, rpcResult(id, JsonObject()))
            case "tools/list" => handleList(provider, id)
            case "tools/call" => handleCall(provider, id, params)
            case _ => McpHttpResponse(200u16, rpcError(id, MCP_METHOD_NOT_FOUND, "未知方法: ${method}"))
        }
    }

    private func initializeResult(): JsonObject {
        let result = JsonObject()
        result.put("protocolVersion", JsonString(MCP_PROTOCOL_VERSION))
        let capabilities = JsonObject()
        capabilities.put("tools", JsonObject())
        result.put("capabilities", capabilities)
        let info = JsonObject()
        info.put("name", JsonString(serverName))
        info.put("version", JsonString(serverVersion))
        result.put("serverInfo", info)
        result
    }

    private func handleList(provider: McpToolProvider, id: Option<JsonValue>): McpHttpResponse {
        let tools = try {
            provider.list()
        } catch (e: Exception) {
            return McpHttpResponse(200u16, rpcError(id, MCP_INTERNAL_ERROR, "tools/list 失败: ${e.message}"))
        }
        var arr = JsonArray()
        for (t in tools) {
            arr = arr.add(descriptorJson(t))
        }
        let result = JsonObject()
        result.put("tools", arr)
        McpHttpResponse(200u16, rpcResult(id, result))
    }

    private func handleCall(provider: McpToolProvider, id: Option<JsonValue>, params: JsonObject): McpHttpResponse {
        var name = ""
        match (params.get("name")) {
            case Some(v) =>
                match (v) {
                    case s: JsonString => name = s.getValue()
                    case _ => return McpHttpResponse(200u16, rpcError(id, MCP_INVALID_PARAMS, "tools/call 的 name 必须是字符串"))
                }
            case None => return McpHttpResponse(200u16, rpcError(id, MCP_INVALID_PARAMS, "tools/call 缺少 name"))
        }
        // 未知工具必须明确拒绝，而不是交给 provider 猜
        var known = false
        let descriptors = try {
            provider.list()
        } catch (e: Exception) {
            return McpHttpResponse(200u16, rpcError(id, MCP_INTERNAL_ERROR, "tools/list 失败: ${e.message}"))
        }
        for (t in descriptors) {
            if (t.name == name) {
                known = true
            }
        }
        if (!known) {
            return McpHttpResponse(200u16, rpcError(id, MCP_INVALID_PARAMS, "未知工具: ${name}"))
        }
        let argsText = match (params.get("arguments")) {
            case Some(v) => v.toString()
            case None => "{}"
        }
        let ctx = McpCallContext(name, defaultTimeout)
        let promise = try {
            provider.call(name, argsText, ctx)
        } catch (e: Exception) {
            // 错误细节只进服务端日志：回给客户端具体异常可能泄露内部实现/路径（P1-27）
            log_mcp_server.error("tool ${name} 调用失败：${e}")
            return McpHttpResponse(200u16, rpcError(id, MCP_INTERNAL_ERROR, "工具 ${name} 执行失败（详见服务端日志）"))
        }
        let text = try {
            promise.get(defaultTimeout)
        } catch (e: TypedAskTimeoutException) {
            // P1-27：超时不只是失败 Promise——置位取消令牌，让工具在可中断点尽快退出，避免产生无效负载
            ctx.cancel()
            // 超时是执行层错误，不是工具业务失败
            return McpHttpResponse(200u16,
                rpcError(id, MCP_INTERNAL_ERROR, "工具 ${name} 超时（${defaultTimeout.toMilliseconds()}ms）"))
        } catch (e: McpToolBusinessException) {
            // 业务失败作为内容返回：协议成功、内容表示失败
            return McpHttpResponse(200u16, rpcResult(id, contentResult(e.detail, true)))
        } catch (e: Exception) {
            log_mcp_server.error("tool ${name} 执行异常：${e}")
            return McpHttpResponse(200u16, rpcError(id, MCP_INTERNAL_ERROR, "工具 ${name} 执行失败（详见服务端日志）"))
        }
        McpHttpResponse(200u16, rpcResult(id, contentResult(text, false)))
    }
}

/** 回环地址判定：只认字面量（不做 DNS 解析，避免解析结果与实际绑定不一致） */
func isLoopbackAddress(address: String): Bool {
    let a = address.trimAscii().toAsciiLower()
    a == "localhost" || a == "::1" || a == "[::1]" || a.startsWith("127.")
}

/** 取 Bearer 令牌；不带 Bearer 前缀时按裸令牌处理（校验失败自然是 401） */
func bearerToken(authorization: Option<String>): Option<String> {
    match (authorization) {
        case Some(raw) =>
            let text = raw.trimAscii()
            if (text.isEmpty()) {
                return None<String>
            }
            if (text.toAsciiLower().startsWith("bearer ")) {
                Some<String>(text[7..].trimAscii())
            } else {
                Some<String>(text)
            }
        case None => None<String>
    }
}

/**
 * 按上限读取：最多读 maxBytes + 1 个字节就停，超出返回 None。
 * 不能用 readToEnd——那会先把任意大小的 body 读进内存，上限形同虚设。
 */
func readBounded(input: InputStream, maxBytes: Int64): Option<Array<Byte>> {
    let out = ArrayList<Byte>()
    let buf = Array<Byte>(8192, repeat: 0)
    while (true) {
        let n = try {
            input.read(buf)
        } catch (e: Exception) {
            // 读失败（客户端断开等）按空 body 处理，后续得到解析错误而不是 500
            return Some<Array<Byte>>(Array<Byte>())
        }
        if (n <= 0) {
            break
        }
        if (Int64(out.size) + n > maxBytes) {
            return None<Array<Byte>>
        }
        out.add(all: buf[..n])
    }
    Some<Array<Byte>>(out.toArray())
}

func errorBody(message: String): String {
    let obj = JsonObject()
    obj.put("error", JsonString(message))
    obj.toString()
}

func parseObject(body: String): Option<JsonObject> {
    try {
        Some<JsonObject>(JsonValue.fromStr(body).asObject())
    } catch (e: JsonException) {
        None<JsonObject>
    }
}

func descriptorJson(t: ToolDescriptor): JsonObject {
    let obj = JsonObject()
    obj.put("name", JsonString(t.name))
    obj.put("description", JsonString(t.description))
    // schema 是使用方给的 JSON 文本；单个坏的 schema 不应让整个 tools/list 失败
    var schema: JsonValue = JsonObject()
    try {
        schema = JsonValue.fromStr(t.inputSchemaJson)
    } catch (e: JsonException) {
        schema = JsonObject()
    }
    obj.put("inputSchema", schema)
    obj
}

func contentResult(text: String, isError: Bool): JsonObject {
    let item = JsonObject()
    item.put("type", JsonString("text"))
    item.put("text", JsonString(text))
    var content = JsonArray()
    content = content.add(item)
    let result = JsonObject()
    result.put("content", content)
    if (isError) {
        result.put("isError", JsonBool(true))
    }
    result
}

func rpcResult(id: Option<JsonValue>, result: JsonValue): String {
    let obj = JsonObject()
    obj.put("jsonrpc", JsonString("2.0"))
    match (id) {
        case Some(v) => obj.put("id", v)
        case None => obj.put("id", JsonNull())
    }
    obj.put("result", result)
    obj.toString()
}

func rpcError(id: Option<JsonValue>, code: Int64, message: String): String {
    let error = JsonObject()
    error.put("code", JsonInt(code))
    error.put("message", JsonString(message))
    let obj = JsonObject()
    obj.put("jsonrpc", JsonString("2.0"))
    match (id) {
        case Some(v) => obj.put("id", v)
        case None => obj.put("id", JsonNull())
    }
    obj.put("error", error)
    obj.toString()
}
