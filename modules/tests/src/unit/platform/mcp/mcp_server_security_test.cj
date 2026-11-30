/*
 * CActor Platform.MCP - 网络入口安全（G0-1 / P0-1）
 *
 * 覆盖：
 *   1. 配置 AuthGate 后无票 / 坏票 / 过期票 401，路径或 scope 不符 403，且 provider 一次都不被调用；
 *      有效令牌正常处理；进程内 `handle(path, body)` 不受影响（嵌入式调用方已在信任域内）；
 *   2. 真实 HTTP：无 Authorization 头 401（带 WWW-Authenticate），带 Bearer 令牌 200；
 *   3. 请求体上限：Content-Length 超限与流式 body 超限都返回 413，provider 不被调用；
 *   4. 非回环地址且未配置鉴权时拒绝启动。
 */
package cactor_tests.unit.platform.mcp

import std.io.{ByteBuffer, StringReader}
import std.sync.*
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import stdx.encoding.json.*
import stdx.net.http.*
import cactor_core.typed.{TypedPromise}
import cactor_platform.auth.*
import cactor_platform.mcp.*

let MCP_TEST_SECRET = "mcp-test-secret"

func mcpNowMillis(): Int64 {
    DateTime.now().toUnixTimeStamp().toMilliseconds()
}

func mcpToken(actorPath: String, scopes: Array<String>, ttlMillis: Int64): String {
    ScopedTokenCodec.issue(MCP_TEST_SECRET, "tester", actorPath, scopes, ttlMillis: ttlMillis,
        nowMillis: mcpNowMillis())
}

/** 记录 list/call 次数的 provider：用来证明被拒绝的请求没有触达工具 */
class CountingToolProvider <: McpToolProvider {
    let listCalls = AtomicInt64(0)
    let toolCalls = AtomicInt64(0)

    public func list(): Array<ToolDescriptor> {
        listCalls.fetchAdd(1)
        [ToolDescriptor("echo", "回显", TOOL_SCHEMA)]
    }

    public func call(name: String, argsJson: String, ctx: McpCallContext): TypedPromise<String> {
        toolCalls.fetchAdd(1)
        let p = TypedPromise<String>()
        p.trySuccess("ok")
        p
    }

    func touched(): Int64 {
        listCalls.load() + toolCalls.load()
    }
}

func mcpEchoCall(id: Int64): String {
    let args = JsonObject()
    args.put("text", JsonString("hi"))
    mcpRpcBody(id, "tools/call", mcpCallParams("echo", args))
}

func mcpSend(client: Client, port: UInt16, body: String, authorization: Option<String>): HttpResponse {
    let builder = HttpRequestBuilder().url("http://127.0.0.1:${port}/mcp").post().body(body)
    if (let Some(auth) <- authorization) {
        builder.header("Authorization", auth)
    }
    client.send(builder.build())
}

@Test
public class McpServerSecurityTest {
    @TestCase
    public func mcpServerRejectsUnauthenticatedRequestsBeforeProvider(): Unit {
        let provider = CountingToolProvider()
        let server = McpServer(authGate: AuthGate(MCP_TEST_SECRET)).mount("/mcp", provider)
        @Expect(server.requiresAuth(), true)

        // 无票
        @Expect(server.handleRequest("/mcp", mcpEchoCall(1)).status, 401u16)
        @Expect(server.handleRequest("/mcp", mcpEchoCall(1), authorization: Some("")).status, 401u16)
        // 坏票：格式错误 / 篡改签名 / 不同密钥签发
        @Expect(server.handleRequest("/mcp", mcpEchoCall(2), authorization: Some("Bearer garbage")).status, 401u16)
        let good = mcpToken("/mcp", ["call"], 60_000)
        let tampered = good[..(good.size - 2)] + (if (good.endsWith("00")) { "11" } else { "00" })
        @Expect(server.handleRequest("/mcp", mcpEchoCall(3), authorization: Some("Bearer ${tampered}")).status, 401u16)
        let foreignToken = ScopedTokenCodec.issue("other-secret", "tester", "/mcp", ["call"], ttlMillis: 60_000,
            nowMillis: mcpNowMillis())
        @Expect(server.handleRequest("/mcp", mcpEchoCall(4), authorization: Some("Bearer ${foreignToken}")).status, 401u16)
        // 过期
        let expired = mcpToken("/mcp", ["call"], -1_000)
        @Expect(server.handleRequest("/mcp", mcpEchoCall(5), authorization: Some("Bearer ${expired}")).status, 401u16)
        // 身份有效但权限不符：路径不覆盖 / 缺 call scope → 403
        let otherPath = mcpToken("/admin", ["call"], 60_000)
        @Expect(server.handleRequest("/mcp", mcpEchoCall(6), authorization: Some("Bearer ${otherPath}")).status, 403u16)
        let readOnly = mcpToken("/mcp", ["read"], 60_000)
        @Expect(server.handleRequest("/mcp", mcpEchoCall(7), authorization: Some("Bearer ${readOnly}")).status, 403u16)
        // 以上拒绝都没有触达 provider
        @Expect(provider.touched(), 0)

        // 有效令牌（Bearer 前缀大小写不敏感，也接受裸令牌）
        let ok = server.handleRequest("/mcp", mcpEchoCall(8), authorization: Some("bearer ${good}"))
        @Expect(ok.status, 200u16)
        let content = mcpResult(mcpParse(ok.body)).get("content").getOrThrow().asArray()
        @Expect(content[0].asObject().get("text").getOrThrow().asString().getValue(), "ok")
        @Expect(server.handleRequest("/mcp", mcpEchoCall(9), authorization: Some(good)).status, 200u16)
        @Expect(provider.toolCalls.load(), 2)

        // 进程内调用路径保持兼容：不鉴权
        @Expect(server.handle("/mcp", mcpEchoCall(10)).status, 200u16)
    }

    @TestCase
    public func mcpServerRequiresBearerTokenOverHttp(): Unit {
        let provider = CountingToolProvider()
        let running = McpServer(authGate: AuthGate(MCP_TEST_SECRET)).mount("/mcp", provider).start()
        let client = ClientBuilder().noProxy().readTimeout(Duration.second * 5).build()
        try {
            let denied = mcpSend(client, running.port, mcpEchoCall(1), None)
            @Expect(denied.status, 401u16)
            @Expect(denied.headers.getFirst("www-authenticate") ?? "", "Bearer")
            let _ = StringReader(denied.body).readToEnd()
            let bad = mcpSend(client, running.port, mcpEchoCall(2), Some("Bearer nope"))
            @Expect(bad.status, 401u16)
            let _ = StringReader(bad.body).readToEnd()
            @Expect(provider.touched(), 0)

            let token = mcpToken("/mcp", ["call"], 60_000)
            let allowed = mcpSend(client, running.port, mcpEchoCall(3), Some("Bearer ${token}"))
            @Expect(allowed.status, 200u16)
            let result = mcpResult(mcpParse(StringReader(allowed.body).readToEnd()))
            @Expect(result.get("content").getOrThrow().asArray()[0].asObject().get("text").getOrThrow()
                .asString().getValue(), "ok")
            @Expect(provider.toolCalls.load(), 1)
        } finally {
            client.close()
            running.close()
        }
    }

    @TestCase
    public func mcpServerRejectsOversizedBodies(): Unit {
        let provider = CountingToolProvider()
        let server = McpServer(maxBodyBytes: 1024).mount("/mcp", provider)
        // 嵌入式入口同样按字节数判断
        @Expect(server.handleRequest("/mcp", "x" * 2048).status, 413u16)
        @Expect(provider.touched(), 0)

        let running = server.start()
        try {
            // 带 Content-Length 的超大 body：读之前就拒绝
            let client1 = ClientBuilder().noProxy().readTimeout(Duration.second * 5).build()
            let big = client1.post("http://127.0.0.1:${running.port}/mcp", "x" * 4096)
            @Expect(big.status, 413u16)
            client1.close()
            // 流式 body（可能无 Content-Length）：边读边按上限截止
            let client2 = ClientBuilder().noProxy().readTimeout(Duration.second * 5).build()
            let streamed = client2.post("http://127.0.0.1:${running.port}/mcp", ByteBuffer(("y" * 4096).toArray()))
            @Expect(streamed.status, 413u16)
            client2.close()
            @Expect(provider.touched(), 0)

            // 上限以内照常处理
            let client3 = ClientBuilder().noProxy().readTimeout(Duration.second * 5).build()
            let small = client3.post("http://127.0.0.1:${running.port}/mcp", mcpEchoCall(1))
            @Expect(small.status, 200u16)
            let _ = StringReader(small.body).readToEnd()
            client3.close()
            @Expect(provider.toolCalls.load(), 1)
        } finally {
            running.close()
        }
    }

    @TestCase
    public func mcpServerRefusesNonLoopbackBindWithoutAuth(): Unit {
        let server = McpServer().mount("/mcp", CountingToolProvider())
        for (address in ["0.0.0.0", "::", "192.168.1.10"]) {
            var refused = false
            try {
                let running = server.start(address: address)
                running.close()
            } catch (e: IllegalStateException) {
                refused = e.message.contains("authGate")
            }
            @Expect(refused, true)
        }
        // 回环地址照常启动
        let local = server.start(address: "127.0.0.1")
        @Expect(local.port > 0, true)
        local.close()
    }

    @TestCase
    public func mcpServerRejectsNonPositiveBodyLimit(): Unit {
        var rejected = false
        try {
            let _ = McpServer(maxBodyBytes: 0)
        } catch (e: IllegalArgumentException) {
            rejected = true
        }
        @Expect(rejected, true)
    }
}
