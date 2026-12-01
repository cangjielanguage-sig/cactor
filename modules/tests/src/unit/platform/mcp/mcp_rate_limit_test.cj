/*
 * CActor Platform.MCP - 可选限流（G1-12 / P1-14）
 *
 * 覆盖：
 *   1. 真实 HTTP：已鉴权按令牌 subject 计数，超限返回 429 且带 Retry-After；窗口过后恢复（注入时钟不 sleep）；
 *   2. 不同调用方（不同 subject）互不影响；
 *   3. 进程内 handleRequest 用 callerId 计数，未配置限流器时不限流。
 */
package cactor_tests.unit.platform.mcp

import std.convert.*
import std.io.{StringReader}
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import stdx.net.http.*
import cactor_platform.auth.*
import cactor_platform.limit.*
import cactor_platform.mcp.*

class McpManualClock {
    var now: Int64

    init(start: Int64) {
        this.now = start
    }

    func read(): Int64 {
        now
    }

    func advance(ms: Int64) {
        now += ms
    }
}

func mcpSubjectToken(subject: String): String {
    ScopedTokenCodec.issue(MCP_TEST_SECRET, subject, "/mcp", ["call"], ttlMillis: 3_600_000,
        nowMillis: DateTime.now().toUnixTimeStamp().toMilliseconds())
}

@Test
public class McpRateLimitTest {
    @TestCase
    public func httpRateLimitReturns429WithRetryAfterAndRecovers(): Unit {
        let clock = McpManualClock(1_000_000)
        let limiter = RateLimiter(RateLimitPolicy(2, 60_000), clock: { => clock.read() })
        let provider = CountingToolProvider()
        let server = McpServer(authGate: AuthGate(MCP_TEST_SECRET), rateLimiter: Some(limiter))
            .mount("/mcp", provider)
        let running = server.start()
        let client = ClientBuilder().noProxy().readTimeout(Duration.second * 5).build()
        try {
            let auth = Some("Bearer ${mcpToken("/mcp", ["call"], 3_600_000)}")
            let r1 = mcpSend(client, running.port, mcpEchoCall(1), auth)
            @Expect(r1.status, 200u16)
            let _ = StringReader(r1.body).readToEnd()
            let r2 = mcpSend(client, running.port, mcpEchoCall(2), auth)
            @Expect(r2.status, 200u16)
            let _ = StringReader(r2.body).readToEnd()

            let r3 = mcpSend(client, running.port, mcpEchoCall(3), auth)
            @Expect(r3.status, 429u16)
            let retryAfter = r3.headers.getFirst("retry-after") ?? ""
            @Expect(retryAfter.isEmpty(), false)
            @Expect(Int64.tryParse(retryAfter).getOrThrow() > 0, true)
            let _ = StringReader(r3.body).readToEnd()
            // 被限流的请求没有触达工具
            @Expect(provider.toolCalls.load(), 2)

            // 窗口过后恢复（注入时钟推进，不 sleep）
            clock.advance(60_000)
            let r4 = mcpSend(client, running.port, mcpEchoCall(4), auth)
            @Expect(r4.status, 200u16)
            let _ = StringReader(r4.body).readToEnd()
        } finally {
            client.close()
            running.close()
        }
    }

    @TestCase
    public func differentSubjectsAreCountedIndependently(): Unit {
        let clock = McpManualClock(2_000_000)
        let limiter = RateLimiter(RateLimitPolicy(1, 60_000), clock: { => clock.read() })
        let provider = CountingToolProvider()
        let server = McpServer(authGate: AuthGate(MCP_TEST_SECRET), rateLimiter: Some(limiter))
            .mount("/mcp", provider)
        let running = server.start()
        let client = ClientBuilder().noProxy().readTimeout(Duration.second * 5).build()
        try {
            let alice = Some("Bearer ${mcpSubjectToken("alice")}")
            let bob = Some("Bearer ${mcpSubjectToken("bob")}")
            @Expect(mcpSend(client, running.port, mcpEchoCall(1), alice).status, 200u16)
            let denied = mcpSend(client, running.port, mcpEchoCall(2), alice)
            @Expect(denied.status, 429u16)
            let _ = StringReader(denied.body).readToEnd()
            // bob 不受 alice 影响
            @Expect(mcpSend(client, running.port, mcpEchoCall(3), bob).status, 200u16)
        } finally {
            client.close()
            running.close()
        }
    }

    @TestCase
    public func inProcessHandleRequestRateLimitsByCallerId(): Unit {
        let clock = McpManualClock(3_000_000)
        let limiter = RateLimiter(RateLimitPolicy(1, 60_000), clock: { => clock.read() })
        let provider = CountingToolProvider()
        let server = McpServer(rateLimiter: Some(limiter)).mount("/mcp", provider)

        @Expect(server.handleRequest("/mcp", mcpEchoCall(1), callerId: Some("10.0.0.1")).status, 200u16)
        let denied = server.handleRequest("/mcp", mcpEchoCall(2), callerId: Some("10.0.0.1"))
        @Expect(denied.status, 429u16)
        @Expect(denied.retryAfterMillis > 0, true)
        // 另一个调用方不受影响
        @Expect(server.handleRequest("/mcp", mcpEchoCall(3), callerId: Some("10.0.0.2")).status, 200u16)

        // 未配置限流器：默认不启用，连续调用都放行
        let unlimited = McpServer().mount("/mcp", CountingToolProvider())
        @Expect(unlimited.handleRequest("/mcp", mcpEchoCall(4)).status, 200u16)
        @Expect(unlimited.handleRequest("/mcp", mcpEchoCall(5)).status, 200u16)
    }
}
