/*
 * CActor Platform.MCP - 入口加固（P1-13）
 *
 * 本库不内置 TLS：非回环地址即明文过网。这里验证：
 *   - `McpServer.servesPlaintext` 正确区分回环/非回环（start 依据它记明文告警）；
 *   - `RateLimitPolicy.strict()` 预设可用：窗口内 100 次放行、第 101 次拒绝、下一窗口恢复；
 *   - 配置 `McpTls` 后，真实 HTTPS 客户端（信任测试 CA）可完成 MCP 握手与工具列表；
 *     明文 HTTP 客户端无法与 TLS 服务通信（不会降级）。
 */
package cactor_tests.unit.platform.mcp

import std.io.{StringReader}
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import stdx.encoding.json.*
import stdx.net.http.*
import stdx.net.tls.{TlsClientConfig}
import stdx.net.tls.common.{CertificateVerifyMode, TlsVersion}
import stdx.crypto.x509.{X509Certificate, VerifyOption}
import stdx.crypto.common.{Certificate}
import cactor_core.typed.{TypedPromise}
import cactor_platform.mcp.*
import cactor_platform.limit.*
import cactor_tests.unit.remote_semantics.{TEST_TLS_CA, TEST_TLS_NODE_CERT, TEST_TLS_NODE_KEY}

/** 信任给定 CA 的 TLS 客户端配置（与 remote 的 TrustedCaVerifier 同源思路，绕过主机名匹配） */
func mcpTrustedClientTls(caPem: String): TlsClientConfig {
    let roots = X509Certificate.decodeFromPem(caPem)
    let check: (Array<Certificate>) -> Bool = { chain =>
        if (chain.isEmpty()) {
            false
        } else {
            var opt = VerifyOption()
            opt.roots = roots
            opt.time = DateTime.now()
            let xs = Array<X509Certificate>(chain.size, { i =>
                match (chain[i] as X509Certificate) {
                    case Some(c) => c
                    case None => throw IllegalArgumentException("链中含非 X509 证书")
                }
            })
            opt.intermediates = xs[1..]
            try {
                xs[0].verify(opt)
                true
            } catch (_: Exception) {
                false
            }
        }
    }
    var cc = TlsClientConfig()
    cc.supportedVersions = [TlsVersion.V1_3]
    cc.verifyMode = CertificateVerifyMode.CustomVerify(check)
    cc
}

@Test
public class McpHardeningTest {
    @TestCase
    public func servesPlaintextClassifiesAddresses(): Unit {
        @Expect(McpServer.servesPlaintext("0.0.0.0"), true)
        @Expect(McpServer.servesPlaintext("192.168.1.10"), true)
        @Expect(McpServer.servesPlaintext("::"), true)
        @Expect(McpServer.servesPlaintext("127.0.0.1"), false)
        @Expect(McpServer.servesPlaintext("localhost"), false)
        @Expect(McpServer.servesPlaintext("::1"), false)
        @Expect(McpServer.servesPlaintext("[::1]"), false)
    }

    @TestCase
    public func strictPresetLimitsPerSecond(): Unit {
        let policy = RateLimitPolicy.strict()
        @Expect(policy.limit, 100)
        @Expect(policy.windowMillis, 1000)
        @Expect(policy.maxKeys, 100_000)

        let clock = Array<Int64>(1, repeat: 1_000)
        let limiter = RateLimiter(policy, clock: { => clock[0] })
        var allowed = 0
        for (_ in 0..100) {
            if (limiter.tryAcquire("caller").allowed) {
                allowed++
            }
        }
        @Expect(allowed, 100)
        @Expect(limiter.tryAcquire("caller").allowed, false)
        // 下一窗口恢复
        clock[0] = clock[0] + 1000
        @Expect(limiter.tryAcquire("caller").allowed, true)
    }

    /** P1-13：配置 McpTls 后真实 HTTPS 往返成功（握手 + 工具列表），并确认已标记需要 TLS */
    @TestCase
    public func tlsServerServesOverHttps(): Unit {
        let tls = McpTls.fromPem(TEST_TLS_NODE_CERT, TEST_TLS_NODE_KEY)
        let provider = ScriptedToolProvider([ToolDescriptor("echo", "回显", TOOL_SCHEMA)],
            { name: String, args: String => TypedPromise<String>() })
        let server = McpServer(tls: Some(tls)).mount("/mcp", provider)
        @Expect(server.requiresTls(), true)
        let running = server.start()
        let client = ClientBuilder().noProxy().tlsConfig(mcpTrustedClientTls(TEST_TLS_CA))
            .readTimeout(Duration.second * 5).build()
        try {
            let listBody = mcpRpcBody(1, "tools/list", JsonObject())
            let resp = client.post("https://127.0.0.1:${running.port}/mcp", listBody)
            @Expect(resp.status, 200)
            let parsed = mcpParse(StringReader(resp.body).readToEnd())
            let tools = mcpResult(parsed).get("tools").getOrThrow().asArray()
            @Expect(tools.size(), 1)
            @Expect(tools[0].asObject().get("name").getOrThrow().asString().getValue(), "echo")
        } finally {
            client.close()
            running.close()
        }
    }

    /** P1-13：TLS 服务不接受明文 HTTP（不会静默降级） */
    @TestCase
    public func plaintextClientCannotTalkToTlsServer(): Unit {
        let tls = McpTls.fromPem(TEST_TLS_NODE_CERT, TEST_TLS_NODE_KEY)
        let provider = ScriptedToolProvider([ToolDescriptor("echo", "回显", TOOL_SCHEMA)],
            { name: String, args: String => TypedPromise<String>() })
        let running = McpServer(tls: Some(tls)).mount("/mcp", provider).start()
        let client = ClientBuilder().noProxy().readTimeout(Duration.second * 3).build()
        try {
            var failed = false
            try {
                let resp = client.post("http://127.0.0.1:${running.port}/mcp", mcpRpcBody(1, "tools/list", JsonObject()))
                // 明文到 TLS 端口：要么连接层报错，要么拿不到合法 200 + tools
                failed = resp.status != 200
            } catch (_: Exception) {
                failed = true
            }
            @Expect(failed, true)
        } finally {
            client.close()
            running.close()
        }
    }
}
