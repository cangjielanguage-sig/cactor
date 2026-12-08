/*
 * CActor Platform.MCP - HTTP 入口的 TLS 服务端配置（P1-13）
 *
 * 本库默认不内置 TLS：Bearer 令牌与工具载荷会明文过网。这里提供一个最小的 TLS 服务端封装，
 * 供 `McpServer(tls: McpTls.fromPemFiles(...))` 在库内直接终止 TLS，而不必强制外部网关。
 *
 * 只配置服务器证书（单向认证）；如需客户端证书（mTLS），在外部网关或自定义部署中处理。
 * 依赖 stdx（OpenSSL），与 remote 的 TLS 实现同源（stdx.net.tls）。
 */
package cactor_platform.mcp

import std.fs.*
import stdx.net.tls.{TlsServerConfig}
import stdx.net.tls.common.{TlsVersion}
import stdx.crypto.x509.{X509Certificate}
import stdx.crypto.keys.{GeneralPrivateKey}

/** MCP HTTP 入口的 TLS 服务端配置 */
public class McpTls {
    // 传给 stdx ServerBuilder.tlsConfig：TlsServerConfig 是 stdx.net.tls.common.TlsConfig 的子类型
    let serverConfig: TlsServerConfig

    init(serverConfig: TlsServerConfig) {
        this.serverConfig = serverConfig
    }

    /**
     * 从 PEM 文本创建：certificateChainPem 为本服务证书（可附中间证书，叶子在前），privateKeyPem 为 PKCS#8 私钥。
     * 仅启用 TLS 1.3。
     */
    public static func fromPem(certificateChainPem: String, privateKeyPem: String): McpTls {
        let chain = X509Certificate.decodeFromPem(certificateChainPem)
        if (chain.isEmpty()) {
            throw IllegalArgumentException("MCP TLS 证书链为空")
        }
        let key = GeneralPrivateKey.decodeFromPem(privateKeyPem)
        var sc = TlsServerConfig(chain, key)
        sc.supportedVersions = [TlsVersion.V1_3]
        McpTls(sc)
    }

    /** 从 PEM 文件创建（证书链文件 + 私钥文件） */
    public static func fromPemFiles(certificateChainFile: String, privateKeyFile: String): McpTls {
        let cert = String.fromUtf8(File.readFrom(certificateChainFile))
        let key = String.fromUtf8(File.readFrom(privateKeyFile))
        McpTls.fromPem(cert, key)
    }
}
