/*
 * CActor Bootstrap - W04 组合配置与生命周期验收。
 *
 * 解析：未知键、重复键、类型错误、冲突组合都带键路径失败。
 * 装配：未实现模式显式报错；缺 provider、证书不存在在监听前失败。
 * 生命周期：错误配置不占端口，start/close 可重复调用，关闭后端口可被重用。
 */
package cactor_tests.unit.bootstrap

import std.sync.*
import std.net.{TcpSocket, TcpServerSocket, IPSocketAddress}
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_bootstrap.*
import cactor_foundation.network.NetworkAddress
import cactor_testkit.awaitCondition

let LOCAL_DOC = """
schema = 1
[topology]
mode = "local"
[transport]
links = ["tcp"]
listen = "127.0.0.1:0"
[limits]
max_actors = 64
"""

func portFree(port: Int32): Bool {
    let probe = try {
        let s = TcpServerSocket(bindAt: UInt16(port))
        s.bind()
        s.close()
        true
    } catch (_: Exception) {
        false
    }
    probe
}

func expectConfig(text: String, fragment: String): Unit {
    var message = ""
    try {
        let _ = parseConfig(text, source: "test.toml")
    } catch (e: ConfigException) {
        message = e.detail()
    }
    @Expect(message.contains(fragment), true)
}

@Test
public class ConfigAssemblyTest {
    @TestCase
    public func strictParserRejectsUnknownAndMalformed(): Unit {
        @Expect(parseConfig(LOCAL_DOC).mode.toString(), "local")
        expectConfig(LOCAL_DOC + "\n[extra]\nx = 1\n", "未知配置段")
        expectConfig(LOCAL_DOC + "\ntypo = 1\n", "未知配置键")
        expectConfig(LOCAL_DOC.replace("max_actors = 64", "max_actors = 64\nmax_actors = 65"), "重复配置键")
        expectConfig(LOCAL_DOC.replace("max_actors = 64", "max_actors = many"), "需要整数")
        expectConfig(LOCAL_DOC.replace("max_actors = 64", "max_actors = 0"), "必须为正数")
        expectConfig(LOCAL_DOC.replace("schema = 1", "schema = 2"), "只支持 schema = 1")
        expectConfig(LOCAL_DOC.replace("mode = \"local\"", "mode = \"galaxy\""), "未知模式")
        // 行号随来源保留，定位不靠猜
        expectConfig("\n\nbad = 1\n" + LOCAL_DOC, "test.toml:3 bad")
        // 注释与空行不参与键解析
        @Expect(parseConfig("# 注释\n\n" + LOCAL_DOC + "\n# tail\n").schema, 1)
    }

    @TestCase
    public func conflictingCombinationsFailBeforeAssembly(): Unit {
        let base = LOCAL_DOC
        expectConfig(base.replace("links = [\"tcp\"]", "links = [\"quic\"]"), "未知连接类型")
        expectConfig(base.replace("links = [\"tcp\"]", "links = []"), "必须恰好配置一种连接类型")
        expectConfig(base.replace("mode = \"local\"", "mode = \"mesh\"") + "\n[entity]\nconsistency = \"single-writer\"\n",
            "mesh 模式不支持 single-writer")
        expectConfig(base + "\n[entity]\nconsistency = \"single-writer\"\nownership = \"none\"\n", "必须配置 directory-lease")
        expectConfig(base + "\n[entity]\nownership = \"directory-lease\"\n", "local 模式不支持单写租约")
        expectConfig(base.replace("links = [\"tcp\"]", "links = [\"tcp-mtls\"]"), "需要 cert_file、key_file、ca_file")
        expectConfig(base + "\n[security]\nrequire_peer_subject = true\n", "要求证书主体")
    }

    @TestCase
    public func unimplementedModesFailExplicitly(): Unit {
        // W12 起三种拓扑都可装配；这里改为验证"未安装所选适配器"在装配前明确失败
        let registry = builtinProviders()
        let doc = """
schema = 1
[topology]
mode = "managed"
region = "cn-east"
directory = "etcd"
[transport]
links = ["tcp"]
listen = "127.0.0.1:0"
[entity]
consistency = "single-writer"
ownership = "directory-lease"
"""
        let failure = try {
            let _ = assemble(parseConfig(doc, source: "mode.toml"), registry)
            None<ConfigException>
        } catch (e: ConfigException) {
            Some(e)
        }
        @Expect(failure.isSome(), true)
        // 错误要指出配置路径与已注册的适配器
        @Expect(failure.getOrThrow().detail().contains("topology.directory"), true)
        @Expect(failure.getOrThrow().detail().contains("etcd"), true)
    }

    @TestCase
    public func assemblyDoesNotListenUntilStartAndReleasesPort(): Unit {
        let config = parseConfig(LOCAL_DOC)
        let assembly = assemble(config, builtinProviders())
        @Expect(assembly.state().toString(), "Created")
        let address = assembly.localAddress().getOrThrow()
        @Expect(address.port, 0)
        @Expect(portFree(0), true)
        assembly.start()
        @Expect(assembly.state().toString(), "Ready")
        let bound = assembly.localAddress().getOrThrow().port
        @Expect(bound > 0)
        @ExpectThrows[IllegalStateException](assembly.start())
        assembly.close()
        @Expect(assembly.state().toString(), "Closed")
        assembly.close()
        // 监听线程关闭与内核释放端口有极小延迟，轮询而不是立即断言
        @Expect(awaitCondition(Duration.second * 3, { => portFree(bound) }), true)
        @ExpectThrows[IllegalStateException](assembly.actorSystem())
    }

    @TestCase
    public func invalidProviderAndMissingCertFailBeforeListen(): Unit {
        let config = parseConfig(LOCAL_DOC)
        let empty = ProviderRegistry()
        var message = ""
        try {
            let _ = assemble(config, empty)
        } catch (e: ConfigException) {
            message = e.detail()
        }
        @Expect(message.contains("未注册连接 provider"), true)
        let mtls = parseConfig(LOCAL_DOC.replace("links = [\"tcp\"]", "links = [\"tcp-mtls\"]") +
            "\n[security]\ncert_file = \"/nonexistent/node.pem\"\nkey_file = \"/nonexistent/node-key.pem\"\nca_file = \"/nonexistent/ca.pem\"\n")
        message = ""
        try {
            let _ = assemble(mtls, builtinProviders())
        } catch (e: ConfigException) {
            message = e.detail()
        }
        @Expect(message.contains("加载证书失败"), true)
    }

    @TestCase
    public func startFailureReleasesResources(): Unit {
        // 先占住端口，再让装配在 start 时失败：状态必须回到 Closed，系统线程不能泄漏
        let blocker = TcpServerSocket(bindAt: 0)
        blocker.bind()
        let port = Int32((blocker.localAddress as IPSocketAddress).getOrThrow().port)
        let assembly = assemble(parseConfig(LOCAL_DOC.replace("127.0.0.1:0", "127.0.0.1:${port}")), builtinProviders())
        try {
            @Expect(assembly.state().toString(), "Created")
            @ExpectThrows[Exception](assembly.start())
            @Expect(assembly.state().toString(), "Closed")
            assembly.close()
        } finally {
            assembly.close()
            blocker.close()
        }
    }
}
