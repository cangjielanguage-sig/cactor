/*
 * CActor Bootstrap - W12 三种拓扑的同应用装配。
 *
 * 计划 §5："集成测试用相同应用二进制启动三种配置，通过观测实际拨号、目录读写和分区结果验证效果。"
 * 本文件验证：
 *   - managed / mesh / federated 三种配置都能被**同一套装配代码**装配并启动；
 *   - 三种配置观测到**不同的实际行为**（目录权威性、域登记、路由解析）；
 *   - 必须失败的组合在**监听之前**失败；
 *   - 未安装的目录适配器在装配前失败并指出配置路径。
 */
package cactor_tests.unit.bootstrap

import std.collection.*
import std.net.*
import std.sync.*
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_bootstrap.*
import cactor_cluster.federation.*
import cactor_foundation.network.{NetworkAddress}
import cactor_testkit.awaitCondition

let MANAGED_DOC = """
schema = 1
[topology]
mode = "managed"
region = "cn-east"
discovery = ["dns-srv"]
directory = "memory"
[transport]
links = ["tcp"]
listen = "127.0.0.1:0"
[entity]
consistency = "single-writer"
ownership = "directory-lease"
[limits]
max_actors = 64
"""

let MESH_DOC = """
schema = 1
[topology]
mode = "mesh"
discovery = ["signed-seeds", "kad"]
seeds = ["127.0.0.1:9001"]
directory = "memory"
[transport]
links = ["tcp"]
listen = "127.0.0.1:0"
[entity]
consistency = "crdt"
ownership = "none"
replicas = 3
[limits]
max_actors = 64
"""

let FEDERATED_DOC = """
schema = 1
[topology]
mode = "federated"
region = "cn-east"
domain = "cell-017"
discovery = ["signed-seeds"]
seeds = ["127.0.0.1:9001"]
directory = "memory"
[transport]
links = ["tcp"]
listen = "127.0.0.1:0"
[entity]
consistency = "crdt"
ownership = "none"
replicas = 3
[limits]
max_actors = 64
"""

@Test
public class TopologyAssemblyTest {
    @TestCase
    public func sameBinaryAssemblesAllThreeTopologies(): Unit {
        // 同一套装配代码，三份配置
        let docs = [MANAGED_DOC, MESH_DOC, FEDERATED_DOC]
        for (doc in docs) {
            let config = parseConfig(doc, source: "topology.toml")
            let assembly = assemble(config, builtinProviders())
            @Expect(assembly.state().toString(), "Created")
            // 非 local 模式都有目录
            @Expect(assembly.directory().isSome(), true)
            assembly.start()
            @Expect(assembly.state().toString(), "Ready")
            // 监听端口已分配
            @Expect(assembly.localAddress().getOrThrow().port > 0, true)
            assembly.close()
            @Expect(assembly.state().toString(), "Closed")
        }
    }

    @TestCase
    public func eachTopologyHasItsOwnDirectorySemantics(): Unit {
        // managed：权威目录（多数派决定能否发新授权）
        let managed = assemble(parseConfig(MANAGED_DOC), builtinProviders())
        managed.start()
        let managedDir = managed.directory().getOrThrow().directory
        @Expect(managedDir.modeValue(), FederationMode.Managed)
        // 失去多数派 → 拒绝发新授权
        managedDir.setQuorumCheck({ => false })
        let rejected = managedDir.publish(DomainSummary(DomainId("d1"), RegionId("cn-east"), 1, 1,
            wallClockMillis() + 60000, PartitionRange(0, 31), NetworkAddress("127.0.0.1", 1)))
        @Expect(rejected, false)
        managed.close()

        // mesh：无权威目录
        let mesh = assemble(parseConfig(MESH_DOC), builtinProviders())
        mesh.start()
        @Expect(mesh.directory().getOrThrow().directory.modeValue(), FederationMode.Mesh)
        mesh.close()

        // federated：区域目录管域归属
        let federated = assemble(parseConfig(FEDERATED_DOC), builtinProviders())
        federated.start()
        let fedDir = federated.directory().getOrThrow().directory
        @Expect(fedDir.modeValue(), FederationMode.Federated)
        // 域登记后能解析出路由
        @Expect(fedDir.publish(DomainSummary(DomainId("cell-017"), RegionId("cn-east"), 1, 1,
            wallClockMillis() + 60000, PartitionRange(0, 63), NetworkAddress("127.0.0.1", 1))), true)
        let key = EntityKey(RealmId("prod-a"), "t", "k", "id-1")
        match (fedDir.resolve(key, 0, wallClockMillis())) {
            case ResolveResult.Routed(r) => @Expect(r.domainId.value, "cell-017")
            case _ => @Fail("应解析出路由")
        }
        federated.close()
    }

    @TestCase
    public func domainDirectoryIsReachableOverRealTcp(): Unit {
        let assembly = assemble(parseConfig(FEDERATED_DOC), builtinProviders())
        assembly.start()
        try {
            let service = assembly.directory().getOrThrow().service.getOrThrow()
            let client = FederationClient(service.localAddress())
            // 真实 TCP 的登记与解析
            @Expect(client.register(DomainId("cell-017"), RegionId("cn-east"), 1, PartitionRange(0, 63)), true)
            let key = EntityKey(RealmId("prod-a"), "t", "k", "id-1")
            let reply = client.resolve(key, 0)
            @Expect(reply.startsWith("ROUTE cell-017 cn-east 1"), true)
            // 增量也是真实的
            @Expect(client.delta(0).startsWith("DELTA"), true)
        } finally {
            assembly.close()
        }
    }

    @TestCase
    public func forbiddenCombinationsFailBeforeListening(): Unit {
        // mesh + single-writer（同时给 directory-lease，隔离出 mesh 专属规则）
        let bad1 = MESH_DOC.replace("consistency = \"crdt\"", "consistency = \"single-writer\"").
            replace("ownership = \"none\"", "ownership = \"directory-lease\"")
        expectConfig(bad1, "mesh 模式不支持 single-writer")
        // mesh + single-writer + ownership=none：更早的通用规则就拒绝（同样是明确失败）
        let bad1b = MESH_DOC.replace("consistency = \"crdt\"", "consistency = \"single-writer\"")
        expectConfig(bad1b, "single-writer 必须配置 directory-lease")
        // mesh + directory-lease
        let bad2 = MESH_DOC.replace("ownership = \"none\"", "ownership = \"directory-lease\"")
        expectConfig(bad2, "mesh 模式只支持 ownership=none")
        // mesh + 权威目录 etcd
        let bad3 = MESH_DOC.replace("directory = \"memory\"", "directory = \"etcd\"")
        expectConfig(bad3, "mesh 模式没有权威目录")
        // federated 缺域
        let bad4 = FEDERATED_DOC.replace("domain = \"cell-017\"\n", "")
        expectConfig(bad4, "federated 模式必须配置域")
        // managed 缺区域
        let bad5 = MANAGED_DOC.replace("region = \"cn-east\"\n", "")
        expectConfig(bad5, "managed 模式必须配置区域")
        // local 出现区域
        let bad6 = LOCAL_DOC.replace("mode = \"local\"", "mode = \"local\"\nregion = \"x\"")
        expectConfig(bad6, "只有 managed / federated 模式有区域")
        // 副本数与一致性不匹配：managed 是 single-writer，不能配副本数
        let bad7 = MANAGED_DOC.replace("ownership = \"directory-lease\"",
            "ownership = \"directory-lease\"\nreplicas = 3")
        expectConfig(bad7, "只有 crdt 一致性支持副本数")
        // 重复配置段：显式拒绝，不静默再开一段
        let bad7b = MANAGED_DOC + "\n[entity]\nreplicas = 3\n"
        expectConfig(bad7b, "重复配置段")
        // 副本数非正
        let bad8 = MESH_DOC.replace("replicas = 3", "replicas = 0")
        expectConfig(bad8, "entity.replicas")
        // 未安装的目录适配器
        let bad9 = FEDERATED_DOC.replace("directory = \"memory\"", "directory = \"etcd\"")
        var message = ""
        try {
            let _ = assemble(parseConfig(bad9, source: "topology.toml"), builtinProviders())
        } catch (e: ConfigException) {
            message = e.detail()
        }
        @Expect(message.contains("topology.directory"), true)
        @Expect(message.contains("etcd"), true)
    }

    @TestCase
    public func unknownTopologyKeysAreRejected(): Unit {
        // 段内的未知键
        let bad = FEDERATED_DOC.replace("directory = \"memory\"",
            "directory = \"memory\"\nunknown_key = \"x\"")
        expectConfig(bad, "未知配置键")
        // 未知段
        let bad2 = FEDERATED_DOC + "\n[unknown_section]\nx = 1\n"
        expectConfig(bad2, "未知配置段")
    }
}
