/* CActor Cluster - 用同一个探针分别链接历史版和当前版集群库。 */
package ddata_upgrade

import std.convert.*
import std.fs.File
import std.time.*
import cactor.api.CActorSystemFactory
import cactor_cluster.ddata.*
import cactor_cluster.membership.*
import cactor_foundation.network.{NetworkAddress, TransportProtocol}
import cactor_remote.SimpleRemoteManager
import cactor_testkit.awaitCondition

let wait = Duration.second * 20

main(args: Array<String>): Int64 {
    let role = args[0]
    let system = CActorSystemFactory.create("upgrade-${role}")
    let remote = SimpleRemoteManager(NetworkAddress("127.0.0.1", 0), TransportProtocol.TCP)
    remote.start()
    let seed = if (role == "seed") { remote.getLocalAddress() } else { NetworkAddress.parse(args[1]) }
    let tick = Duration.millisecond * 100
    let cluster = Cluster(system, remote, [seed], ClusterSettings(tick, tick, 8.0, Duration.second * 2,
        DowningStrategy.KeepMajority(Duration.second * 2)))
    let rep = Replicator(system, remote, tick)
    try {
        if (role == "reject") {
            if (!awaitCondition(wait, { => cluster.joinRejection().isSome() })) { return 1 }
            let reason = cluster.joinRejection().getOrThrow()
            println(reason)
            let expected = "cactor.ddata.protocol：本节点 ${args[2]}，对方 ${REPLICATOR_PROTOCOL_VERSION}"
            return if (reason.contains(expected) && cluster.state().upCount() == 0) { 0 } else { 1 }
        }
        ClusterReplicatorBinding.bind(cluster, rep)
        let initial = Int64.parse(args[2])
        if (role == "seed") {
            if (!awaitCondition(wait, { => cluster.state().upCount() == 1 })) { return 1 }
            // 内存副本整组停机后，从上一轮已核对的业务值恢复，仅由一个节点导入。
            rep.incrementCounter("orders", initial)
            File.writeTo(args[1], "${seed.toString()}\n".toArray())
            if (!awaitCondition(wait, { => cluster.state().upCount() == 2 && rep.counterValue("orders") == initial + 1 })) { return 1 }
            rep.incrementCounterWith("confirmed", 1, WriteConsistency.WriteAll(wait)).get(wait)
            if (!awaitCondition(wait, { => cluster.state().upCount() == 1 })) { return 1 }
        } else {
            if (!awaitCondition(wait, { => cluster.state().upCount() == 2 && rep.counterValue("orders") == initial })) { return 1 }
            rep.incrementCounterWith("orders", 1, WriteConsistency.WriteAll(wait)).get(wait)
            if (!awaitCondition(wait, { => rep.counterValue("confirmed") == 1 })) { return 1 }
        }
        let value = rep.counterValue("orders")
        cluster.leave()
        if (!awaitCondition(wait, { => cluster.isTerminated() }) || value != initial + 1) { return 1 }
        println("RESULT ${REPLICATOR_PROTOCOL_VERSION} ${value}")
        0
    } finally {
        rep.stop()
        remote.stop()
        system.terminate()
    }
}
