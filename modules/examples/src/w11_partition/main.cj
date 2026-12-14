/*
 * CActor - W11 分区复制端到端演示（独立进程证据）
 *
 *   cactor_examples.w11_partition place <rf> <node>:<domain> ...
 *       按 RF 与节点列表计算副本集（跨故障域放置），打印 `PLACED <epoch> <目标数> <节点...>`
 *       与 `DOMAINS <故障域=副本数,...>`。
 *   cactor_examples.w11_partition digest <key>=<value> ...
 *       按给定键值构造桶摘要并打印 `DIGEST <版本> <键数> <内容摘要>`。
 *   cactor_examples.w11_partition repair <localKey=localValue,...> <remoteKey=remoteValue,...>
 *       比对两侧摘要并打印增量修复计划：`REPAIR pull=<n> push=<n> deferred=<n> keys=<键,...>`。
 *   cactor_examples.w11_partition migrate <oldNode> <newNode> <oldDomain> <newDomain>
 *       走一遍联合迁移状态机（追平 → 联合传播 → 确认切换 → 旧副本只读 → 回收），
 *       打印每一步的状态：`MIGRATE <阶段> <状态> <写目标数>`。
 *
 * 诚实说明：副本集路由、摘要与迁移状态机是本仓库自研实现，不含共识算法；
 * 真实的数据复制由 ddata 的 Replicator 完成。
 */
package cactor_examples.w11_partition

import std.collection.*
import std.convert.*
import std.sort.*
import cactor_cluster.ddata.*
import cactor_cluster.partition.*

/** "node:domain" 形式的节点 */
func parseNode(text: String): PlacementNode {
    match (text.indexOf(":")) {
        case Some(i) => PlacementNode(text[0..i], text[i + 1..])
        case None => PlacementNode(text, "dc-default")
    }
}

/** 拆逗号分隔的 "k=v,k=v" */
func splitEntries(text: String): Array<String> {
    let out = ArrayList<String>()
    for (part in text.split(",")) {
        if (!part.isEmpty()) {
            out.add(part)
        }
    }
    out.toArray()
}

/** "key=value" 形式 */
func parseEntry(text: String): (String, ReplicatedValue) {
    match (text.indexOf("=")) {
        case Some(i) =>
            let key = text[0..i]
            let raw = text[i + 1..]
            let counter = PNCounter().increment("demo-node", Int64.tryParse(raw) ?? 1)
            (key, PNCounterValue(counter))
        case None => (text, PNCounterValue(PNCounter().increment("demo-node", 1)))
    }
}

/** 放置模式 */
func placeMode(rf: Int64, nodes: Array<String>): Int64 {
    let candidates = ArrayList<PlacementNode>()
    for (n in nodes) {
        candidates.add(parseNode(n))
    }
    let bucket = BucketKey("demo", "partition", 0)
    let set = ReplicaPlacement.place(bucket, 1, rf, candidates.toArray())
    eprint("PLACED ${set.epoch} ${set.size()}")
    for (t in set.targets) {
        eprint(" ${t.node}@${t.failureDomain}")
    }
    eprintln("")
    // 故障域分布
    let counts = set.failureDomainCounts()
    let domains = ArrayList<String>()
    for ((d, _) in counts) {
        domains.add(d)
    }
    let sorted = domains.toArray()
    sort(sorted)
    eprint("DOMAINS")
    for (d in sorted) {
        eprint(" ${d}=${counts.get(d) ?? 0}")
    }
    eprintln("")
    0
}

/** 摘要模式 */
func digestMode(entries: Array<String>): Int64 {
    let bucket = BucketKey("demo", "partition", 0)
    let builder = DigestBuilder(bucket, 1)
    for (e in entries) {
        let (k, v) = parseEntry(e)
        builder.put(k, v)
    }
    let d = builder.build()
    eprintln("DIGEST ${d.version} ${d.keyCount()} ${d.contentDigest}")
    0
}

/** 修复计划模式 */
func repairMode(localEntries: Array<String>, remoteEntries: Array<String>): Int64 {
    let bucket = BucketKey("demo", "partition", 0)
    let lb = DigestBuilder(bucket, 1)
    for (e in localEntries) {
        for (part in splitEntries(e)) {
            let (k, v) = parseEntry(part)
            lb.put(k, v)
        }
    }
    let rb = DigestBuilder(bucket, 2)
    for (e in remoteEntries) {
        for (part in splitEntries(e)) {
            let (k, v) = parseEntry(part)
            rb.put(k, v)
        }
    }
    let plan = RepairPlanner().plan(lb.build(), rb.build())
    eprint("REPAIR pull=${plan.pullKeys.size} push=${plan.pushKeys.size} deferred=${plan.deferredCount} keys=")
    for (i in plan.pullKeys) {
        eprint("${i.key},")
    }
    eprintln("")
    0
}

/** 联合迁移模式 */
func migrateMode(oldNode: String, newNode: String, oldDomain: String, newDomain: String): Int64 {
    let bucket = BucketKey("demo", "partition", 0)
    let oldSet = ReplicaPlacement.place(bucket, 1, 1,
        [PlacementNode(oldNode, oldDomain)])
    let newSet = ReplicaPlacement.place(bucket, 2, 1,
        [PlacementNode(newNode, newDomain)])
    let mig = JointMigration(MigrationContext(bucket, oldSet, newSet, "节点替换"))
    eprintln("MIGRATE 初始 ${mig.state().toString()} 写目标=${mig.writeTargets().nodes.size}")
    mig.begin()
    eprintln("MIGRATE 追平 ${mig.state().toString()}")
    mig.reportCatchingUp()
    eprintln("MIGRATE 联合传播 ${mig.state().toString()} 写目标=${mig.writeTargets().nodes.size}")
    // 摘要一致才允许切换
    let b = DigestBuilder(bucket, 3)
    mig.confirmSwitch(b.build(), b.build())
    eprintln("MIGRATE 切换 ${mig.state().toString()} 代数=${mig.activeEpoch()}")
    mig.enterOldReadOnly()
    eprintln("MIGRATE 旧副本只读 ${mig.state().toString()}")
    mig.reclaim()
    eprintln("MIGRATE 回收 ${mig.state().toString()}")
    0
}

main(args: Array<String>): Int64 {
    if (args.size < 2) {
        eprintln("用法: w11_partition place <rf> <node:domain>... | digest <k=v>... | repair <local...> <remote...> | migrate <old> <new> <oldDomain> <newDomain>")
        return 2
    }
    let mode = args[0]
    if (mode == "place" && args.size >= 3) {
        return placeMode(Int64.parse(args[1]), args[2..])
    }
    if (mode == "digest" && args.size >= 2) {
        return digestMode(args[1..])
    }
    if (mode == "repair" && args.size >= 3) {
        // 最后一个参数是远端，其余是本地；每个参数可以是逗号分隔的多个键
        let all = args[1..]
        let remote = ArrayList<String>()
        remote.add(all[all.size - 1])
        return repairMode(all[0..all.size - 1], remote.toArray())
    }
    if (mode == "migrate" && args.size >= 5) {
        return migrateMode(args[1], args[2], args[3], args[4])
    }
    eprintln("未知模式: ${mode}")
    2
}
