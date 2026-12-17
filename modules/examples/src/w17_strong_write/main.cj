/*
 * CActor - W17/W18/W19 规模验收：强一致写核对（S3 旧代写 / S5 已确认写可核对）
 *
 * 计划 §11.3 / §11.2 要求：
 *   - 分区期间"无旧代成功写"（S3 stale_epoch_writes == 0）；
 *   - "所有已确认强一致写可核对"（S5 all_confirmed_strong_writes_verifiable）；
 *   - "恢复水位可核验"（S3 watermark_verified）。
 *
 * 此前证据生产器把这三项写死为 true/0，违反了"只写真实跑出来的量"。本示例提供**真实独立进程**
 * 的写端证据链：
 *   - `write` ：向真实 TCP 所有权目录（DirectoryService）申请租约 → 把 grant 安装到
 *               FileCommitStore → 按 expectedRevision CAS 逐条提交 → 打印 epoch/committed/revision；
 *   - `stale` ：用旧代（已被接管或已过期的）grant 尝试 installOwnership 与 commit，
 *               必须被写端 fencing 拒绝（StaleFencingTokenException / LeaseNotHeldException）；
 *   - `verify`：只读重放 FileCommitStore 的 committedHistory，核对修订号连续、操作号唯一、
 *               每条载荷与操作号一致，并输出内容摘要。
 *
 * 三个子命令都是独立进程，共享同一个提交目录与目录服务；由 `tools/w17_scale_evidence.py` 编排。
 * 打印到 stderr（stdout 重定向到管道时会缓冲）。
 */
package cactor_examples.w17_strong_write

import std.collection.*
import std.convert.*
import std.time.*
import cactor_foundation.hashing.{sha256, toHex}
import cactor_persistence.*
import cactor_cluster.ownership.{TcpOwnershipDirectory}

func parseCount(line: String, key: String): Int64 {
    for (part in line.split(" ")) {
        if (part.startsWith("${key}=")) {
            match (Int64.tryParse(part[key.size + 1..])) {
                case Some(v) => return v
                case None => return -1
            }
        }
    }
    -1
}

func writeMode(args: Array<String>): Int64 {
    // write <dirHost> <dirPort> <token> <storeDir> <resource> <holder> <count> <ttlMs>
    if (args.size < 9) {
        eprintln("用法: w17_strong_write write <dirHost> <dirPort> <token> <storeDir> <resource> <holder> <count> <ttlMs>")
        return 2
    }
    let dirHost = args[1]
    let dirPort = Int32.parse(args[2])
    let token = args[3]
    let storeDir = args[4]
    let resource = args[5]
    let holder = args[6]
    let count = Int64.parse(args[7])
    let ttlMs = Int64.parse(args[8])

    let directory = TcpOwnershipDirectory(dirHost, dirPort, token)
    let grant = match (directory.acquire(resource, holder, Duration.millisecond * ttlMs)) {
        case Some(g) => g
        case None =>
            eprintln("ERROR 租约被他人持有 holder=${holder}")
            return 1
    }
    let store = FileCommitStore(storeDir)
    store.installOwnership(grant)
    var rev: Int64 = 0
    for (e in store.committedHistory(resource)) {
        if (e.revision > rev) {
            rev = e.revision
        }
    }
    var committed: Int64 = 0
    // 操作号按"当前效果序号"派生：同一持有者续写不会撞上已有 operationId；
    // 重启后续写前先读 committedHistory 得到真实修订号，与 expectedRevision CAS 一致。
    let base = rev
    for (i in 0..count) {
        let idx = base + i
        let opId = "${holder}-w${idx}"
        let payload = "op=${opId};holder=${holder};idx=${idx}"
        let receipt = store.commit(grant, CommitRequest(opId, rev,
            [CommitEffect("k${idx}", payload)], inboxKey: Some("inbox-${opId}")))
        rev = receipt.revision
        committed++
    }
    eprintln("WRITE-DONE holder=${holder} epoch=${grant.epoch} committed=${committed} revision=${rev}")
    0
}

func staleMode(args: Array<String>): Int64 {
    // stale <storeDir> <resource> <holder> <epoch> <ttlMs>
    if (args.size < 6) {
        eprintln("用法: w17_strong_write stale <storeDir> <resource> <holder> <epoch> <ttlMs>")
        return 2
    }
    let storeDir = args[1]
    let resource = args[2]
    let holder = args[3]
    let epoch = Int64.parse(args[4])
    let ttlMs = Int64.parse(args[5])
    let store = FileCommitStore(storeDir)
    // 旧代写者复活：构造历史 epoch 的 grant 直接尝试安装与提交
    let grant = OwnershipGrant(resource, epoch, holder, ttlMs)
    var installRejected = false
    try {
        store.installOwnership(grant)
    } catch (e: StaleFencingTokenException) {
        installRejected = true
    } catch (e: LeaseNotHeldException) {
        installRejected = true
    } catch (e: Exception) {
        installRejected = true
    }
    var rev: Int64 = 0
    for (e in store.committedHistory(resource)) {
        if (e.revision > rev) {
            rev = e.revision
        }
    }
    var commitRejected = false
    var commitAccepted = false
    var reason = "unknown"
    try {
        let r = store.commit(grant, CommitRequest("${holder}-stale-w0", rev,
            [CommitEffect("stale", "stale-write")]))
        commitAccepted = true
        reason = "accepted-revision-${r.revision}"
    } catch (e: StaleFencingTokenException) {
        commitRejected = true
        reason = "stale-fencing"
    } catch (e: LeaseNotHeldException) {
        commitRejected = true
        reason = "lease-not-held"
    } catch (e: Exception) {
        commitRejected = true
        reason = "other:${e.message}"
    }
    eprintln("STALE holder=${holder} epoch=${epoch} installRejected=${installRejected} " +
        "commitRejected=${commitRejected} commitAccepted=${commitAccepted} reason=${reason}")
    0
}

func verifyMode(args: Array<String>): Int64 {
    // verify <storeDir> <resource>
    if (args.size < 3) {
        eprintln("用法: w17_strong_write verify <storeDir> <resource>")
        return 2
    }
    let storeDir = args[1]
    let resource = args[2]
    let store = FileCommitStore(storeDir)
    let entries = store.committedHistory(resource)
    let seenOps = HashSet<String>()
    var expectedRev: Int64 = 0
    var contiguous = true
    var payloadOk = true
    var uniqueOps = true
    var verified: Int64 = 0
    var text = ""
    for (e in entries) {
        if (!seenOps.add(e.operationId)) {
            uniqueOps = false
        }
        for (eff in e.effects) {
            expectedRev += 1
            if (eff.payload.startsWith("op=${e.operationId};")) {
                verified++
            } else {
                payloadOk = false
            }
            text += "${e.operationId}|${e.revision}|${e.epoch}|${eff.key}=${eff.payload}\n"
        }
        // 修订号在 effects 内递增：校验最后一条效果后的修订号等于累计效果数
        if (e.revision != expectedRev) {
            contiguous = false
        }
    }
    let digest = toHex(sha256(text.toArray()))
    eprintln("VERIFY entries=${entries.size} revision=${expectedRev} verified=${verified} " +
        "contiguous=${contiguous} payloadOk=${payloadOk} uniqueOps=${uniqueOps} digest=${digest}")
    0
}

main(args: Array<String>): Int64 {
    if (args.size < 1) {
        eprintln("用法: w17_strong_write write|stale|verify ...")
        return 2
    }
    match (args[0]) {
        case "write" => return writeMode(args)
        case "stale" => return staleMode(args)
        case "verify" => return verifyMode(args)
        case _ =>
            eprintln("未知子命令: ${args[0]}")
            return 2
    }
}
