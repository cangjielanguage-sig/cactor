/*
 * CActor - 真实 TCP 所有权目录验收（W06，计划 §13 "接入真实外部目录"）
 *
 * 全部用真实回环 TCP + 端口 0（系统分配），临时状态目录隔离，finally 里 stop 并清理：
 *   1. 单副本线协议：ACQ 签发 epoch、竞争者 HELD、VAL、REL、错误共享密钥被拒（DirectoryUnavailableException）。
 *   2. 服务重启：同一 stateDir、新端口重启后 epoch 继续递增，旧 grant 失效。
 *   3. 多数派：1 主 + 2 证人；全在线可授权；停两个证人后新授权被拒、已发 grant 仍有效；
 *      恢复一个证人（可达 2/3）后先 release 再 acquire 成功。
 * 不在断言之间插入固定长 sleep：所有操作都是同步请求-应答，逾期接管另由持久化用例轮询验证。
 */
package cactor_tests.unit.cluster

import std.fs.*
import std.random.*
import std.time.*
import std.collection.*
import std.net.{TcpSocket}
import std.unittest.*
import std.unittest.testmacro.*
import cactor_cluster.ownership.*
import cactor_foundation.hashing.{toHex}
import cactor_persistence.{OwnershipGrant}

func w06SvcTempDir(tag: String): String {
    let d = "/tmp/cactor-w06-svc-${tag}-${Random().nextUInt64()}"
    Directory.create(d, recursive: true)
    d
}

func w06SvcCleanup(dir: String): Unit {
    try {
        remove(dir, recursive: true)
    } catch (_: Exception) {}
}

/** 启动一个目录副本服务（port=0 由系统分配）；返回已 bind 的服务实例 */
func w06StartService(host: String, port: Int32, stateDir: String, token: String): DirectoryService {
    let svc = DirectoryService(DirectoryServiceConfig(host, port, stateDir, token,
        requestTimeout: Duration.millisecond * 500))
    svc.start()
    svc
}

func w06Client(port: Int32, token: String): TcpOwnershipDirectory {
    TcpOwnershipDirectory("127.0.0.1", port, token, timeout: Duration.millisecond * 500)
}

let W06_TTL = Duration.second * 10

/**
 * 从原始 socket 读 count 行。必须在同一次缓冲里累计解析：一次 read 可能带回多行，
 * 逐行读取若不保留余量会丢掉后续行（这正是被测服务端 readLine 修掉的问题，客户端侧同理）。
 */
func w06ReadLines(socket: TcpSocket, count: Int64): Array<String> {
    let buf = Array<UInt8>(1024, repeat: 0)
    let acc = ArrayList<UInt8>()
    let lines = ArrayList<String>()
    while (lines.size < count) {
        let n = socket.read(buf)
        if (n <= 0) {
            break
        }
        for (i in 0..n) {
            if (buf[i] == 10u8) {
                lines.add(String.fromUtf8(acc.toArray()))
                acc.clear()
            } else {
                acc.add(buf[i])
            }
        }
    }
    lines.toArray()
}

@Test
public class OwnershipDirectoryServiceTest {
    /** 线协议基本语义 + 错误密钥被拒 */
    @TestCase
    public func tcpDirectoryGrantsAndRejectsWrongToken(): Unit {
        let dir = w06SvcTempDir("basic")
        let token = "tok-basic"
        let svc = w06StartService("127.0.0.1", 0, "${dir}/state", token)
        try {
            let a = w06Client(svc.port(), token)
            let b = w06Client(svc.port(), token)

            let ga = a.acquire("shard-1", "hostA", W06_TTL)
            @Expect(ga.isSome(), true)
            @Expect(ga.getOrThrow().epoch, 1)
            // B 竞争：仍被 A 有效持有
            @Expect(b.acquire("shard-1", "hostB", W06_TTL).isNone(), true)
            @Expect(a.validate(ga.getOrThrow()), true)

            // 释放后 B 拿到下一代
            a.release(ga.getOrThrow())
            @Expect(a.validate(ga.getOrThrow()), false)
            let gb = b.acquire("shard-1", "hostB", W06_TTL)
            @Expect(gb.isSome(), true)
            @Expect(gb.getOrThrow().epoch, 2)
            @Expect(b.validate(gb.getOrThrow()), true)

            // 错误共享密钥：目录拒绝，客户端报 DirectoryUnavailableException
            let bad = w06Client(svc.port(), "wrong-token")
            var rejected = false
            try {
                let _ = bad.acquire("shard-1", "hostC", W06_TTL)
            } catch (_: DirectoryUnavailableException) {
                rejected = true
            }
            @Expect(rejected, true)
            @Expect(svc.rejectedCount() > 0, true)
        } finally {
            svc.stop()
            w06SvcCleanup(dir)
        }
    }

    /** 同一 stateDir 新端口重启：epoch 从持久状态继续递增，旧 grant 失效 */
    @TestCase
    public func restartContinuesEpochAndInvalidatesOldGrant(): Unit {
        let dir = w06SvcTempDir("restart")
        let token = "tok-restart"
        let state = "${dir}/state"
        let first = w06StartService("127.0.0.1", 0, state, token)
        var oldGrantEpoch: Int64 = 0
        try {
            let c = w06Client(first.port(), token)
            let g1 = c.acquire("entity-9", "hostA", W06_TTL).getOrThrow()
            oldGrantEpoch = g1.epoch
            @Expect(g1.epoch, 1)
            c.release(g1)
            let g2 = c.acquire("entity-9", "hostB", W06_TTL).getOrThrow()
            @Expect(g2.epoch, 2)
            c.release(g2)
        } finally {
            first.stop()
        }
        // 新服务、新端口、同一状态目录
        let second = w06StartService("127.0.0.1", 0, state, token)
        try {
            let c = w06Client(second.port(), token)
            let g3 = c.acquire("entity-9", "hostC", W06_TTL).getOrThrow()
            @Expect(g3.epoch > 2, true)
            @Expect(g3.epoch, 3)
            // 旧代（epoch 1）在新服务上不再有效
            @Expect(c.validate(OwnershipGrant("entity-9", oldGrantEpoch, "hostA", 0)), false)
        } finally {
            second.stop()
            w06SvcCleanup(dir)
        }
    }

    /**
     * holder 含空格/斜杠：持久化文件的 holder 段做了 hex 编码，重启后仍能读回 epoch，
     * 新持有者必须拿到 epoch+1，而不是退化成 1（重启回退是零容忍项）。
     */
    @TestCase
    public func holderWithSpacesSurvivesRestartAndEpochAdvances(): Unit {
        let dir = w06SvcTempDir("holder")
        let token = "tok-holder"
        let state = "${dir}/state"
        let first = w06StartService("127.0.0.1", 0, state, token)
        let oddHolder = "host a/b"
        try {
            let c = w06Client(first.port(), token)
            let g1 = c.acquire("res-h", oddHolder, W06_TTL).getOrThrow()
            @Expect(g1.epoch, 1)
            // 释放后记录仍保留 epoch（expiresAt=0），holder 原文写入持久化文件。
            // 注意：同一持有者再次 acquire 是续约，epoch 不变（协议如此），这里不再断言换代。
            c.release(g1)
        } finally {
            first.stop()
        }
        // 新实例、新端口、同一 stateDir：holder 含空格也必须正确读回，epoch 继续递增
        let second = w06StartService("127.0.0.1", 0, state, token)
        try {
            let c = w06Client(second.port(), token)
            // 若 holder 含空格导致持久化读回失败，这里会退化成 epoch 1；正确实现必须是 2
            let g2 = c.acquire("res-h", "hostB", W06_TTL).getOrThrow()
            @Expect(g2.epoch, 2)
            @Expect(c.validate(g2), true)
        } finally {
            second.stop()
            w06SvcCleanup(dir)
        }
    }

    /**
     * 旧格式兼容：升级前写入的租约文件是 "epoch 原始holder expiresAt"（holder 未 hex）。
     * 新代码必须仍能读出旧记录，使 epoch 从旧值继续，而不是当成没有记录发 epoch 1。
     */
    @TestCase
    public func legacyPlaintextHolderFormatIsStillRead(): Unit {
        let dir = w06SvcTempDir("legacy")
        let token = "tok-legacy"
        let state = "${dir}/state"
        // 手工写一条旧格式记录：资源 "res-old" 的 epoch 3，持有者 "hostA"（未 hex），已过期
        let resourceDir = "${state}/${toHex("res-old".toArray())}"
        Directory.create(resourceDir, recursive: true)
        let f = File("${resourceDir}/lease", OpenMode.Write)
        try {
            f.write("3 hostA 0".toArray())
        } finally {
            f.close()
        }
        let svc = w06StartService("127.0.0.1", 0, state, token)
        try {
            let c = w06Client(svc.port(), token)
            let g = c.acquire("res-old", "hostNew", W06_TTL).getOrThrow()
            // 旧记录已过期（expiresAt=0），新持有者接管：epoch 必须是 3+1，证明旧记录被读出
            @Expect(g.epoch, 4)
            @Expect(c.validate(g), true)
        } finally {
            svc.stop()
            w06SvcCleanup(dir)
        }
    }

    /** 流水线请求：同一连接一次 write 两条命令，必须收到两条应答（不丢字节） */
    @TestCase
    public func pipelinedRequestsOnOneConnectionAreAllAnswered(): Unit {
        let dir = w06SvcTempDir("pipeline")
        let token = "tok-pipe"
        let svc = w06StartService("127.0.0.1", 0, "${dir}/state", token)
        try {
            let socket = TcpSocket("127.0.0.1", UInt16(svc.port()))
            try {
                socket.connect(timeout: Duration.second * 2)
                socket.readTimeout = Duration.second * 2
                // 一次 write 发两条完整命令
                socket.write("PING ${token}\nPING ${token}\n".toArray())
                let lines = w06ReadLines(socket, 2)
                @Expect(lines.size, 2)
                @Expect(lines[0], "PONG")
                @Expect(lines[1], "PONG")
            } finally {
                try { socket.close() } catch (_: Exception) {}
            }
        } finally {
            svc.stop()
            w06SvcCleanup(dir)
        }
    }

    /** 多数派：停两个证人后拒绝新授权、已发 grant 仍有效；恢复一个证人后先 release 再 acquire 成功 */
    @TestCase
    public func quorumFailsWithoutMajorityAndRecovers(): Unit {
        let dir = w06SvcTempDir("quorum")
        let token = "tok-quorum"
        let primarySvc = w06StartService("127.0.0.1", 0, "${dir}/primary", token)
        let w1Svc = w06StartService("127.0.0.1", 0, "${dir}/w1", token)
        let w2Svc = w06StartService("127.0.0.1", 0, "${dir}/w2", token)
        var w1b: Option<DirectoryService> = None<DirectoryService>
        try {
            let primary = w06Client(primarySvc.port(), token)
            let w1 = w06Client(w1Svc.port(), token)
            let w2 = w06Client(w2Svc.port(), token)
            let replica = ReplicaOwnershipDirectory(primary, [w1, w2])
            @Expect(replica.replicaCount(), 3)
            @Expect(replica.majorityNeeded(), 2)

            // 全在线：授权成功
            let ga = replica.acquire("res-q", "hostA", W06_TTL)
            @Expect(ga.isSome(), true)
            @Expect(ga.getOrThrow().epoch, 1)
            @Expect(replica.validate(ga.getOrThrow()), true)

            // 停两个证人：可达 1/3 < 2，新授权被拒
            w1Svc.stop()
            w2Svc.stop()
            var unavailable = false
            try {
                let _ = replica.acquire("res-q2", "hostB", W06_TTL)
            } catch (_: DirectoryUnavailableException) {
                unavailable = true
            }
            @Expect(unavailable, true)
            // 已发出的 grant 仍有效：validate 只问 primary，不因证人断连被没收
            @Expect(replica.validate(ga.getOrThrow()), true)

            // 恢复一个证人（新端口、同一状态目录）：可达 2/3，满足多数。
            // 用新端口的客户端重组多数派，避免向刚关闭的监听端口重绑带来的 TIME_WAIT 竞态。
            let revived = w06StartService("127.0.0.1", 0, "${dir}/w1", token)
            w1b = Some(revived)
            let recovered = ReplicaOwnershipDirectory(primary, [w06Client(revived.port(), token), w2])
            @Expect(recovered.reachableCount() >= 2, true)
            // 先释放旧 grant，再让新持有者获取（同一资源仍是更大的一代）
            recovered.release(ga.getOrThrow())
            let gb = recovered.acquire("res-q", "hostB", W06_TTL)
            @Expect(gb.isSome(), true)
            @Expect(gb.getOrThrow().epoch, 2)
            @Expect(recovered.validate(gb.getOrThrow()), true)
        } finally {
            primarySvc.stop()
            try { w1Svc.stop() } catch (_: Exception) {}
            try { w2Svc.stop() } catch (_: Exception) {}
            match (w1b) {
                case Some(s) =>
                    try { s.stop() } catch (_: Exception) {}
                case None => ()
            }
            w06SvcCleanup(dir)
        }
    }
}
