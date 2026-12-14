/*
 * CActor - W08 发现组件单元测试：签名引导、多源合并、有界探测、种子退避、增量成员表
 *
 * 不涉及集群运行时（真实网络场景在 discovery_scenarios_test.cj）：
 *   - HMAC-SHA256 签名/验签：篡改字段、过期、realm 不符、未知 keyId 全部拒绝；
 *   - 文件引导来源：坏行/坏签名计入 rejectedCount，合法记录进入候选；
 *   - 多源合并去重且有序；
 *   - 探测额度固定且轮转覆盖全部成员；
 *   - 退避单调、封顶、抖动确定；
 *   - 增量成员表：增量帧字节远小于全量帧；丢版本回退全量分页；迟到旧版本不覆盖新版本。
 */
package cactor_tests.unit.cluster

import std.collection.*
import std.fs.*
import std.random.*
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_cluster.discovery.*
import cactor_cluster.membership.{Member, MemberStatus}

func w08TempFile(tag: String): String {
    "/tmp/cactor-w08-${tag}-${Random().nextUInt64()}.bootstrap"
}

func w08Key(b: Int64): Array<UInt8> {
    Array<UInt8>(32, repeat: UInt8((b % 200) + 20))
}

@Test
public class BootstrapSignatureTest {
    @TestCase
    public func signedRecordVerifiesAndTamperingIsRejected(): Unit {
        let keys = HashMap<String, Array<UInt8>>()
        keys["k1"] = w08Key(1)
        let signer = BootstrapSigner(keys)
        let now = 1_000_000
        let rec = signer.sign("prod", "peer-1", ["127.0.0.1:7001", "127.0.0.1:7002"], 5, now + 60_000, "k1")
        @Expect(signer.verify(rec, "prod", now).isNone(), true)

        // 篡改 endpoint
        let badEndpoints = BootstrapRecord(rec.realm, rec.peerId, ["127.0.0.1:9999"], rec.seq, rec.expiresAt,
            rec.keyId, rec.signature)
        @Expect(signer.verify(badEndpoints, "prod", now).isSome(), true)
        // 篡改 seq
        let badSeq = BootstrapRecord(rec.realm, rec.peerId, rec.endpoints, 6, rec.expiresAt, rec.keyId, rec.signature)
        @Expect(signer.verify(badSeq, "prod", now).isSome(), true)
        // 篡改签名
        let badSig = BootstrapRecord(rec.realm, rec.peerId, rec.endpoints, rec.seq, rec.expiresAt, rec.keyId, "00")
        @Expect(signer.verify(badSig, "prod", now).isSome(), true)
        // 过期
        @Expect(signer.verify(rec, "prod", now + 60_001).isSome(), true)
        // realm 不符
        @Expect(signer.verify(rec, "other-realm", now).isSome(), true)
        // 未知 keyId
        let unknown = signer.sign("prod", "p", ["127.0.0.1:1"], 1, now + 1000, "k1")
        let withUnknownKey = BootstrapRecord(unknown.realm, unknown.peerId, unknown.endpoints, unknown.seq,
            unknown.expiresAt, "k9", unknown.signature)
        @Expect(signer.verify(withUnknownKey, "prod", now).isSome(), true)
    }

    @TestCase
    public func fileProviderSkipsBadAndExpiredRecordsWithCounts(): Unit {
        let keys = HashMap<String, Array<UInt8>>()
        keys["k1"] = w08Key(2)
        let signer = BootstrapSigner(keys)
        let now = discoveryWallClockMillis()
        let good = signer.sign("prod", "peer-a", ["127.0.0.1:7101"], 1, now + 3_600_000, "k1")
        let expired = signer.sign("prod", "peer-b", ["127.0.0.1:7102"], 1, now - 1, "k1")
        let path = w08TempFile("file")
        let f = File(path, OpenMode.Write)
        try {
            f.write("# 注释行\n".toArray())
            f.write((encodeBootstrapRecord(good) + "\n").toArray())
            f.write((encodeBootstrapRecord(expired) + "\n").toArray())
            f.write("zzzz-not-hex\n".toArray())
        } finally {
            f.close()
        }
        try {
            let provider = FileBootstrapProvider(path, signer, "prod")
            let cands = provider.discover()
            @Expect(cands.size, 1)
            @Expect(cands[0].address, "127.0.0.1:7101")
            @Expect(cands[0].source.contains("peer-a"), true)
            // 过期 + 坏行两条被拒
            @Expect(provider.rejectedCount(), 2)
        } finally {
            remove(path)
        }
    }

    @TestCase
    public func multiSourceMergesAndDedupes(): Unit {
        let static1 = StaticSeedProvider(["b:2", "a:1"])
        let static2 = StaticSeedProvider(["c:3", "a:1"])
        let multi = MultiSourceDiscovery([static1, static2])
        let out = multi.discover()
        @Expect(out.size, 3)
        @Expect(out[0].address, "a:1")
        @Expect(out[1].address, "b:2")
        @Expect(out[2].address, "c:3")
        @Expect(out[0].source, "static-seeds")
    }
}

@Test
public class BoundedProbeTest {
    @TestCase
    public func budgetIsRespectedAndRotationCoversAll(): Unit {
        let members = Array<String>(10, { i => "node-${i}:1" })
        let sched = ProbeScheduler(3)
        let covered = HashSet<String>()
        var rounds: Int64 = 0
        while (covered.size < members.size && rounds < 10) {
            let round = sched.selectRound(members, "self:1")
            // 每轮不超过额度（成员数 10 > 额度 3）
            @Expect(round.size <= 3, true)
            for (m in round) {
                covered.add(m)
            }
            rounds++
        }
        // ceil(10/3) = 4 轮内覆盖全部，没有长期遗漏
        @Expect(covered.size, 10)
        @Expect(rounds <= 4, true)
        @Expect(sched.probeBudget(), 3)
    }

    @TestCase
    public func selfIsExcludedAndEmptyMembersIsSafe(): Unit {
        let sched = ProbeScheduler(2)
        let round = sched.selectRound(["a:1"], "a:1")
        @Expect(round.size, 0)
        @Expect(sched.selectRound(Array<String>(), "a:1").size, 0)
    }
}

@Test
public class SeedBackoffTest {
    @TestCase
    public func backoffGrowsIsCappedAndDeterministic(): Unit {
        let p = SeedJoinPolicy(100, 1600, 7)
        let first = p.nextDelayMillis()
        let seen = ArrayList<Int64>()
        // 连续失败的等待序列：单调不减、封顶（含抖动上限 base/2）
        for (_ in 0..12) {
            p.recordAttempt(false)
            seen.add(p.nextDelayMillis())
        }
        for (i in 1..seen.size) {
            @Expect(seen[i] >= seen[i - 1], true)
        }
        for (d in seen) {
            @Expect(d <= 1600 + 51, true)
        }
        @Expect(seen[seen.size - 1] >= 1000, true)
        @Expect(p.state(), SeedJoinState.Isolated)
        @Expect(p.attemptCount(), 12)

        // 同样的种子在相同驱动下产生同样的序列（确定性抖动，避免同时重连风暴）
        let q = SeedJoinPolicy(100, 1600, 7)
        for (_ in 0..12) {
            q.recordAttempt(false)
        }
        @Expect(q.delayHistory(), p.delayHistory())

        // 恢复可达：回到 Connected 并重置退避
        p.recordAttempt(true)
        @Expect(p.state(), SeedJoinState.Connected)
        @Expect(p.attemptCount(), 0)
        @Expect(first >= 100, true)
    }
}

func w08Member(addr: String, uid: UInt64): Member {
    Member(addr, MemberStatus.Up, 1, uid)
}

@Test
public class VersionedMemberTableTest {
    @TestCase
    public func deltaFrameIsMuchSmallerThanFullFrame(): Unit {
        let table = VersionedMemberTable()
        let n: Int64 = 60
        for (i in 0..n) {
            let _ = table.put(w08Member("10.0.0.${i % 200}:700${i % 10}", UInt64(i + 1)))
        }
        let full = table.encodeFullPage(0, 200)
        // 只改一个成员：差分帧只带一条
        let baseVersion = table.currentVersion()
        let _ = table.put(w08Member("10.0.0.1:7001", 999))
        let delta = table.encodeDelta(baseVersion).getOrThrow()
        // 可度量的断言：差分帧字节数远小于全量（60 成员下 < 1/5）
        @Expect(delta.size * 5 < full.size, true)
        // 应用差分后目标表收敛到同一成员
        let target = VersionedMemberTable()
        let _ = target.applyEncoded(full)
        let _ = target.applyEncoded(delta)
        @Expect(target.get("10.0.0.1:7001").getOrThrow().uid, 999)
        @Expect(target.size(), table.size())
    }

    @TestCase
    public func lostVersionFallsBackToFullPages(): Unit {
        let table = VersionedMemberTable()
        for (i in 0..5) {
            let _ = table.put(w08Member("n${i}:1", UInt64(i + 1)))
        }
        // 压缩：水位推进到当前版本，旧差分不可用
        table.advanceWatermark(table.currentVersion())
        @Expect(table.encodeDelta(0).isNone(), true)
        // 全量分页恢复：两页各 3 条
        @Expect(table.pageCount(3), 2)
        let target = VersionedMemberTable()
        let _ = target.applyEncoded(table.encodeFullPage(0, 3))
        let _ = target.applyEncoded(table.encodeFullPage(1, 3))
        @Expect(target.size(), 5)
    }

    @TestCase
    public func lateOldVersionDoesNotOverrideNewVersion(): Unit {
        let table = VersionedMemberTable()
        let _ = table.put(w08Member("a:1", 10))
        let v1 = table.currentVersion()
        let _ = table.put(w08Member("a:1", 20))
        let newer = table.encodeDelta(v1 - 1).getOrThrow()
        // 目标先应用新版本，再收到更早的帧
        let target = VersionedMemberTable()
        let _ = target.applyEncoded(newer)
        @Expect(target.get("a:1").getOrThrow().uid, 20)
        let stale = VersionedMemberTable()
        let _ = stale.put(w08Member("a:1", 10))
        let oldFrame = stale.encodeDelta(0).getOrThrow()
        let _ = target.applyEncoded(oldFrame)
        @Expect(target.get("a:1").getOrThrow().uid, 20)
    }
}
