/*
 * CActor - W06 存储与所有权验收（计划 §6.3 / §13 W06 行）
 *
 * 验收原话："接入真实外部目录和事务写端；双宿主竞争、进程暂停、失去多数时旧代提交为零"
 * - 双宿主竞争：两个"宿主"（不同 holder 名）争同一资源，恰好一个拿到授权；接管后旧宿主提交为零
 *   （目录侧 validate 拒绝 + 存储侧 fencing 拒绝，两条路径都验证）。
 * - 进程暂停：持有者"暂停"（等价于失去租约）期间在途的旧 epoch 提交，被存储侧 StaleFencingTokenException
 *   拒绝且不推进 revision；目录侧 validate 也拒绝。
 * - 失去多数：多数证人不可达时 acquire 抛 DirectoryUnavailableException、不签发新授权；
 *   已发出的有效授权在证人断连时仍可 validate 通过、可继续提交（原持有者写不被没收）。
 * - 事务语义：effects + inboxKey + outbox 同提交生效；同 operationId 重试返回原回执且效果不重复；
 *   内容不同抛 CommitDuplicateException；expectedRevision 不符抛 CommitConflictException；
 *   收件箱键去重；发件箱确认后消失。
 * - 真实文件路径：FileOwnershipDirectory + FileCommitStore 用真实临时目录（含跨实例重开验证持久性）。
 */
package cactor_tests.unit.persistence

import std.fs.*
import std.random.*
import std.sync.*
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_cluster.ownership.*
import cactor_persistence.*

func w06TempDir(tag: String): String {
    let d = "/tmp/cactor-w06-${tag}-${Random().nextUInt64()}"
    Directory.create(d, recursive: true)
    d
}

func w06Cleanup(dir: String): Unit {
    try {
        remove(dir, recursive: true)
    } catch (_: Exception) {}
}

@Test
public class OwnershipDirectoryTest {
    /** 双宿主竞争：恰好一个拿到授权；接管后旧宿主 validate 拒绝、以旧 epoch 提交在目录侧先被拒 */
    @TestCase
    public func twoHostsCompeteAndStaleEpochIsRejected(): Unit {
        let dir = MemoryOwnershipDirectory()
        let a = dir.acquire("shard-1", "hostA", ttl100())
        @Expect(a.isSome(), true)
        let grantA = a.getOrThrow()
        @Expect(grantA.epoch, 1)
        @Expect(dir.acquire("shard-1", "hostB", ttl100()).isNone(), true)

        // 目录侧：grantA 当前有效
        @Expect(dir.validate(grantA), true)

        // hostA "暂停"失去租约（服务端撤销等价于接管者已选出），hostB 接管到更新的代
        dir.revoke("shard-1")
        let b = dir.acquire("shard-1", "hostB", ttl100())
        @Expect(b.isSome(), true)
        let grantB = b.getOrThrow()
        @Expect(grantB.epoch > grantA.epoch, true)

        // 旧宿主醒来：目录侧不再认它
        @Expect(dir.validate(grantA), false)
        @Expect(dir.validate(grantB), true)
    }

    /** 失去多数：新授权被拒；已发出的有效授权仍可 validate（原持有者不被没收） */
    @TestCase
    public func lostMajorityBlocksNewGrantsButNotValidOnes(): Unit {
        let witnesses = Array<OwnershipDirectory>(2, { _ => MemoryOwnershipDirectory() })
        // probe 结果经容器带出（闭包不能捕获可变变量逃逸）
        let witnessUp = AtomicBool(true)
        let quorum = QuorumOwnershipDirectory(MemoryOwnershipDirectory(), witnesses,
            probe: { _ => witnessUp.load() })
        let grant = quorum.acquire("res-1", "h1", ttl100())
        @Expect(grant.isSome(), true)

        // 目录失去多数：新授权被拒
        witnessUp.store(false)
        var unavailable = false
        try {
            let _ = quorum.acquire("res-2", "h2", ttl100())
        } catch (e: DirectoryUnavailableException) {
            unavailable = e.message.contains("失去多数")
        }
        @Expect(unavailable, true)

        // 已发出的授权仍有效：validate 不看证人
        @Expect(quorum.validate(grant.getOrThrow()), true)
        witnessUp.store(true)
    }

    /** 真实文件目录：跨实例（模拟进程重启）epoch 不回退，旧 epoch 提交被拒 */
    @TestCase
    public func fileDirectoryKeepsEpochAcrossInstances(): Unit {
        let dir = w06TempDir("own")
        try {
            let d1 = FileOwnershipDirectory("${dir}/leases")
            let g1 = d1.acquire("entity-7", "hostA", ttl100())
            @Expect(g1.getOrThrow().epoch, 1)
            // 新实例 = 新进程：编号来自目录，不回退
            let d2 = FileOwnershipDirectory("${dir}/leases")
            let g2 = d2.acquire("entity-7", "hostB", ttl100())
            // hostA 还持有（未释放），hostB 被拒
            @Expect(g2.isNone(), true)
            d1.release(g1.getOrThrow())
            let g3 = d2.acquire("entity-7", "hostB", ttl100())
            @Expect(g3.getOrThrow().epoch, 2)
            @Expect(d2.validate(g3.getOrThrow()), true)
            @Expect(d2.validate(g1.getOrThrow()), false)
        } finally {
            w06Cleanup(dir)
        }
    }

    /**
     * 租约过期接管：hostA 以 50 ms ttl 拿到 g1，轮询（截止 3 s、每 5 ms）等 hostB 获取成功。
     * 断言 epoch 恰好 +1（不回退、不跳代），旧 grant 在目录侧失效。不依赖固定长 sleep。
     */
    @TestCase
    public func fileDirectoryExpiryAllowsTakeover(): Unit {
        let dir = w06TempDir("expire")
        try {
            let d = FileOwnershipDirectory("${dir}/leases")
            let g1 = d.acquire("shard-exp", "hostA", Duration.millisecond * 50).getOrThrow()
            @Expect(g1.epoch, 1)
            var g2: Option<OwnershipGrant> = None<OwnershipGrant>
            let start = wallClockMillis()
            while (g2.isNone() && wallClockMillis() - start < 3000) {
                g2 = d.acquire("shard-exp", "hostB", ttl100())
                if (g2.isNone()) {
                    sleep(Duration.millisecond * 5)
                }
            }
            @Expect(g2.isSome(), true)
            @Expect(g2.getOrThrow().epoch, g1.epoch + 1)
            @Expect(d.validate(g2.getOrThrow()), true)
            // hostA 醒来：它的旧代在目录侧失效
            @Expect(d.validate(g1), false)
        } finally {
            w06Cleanup(dir)
        }
    }
}

func ttl100(): Duration {
    Duration.millisecond * 100
}

@Test
public class CommitStoreTest {
    /** 基本提交：effects + inboxKey + outbox 同提交生效，重复操作返回原回执且效果不重复 */
    @TestCase
    public func commitIsAtomicAndIdempotentByOperationId(): Unit {
        let store = MemoryCommitStore()
        let dir = MemoryOwnershipDirectory()
        let grant = dir.acquire("cart-1", "h1", ttl100()).getOrThrow()
        // 提交前必须先把授权安装到写端（fencing 前置条件），否则写端拒绝一切写入
        store.installOwnership(grant)
        let req = CommitRequest("op-1", 0, [CommitEffect("balance", "100")],
            inboxKey: Some("cart-1#debit"), outbox: [CommitEffect("email", "sent-100")])
        let r1 = store.commit(grant, req)
        @Expect(r1.revision, 1)
        @Expect(r1.epoch, 1)
        // 重复提交同一操作：原回执，revision 不再推进
        let r2 = store.commit(grant, req)
        @Expect(r2.revision, 1)
        @Expect(store.receiptOf("op-1").getOrThrow().revision, 1)
        // 发件箱确认后消失
        @Expect(store.pendingOutbox().size, 1)
        store.acknowledgeOutbox("op-1")
        @Expect(store.pendingOutbox().size, 0)
    }

    /** 内容不同的同 operationId 与重复的收件箱键都被拒；revision 不符抛冲突 */
    @TestCase
    public func conflictingCommitsAreRejected(): Unit {
        let store = MemoryCommitStore()
        let dir = MemoryOwnershipDirectory()
        let grant = dir.acquire("acct", "h1", ttl100()).getOrThrow()
        store.installOwnership(grant)
        store.commit(grant, CommitRequest("op-1", 0, [CommitEffect("k", "v")]))
        // 同 operationId 不同内容
        var dup = false
        try {
            let _ = store.commit(grant, CommitRequest("op-1", 1, [CommitEffect("k2", "v2")]))
        } catch (e: CommitDuplicateException) {
            dup = true
        }
        @Expect(dup, true)
        // revision 不符
        var conflict = false
        try {
            let _ = store.commit(grant, CommitRequest("op-2", 5, [CommitEffect("k", "v")]))
        } catch (e: CommitConflictException) {
            conflict = true
        }
        @Expect(conflict, true)
        // 同收件箱键、不同 operationId：committed 级幂等拒绝
        store.commit(grant, CommitRequest("op-3", 1, [CommitEffect("k", "v")], inboxKey: Some("effect-1")))
        var inboxDup = false
        try {
            let _ = store.commit(grant, CommitRequest("op-4", 2, [CommitEffect("k", "v")], inboxKey: Some("effect-1")))
        } catch (e: CommitDuplicateException) {
            inboxDup = true
        }
        @Expect(inboxDup, true)
    }

    /**
     * 进程暂停：持有者停顿期间被接管后，旧 epoch 的提交在存储侧被 fencing 拒绝——
     * 即使目录校验（被跳过）放行，revision 也不推进、效果不落盘（旧代提交为零）。
     */
    @TestCase
    public func staleEpochCommitIsZeroEvenAfterTakeover(): Unit {
        let store = MemoryCommitStore()
        // 不经目录校验，直接构造旧 epoch 提交（等价于持有者在目录校验后、写入前停顿超时的极端情况）。
        // 新持有者先安装更高一代；旧代从未安装，直接提交必须被 fencing 拒绝。
        let stale = OwnershipGrant("res", 1, "old", 100)
        let fresh = OwnershipGrant("res", 2, "new", 100)
        store.installOwnership(fresh)
        store.commit(fresh, CommitRequest("op-new", 0, [CommitEffect("k", "new")]))
        var rejected = false
        try {
            let _ = store.commit(stale, CommitRequest("op-stale", 1, [CommitEffect("k", "stale")]))
        } catch (e: StaleFencingTokenException) {
            rejected = e.token == 1 && e.highestSeen == 2
        }
        @Expect(rejected, true)
        // 新持有者的数据未被覆盖：revision 仍是 1，读取不到 stale 效果
        @Expect(store.receiptOf("op-new").getOrThrow().revision, 1)
        @Expect(store.receiptOf("op-stale").isNone(), true)
        // 新持有者继续提交正常推进
        let r = store.commit(fresh, CommitRequest("op-new2", 1, [CommitEffect("k", "new2")]))
        @Expect(r.revision, 2)
    }

    /** 真实文件提交端：提交持久（新实例重开读得到），旧 epoch 被拒，跨实例重复键仍去重 */
    @TestCase
    public func fileCommitStorePersistsAndFences(): Unit {
        let dir = w06TempDir("commit")
        try {
            let leases = FileOwnershipDirectory("${dir}/leases")
            let s1 = FileCommitStore("${dir}/store")
            let g1 = leases.acquire("order-1", "h1", ttl100()).getOrThrow()
            s1.installOwnership(g1)
            let r = s1.commit(g1, CommitRequest("op-1", 0, [CommitEffect("total", "42")],
                inboxKey: Some("order-1#submit"), outbox: [CommitEffect("notify", "n1")]))
            @Expect(r.revision, 1)
            // 新实例 = 新进程：回执、发件箱、去重键都从 journal 恢复
            let s2 = FileCommitStore("${dir}/store")
            @Expect(s2.receiptOf("op-1").getOrThrow().revision, 1)
            @Expect(s2.pendingOutbox().size, 1)
            // 跨实例重新安装同一 grant：只续期，epoch 不变
            s2.installOwnership(g1)
            @Expect(s2.currentOwnership("order-1").getOrThrow().epoch, 1)
            var dup = false
            try {
                let _ = s2.commit(g1, CommitRequest("op-1", 1, [CommitEffect("total", "43")]))
            } catch (_: CommitDuplicateException) {
                dup = true
            }
            @Expect(dup, true)
            // 接管：写端安装更高一代后，旧 epoch（1）的提交在存储侧被拒。
            // 注意顺序：必须先装 epoch 2，旧代提交才会被判 Stale（fencing 的定义就是"已见过更高代"）。
            let g2 = OwnershipGrant("order-1", 2, "h1", 100)
            s2.installOwnership(g2)
            var stale = false
            try {
                let _ = s2.commit(OwnershipGrant("order-1", 1, "h1", 100),
                    CommitRequest("op-2", 1, [CommitEffect("total", "stale")]))
            } catch (_: StaleFencingTokenException) {
                stale = true
            }
            @Expect(stale, true)
            // 新 epoch 推进：revision 仍停在 1，op-3 推进到 2
            s2.commit(g2, CommitRequest("op-3", 1, [CommitEffect("total", "43")]))
            @Expect(s2.receiptOf("op-3").getOrThrow().revision, 2)
        } finally {
            w06Cleanup(dir)
        }
    }

    /** 端到端：目录 + 提交端组合，双宿主竞争下旧宿主整条链路（目录 + 存储）都无法提交 */
    @TestCase
    public func endToEndDualHostOnlyNewOwnerCommits(): Unit {
        let dir = MemoryOwnershipDirectory()
        let store = MemoryCommitStore()
        let gA = dir.acquire("acct-1", "hostA", ttl100()).getOrThrow()
        store.installOwnership(gA)
        // hostA 正常提交
        let r1 = store.commit(gA, CommitRequest("op-1", 0, [CommitEffect("bal", "10")]))
        @Expect(r1.revision, 1)
        // hostB 竞争被拒
        @Expect(dir.acquire("acct-1", "hostB", ttl100()).isNone(), true)
        // hostA 暂停 → hostB 接管（直接以新 epoch 模拟：撤销 + 重新授权）
        dir.release(gA)
        let gB = dir.acquire("acct-1", "hostB", ttl100()).getOrThrow()
        @Expect(gB.epoch, 2)
        // hostB 接管：先在写端安装更高一代，再提交
        store.installOwnership(gB)
        @Expect(store.commit(gB, CommitRequest("op-2", 1, [CommitEffect("bal", "20")])).revision, 2)
        // hostA 醒来重试旧操作：目录侧已不认它，即使绕过目录，存储侧 fencing 也拒绝
        @Expect(dir.validate(gA), false)
        var rejected = false
        try {
            let _ = store.commit(gA, CommitRequest("op-3", 2, [CommitEffect("bal", "30")]))
        } catch (_: StaleFencingTokenException) {
            rejected = true
        }
        @Expect(rejected, true)
        @Expect(store.receiptOf("op-3").isNone(), true)
    }
}
