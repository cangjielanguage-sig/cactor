/*
 * P1-26 后半段：共享存储的令牌撤销表（多实例生效）
 *
 * 覆盖：两个 AuthGate 共享同一个 KvStore（模拟两个实例/节点）时，在一侧撤销的令牌，
 * 另一侧也拒绝；未撤销令牌照常通过；不同前缀互不干扰。
 */
package cactor_tests.unit.platform.auth

import std.fs.*
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_platform.auth.*
import cactor_platform.kv.*

func revNow(): Int64 {
    DateTime.now().toUnixTimeStamp().toMilliseconds()
}

@Test
public class KvRevocationTest {
    /** 共享撤销表：A 实例撤销后，B 实例同样拒绝（此前 InMemory 版只在单进程生效） */
    @TestCase
    public func revocationPropagatesAcrossInstances(): Unit {
        let now = revNow()
        let shared = MemoryKvStore()
        let revocation = KvTokenRevocation(shared)
        let gateA = AuthGate("rev-secret", revocation: Some(revocation))
        let gateB = AuthGate("rev-secret", revocation: Some(revocation))
        let tokenA = ScopedTokenCodec.issue("rev-secret", "alice", "/user/a", ["call"],
            ttlMillis: 60_000, nowMillis: now)
        let tokenB = ScopedTokenCodec.issue("rev-secret", "bob", "/user/b", ["call"],
            ttlMillis: 60_000, nowMillis: now)
        // 撤销前两侧都放行
        @Expect(isAllowed(gateA.authenticate(Some(tokenA))), true)
        @Expect(isAllowed(gateB.authenticate(Some(tokenA))), true)
        // 在 A 侧撤销 tokenA 的 tokenId（签名）
        let tokenId = match (ScopedTokenCodec.verify("rev-secret", tokenA, nowMillis: now)) {
            case Valid(t) => t.tokenId
            case _ => ""
        }
        @Expect(tokenId.isEmpty(), false)
        revocation.revoke(tokenId)
        // B 侧现在的同一令牌被拒绝（401），tokenB 不受影响
        match (gateB.authenticate(Some(tokenA))) {
            case Rejected(status, _) => @Expect(status, 401)
            case Allowed(_) => @Fail("撤销应在共享表上对另一实例生效")
        }
        @Expect(isAllowed(gateA.authenticate(Some(tokenB))), true)
        @Expect(revocation.size(), 1)
    }

    /** 空 tokenId 不进入撤销表；不同键前缀隔离 */
    @TestCase
    public func emptyIdAndPrefixIsolation(): Unit {
        let shared = MemoryKvStore()
        let a = KvTokenRevocation(shared, keyPrefix: "env-a")
        let b = KvTokenRevocation(shared, keyPrefix: "env-b")
        a.revoke("")
        @Expect(a.size(), 0)
        a.revoke("sig-1")
        @Expect(a.isRevoked("sig-1"), true)
        @Expect(b.isRevoked("sig-1"), false)
        @Expect(b.size(), 0)
    }

    /** 基于文件 KV 的撤销表：重启后（新实例，同目录）撤销仍生效 */
    @TestCase
    public func fileBackedRevocationSurvivesRestart(): Unit {
        let dir = "/tmp/cactor-rev-${DateTime.now().toUnixTimeStamp().toMilliseconds()}"
        try {
            let first = KvTokenRevocation(FileKvStore(dir))
            first.revoke("sig-persist")
            // 新实例指向同一目录：撤销记录仍在
            let reopened = KvTokenRevocation(FileKvStore(dir))
            @Expect(reopened.isRevoked("sig-persist"), true)
        } finally {
            try {
                remove(dir, recursive: true)
            } catch (_: Exception) {}
        }
    }
}

func isAllowed(decision: AuthDecision): Bool {
    match (decision) {
        case Allowed(_) => true
        case Rejected(_, _) => false
    }
}
