/*
 * CActor Platform.Auth - 基于共享 KV 的令牌撤销表（P1-26 后半段）
 *
 * 内存撤销表（InMemoryTokenRevocation）只在单个进程内生效：多节点部署时，
 * 在 A 节点撤销的令牌到了 B 节点仍然有效。这里把撤销记录放进 `KvStore`：
 *   - 接入 DData 的 `DDataKvStore` 时，各节点最终一致地看到同一份撤销记录（多主、非强一致）；
 *   - 接入 `FileKvStore` / `MemoryKvStore` 时是单节点精确实现；
 *   - 接入外部 KV 时可获得该 KV 自身的一致性级别。
 *
 * 令牌自包含，撤销只需保存少量被主动撤销的 tokenId（签名 hex），无需存全量令牌。
 * 注意 DData 下撤销是"最终可见"：刚撤销后极短时间内其他节点可能仍放行（通常远小于一个 gossip 周期），
 * 需要"撤销立即全局生效"的部署应使用强一致 KV 实现。
 */
package cactor_platform.auth

import cactor_platform.kv.{KvStore}

public class KvTokenRevocation <: TokenRevocation {
    private let store: KvStore
    private let keyPrefix: String

    /** @param keyPrefix 撤销记录的键前缀；不同网关/环境可用不同前缀隔离 */
    public init(store: KvStore, keyPrefix!: String = "token-revoked") {
        if (keyPrefix.isEmpty() || keyPrefix.contains("|")) {
            throw IllegalArgumentException("撤销表键前缀不能为空或包含 '|': ${keyPrefix}")
        }
        this.store = store
        this.keyPrefix = keyPrefix
    }

    private func keyOf(tokenId: String): String {
        "${keyPrefix}/${tokenId}"
    }

    public func revoke(tokenId: String): Unit {
        if (tokenId.isEmpty()) {
            return
        }
        store.put(keyOf(tokenId), "1")
    }

    public func isRevoked(tokenId: String): Bool {
        if (tokenId.isEmpty()) {
            return false
        }
        store.get(keyOf(tokenId)).isSome()
    }

    /** 当前撤销的令牌数（诊断；DData 下是本地视图） */
    public func size(): Int64 {
        Int64(store.list("${keyPrefix}/").size)
    }
}
