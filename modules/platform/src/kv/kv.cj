/*
 * CActor Platform.KV - 共享键值（F6 / AR9）
 *
 * 三种实现共用 `KvStore` 接口：
 *   - `DDataKvStore`：值存 LWWMap（最后写入者胜，按 (时间戳, 节点) 决胜负），计数存 PNCounter；
 *     本地读写与既有 DData 一致，`getMajority` 走 `ReadConsistency.ReadMajority`，
 *     拿不到足够副本时明确抛 `KvReadConsistencyException`（不返回可能过期的旧值冒充成功）；
 *   - `FileKvStore`：单节点文件持久化，复用 `FileDurableStateStore` 的原子 rename 与修订号 CAS；
 *     进程内并发由互斥锁串行化，跨进程写入需外部租约（见 F6 的说明）；
 *   - `MemoryKvStore`：单节点进程内实现，便于测试与不需要持久化的场景。
 *
 * 语义边界：DData 是多主最终一致，不提供线性一致；需要强一致时实现同一接口接外部 KV。
 * LWW 的写时间戳由 Replicator 的混合逻辑时钟（HLC）生成，跨节点同一毫秒/时钟偏移时按 (时间戳, 节点) 决胜，
 * 且本节点合并过更晚的写之后，其后续写一定带更大时间戳（P1-10）。
 */
package cactor_platform.kv

import std.collection.*
import std.convert.*
import std.sync.*
import std.time.*
import cactor_cluster.ddata.*
import cactor_foundation.coordination.{Lease}
import cactor_persistence.{DurableStateStore, FileDurableStateStore, FencedDurableStateStore,
    FileFencingTokenStore}

/** 读多数超时/副本不足：读到失败必须明确，不能拿本地旧值当成功 */
public class KvReadConsistencyException <: Exception {
    public init(message: String) {
        super(message)
    }
}

/** 共享键值接口（生产接外部 KV 时实现同一接口即可） */
public interface KvStore {
    func get(key: String): Option<String>
    func getMajority(key: String, timeout!: Duration): Option<String>
    func put(key: String, value: String): Unit
    func delete(key: String): Bool
    func keys(): Array<String>
    func list(prefix: String): Array<String>
    /** 原子加：返回加完之后的值（跨节点为 PNCounter 合并值） */
    func incr(key: String, delta: Int64): Int64

    /**
     * 读计数器当前值（与 incr 同一键空间）。默认实现按 `get` 的数值解析（File/Memory 的 incr 写的就是数值）；
     * DData 覆写为读 PNCounter（它的 `incr` 与 `get` 分属两个键空间）。
     */
    func counterValue(key: String): Int64 {
        match (get(key)) {
            case Some(v) => match (Int64.tryParse(v)) {
                case Some(n) => n
                case None => 0
            }
            case None => 0
        }
    }
}

/**
 * 基于集群 DData 的共享 KV。
 *
 * @param replicator 本节点的 Replicator（与集群其他节点共用同一个 DDoc key 即可互见）
 * @param namespace DDoc 命名空间；不同业务用不同 namespace 互不干扰
 */
public class DDataKvStore <: KvStore {
    private let replicator: Replicator
    private let namespace: String

    public init(replicator: Replicator, namespace!: String = "kv") {
        if (namespace.isEmpty() || namespace.contains("|")) {
            throw IllegalArgumentException("KV namespace 不能为空或包含 '|'")
        }
        this.replicator = replicator
        this.namespace = namespace
    }

    private func mapKey(): String {
        "kv-map/${namespace}"
    }

    private func counterKey(key: String): String {
        "kv-counter/${namespace}/${key}"
    }

    public func get(key: String): Option<String> {
        replicator.lwwMapGet(mapKey(), key)
    }

    public func getMajority(key: String, timeout!: Duration): Option<String> {
        let merged = try {
            replicator.getWith(mapKey(), ReadConsistency.ReadMajority(timeout)).get(timeout)
        } catch (e: Exception) {
            throw KvReadConsistencyException("KV 读多数失败（${timeout.toMilliseconds()}ms）：${e.message}")
        }
        match (merged) {
            case Some(LWWMapValue(m)) => m.get(key)
            case _ => None<String>
        }
    }

    public func put(key: String, value: String): Unit {
        // 时间戳由 Replicator 的 HLC 生成（P1-10），不再用调用方墙钟，避免时钟偏移导致旧写覆盖新写
        replicator.putInLWWMap(mapKey(), key, value)
    }

    public func delete(key: String): Bool {
        let existed = get(key).isSome()
        replicator.removeFromLWWMap(mapKey(), key)
        existed
    }

    public func keys(): Array<String> {
        match (replicator.get(mapKey())) {
            case Some(LWWMapValue(m)) => m.keys()
            case _ => Array<String>()
        }
    }

    public func list(prefix: String): Array<String> {
        let out = ArrayList<String>()
        for (k in keys()) {
            if (k.startsWith(prefix)) {
                out.add(k)
            }
        }
        out.toArray()
    }

    /**
     * 原子加：返回值保证 **≥ 本节点已合并本次增量**（`incrementCounter` 同步等待本地生效后读取）。
     *
     * 跨节点可见性是最终一致：其他节点并发写入的增量可能还没合并过来，所以这里返回的是
     * "本地视图 + 本次写入"，不是全局线性一致的最新值；需要读全局多数派请用 `getMajority`。
     */
    public func incr(key: String, delta: Int64): Int64 {
        // incrementCounter 内部走同步 update（等待 Replicator Actor 应用本次增量），因此随后的
        // counterValue 一定包含这次写入；不会出现"加完立刻读还是旧值"。
        replicator.incrementCounter(counterKey(key), delta)
        replicator.counterValue(counterKey(key))
    }

    /** 读 PNCounter 当前值（与 incr 同一键空间） */
    public func counterValue(key: String): Int64 {
        replicator.counterValue(counterKey(key))
    }
}

/**
 * 单节点文件 KV（F6 的第二种本地实现，原计划中的 SqliteKvStore）。
 *
 * 不引入 SQLite 依赖：每个 key 对应 `FileDurableStateStore` 的一条记录，
 * 写入走"临时文件 + 原子 rename"，修订号检查与写入在同一把锁内完成。
 * 进程内并发由本类的互斥锁串行化；**跨进程**写入时两个实例会因修订号冲突抛
 * `DurableStateConflictException`，需要跨进程独占时由调用方持有 `foundation` 的 `Lease`
 * （与持久化层的 fencing 语义一致）。
 */
public class FileKvStore <: KvStore {
    private let store: DurableStateStore
    private let lock = Mutex()

    /** 以目录为根创建：目录不存在会自动创建 */
    public init(basePath: String) {
        this.store = FileDurableStateStore(basePath)
    }

    /** 复用现有 DurableStateStore（便于嵌入其它存储或测试） */
    public init(store: DurableStateStore) {
        this.store = store
    }

    /**
     * 带租约的文件 KV（F6 的"单节点文件 + 租约"形态）：
     * 写入经 `FencedDurableStateStore` + `FileFencingTokenStore` 校验 fencing token，
     * 未持有租约时抛 `LeaseNotHeldException`，被新持有者取代的旧 token 写入抛
     * `StaleFencingTokenException`（两者都是 `PersistenceException` 的子类）。
     * 读操作不受租约约束；resource 取租约名，同一租约保护的所有 key 共享 token 序列。
     */
    public init(basePath: String, lease: Lease) {
        this.store = FencedDurableStateStore(
            FileDurableStateStore(basePath),
            FileFencingTokenStore("${basePath}/fencing"),
            lease)
    }

    private func idOf(key: String): String {
        "kv/${key}"
    }

    public func get(key: String): Option<String> {
        synchronized(lock) {
            match (store.get(idOf(key))) {
                case Some(r) => Some(r.state)
                case None => None<String>
            }
        }
    }

    public func getMajority(key: String, timeout!: Duration): Option<String> {
        // 单节点即多数派：没有副本概念，过半读等价于本地读（不引入额外一致性等待）
        get(key)
    }

    public func put(key: String, value: String): Unit {
        synchronized(lock) {
            let id = idOf(key)
            store.upsert(id, store.revisionOf(id) + 1, value)
        }
    }

    public func delete(key: String): Bool {
        synchronized(lock) {
            let id = idOf(key)
            match (store.get(id)) {
                case Some(r) =>
                    // 删除留下墓碑：修订号不回退，旧写者的过期 revision 会被拒绝
                    store.delete(id, r.revision)
                    true
                case None => false
            }
        }
    }

    public func keys(): Array<String> {
        synchronized(lock) {
            let prefix = "kv/"
            let out = ArrayList<String>()
            for (id in store.persistenceIds()) {
                if (id.startsWith(prefix)) {
                    out.add(id[prefix.size..])
                }
            }
            out.toArray()
        }
    }

    public func list(prefix: String): Array<String> {
        let out = ArrayList<String>()
        for (k in keys()) {
            if (k.startsWith(prefix)) {
                out.add(k)
            }
        }
        out.toArray()
    }

    public func incr(key: String, delta: Int64): Int64 {
        synchronized(lock) {
            let id = idOf(key)
            let revision = store.revisionOf(id)
            let current = match (store.get(id)) {
                // 已有值不是整数时不能静默按 0 处理：那会把一次真实计数悄悄清零并写回（P1-28）
                case Some(r) => match (Int64.tryParse(r.state)) {
                    case Some(n) => n
                    case None => throw IllegalStateException("KV incr: 键 ${key} 的现有值不是整数：${r.state}")
                }
                case None => 0
            }
            let next = current + delta
            store.upsert(id, revision + 1, next.toString())
            next
        }
    }
}

/** 单节点进程内 KV：与 DData 语义尽量一致（LWW 不需要，直接覆盖），并发安全 */
public class MemoryKvStore <: KvStore {
    private let lock = Mutex()
    private let values = HashMap<String, String>()

    public init() {}

    public func get(key: String): Option<String> {
        synchronized(lock) {
            values.get(key)
        }
    }

    public func getMajority(key: String, timeout!: Duration): Option<String> {
        // 单节点即多数派：进程内唯一副本，过半读等价于本地读
        get(key)
    }

    public func put(key: String, value: String): Unit {
        synchronized(lock) {
            values[key] = value
        }
    }

    public func delete(key: String): Bool {
        synchronized(lock) {
            values.remove(key).isSome()
        }
    }

    public func keys(): Array<String> {
        synchronized(lock) {
            let out = ArrayList<String>()
            for ((k, _) in values) {
                out.add(k)
            }
            out.toArray()
        }
    }

    public func list(prefix: String): Array<String> {
        let out = ArrayList<String>()
        for (k in keys()) {
            if (k.startsWith(prefix)) {
                out.add(k)
            }
        }
        out.toArray()
    }

    public func incr(key: String, delta: Int64): Int64 {
        synchronized(lock) {
            let current = match (values.get(key)) {
                case Some(v) => match (Int64.tryParse(v)) {
                    case Some(n) => n
                    case None => throw IllegalStateException("KV incr: 键 ${key} 的现有值不是整数：${v}")
                }
                case None => 0
            }
            let next = current + delta
            values[key] = next.toString()
            next
        }
    }
}
