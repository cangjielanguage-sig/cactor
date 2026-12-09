/*
 * CActor Persistence - 投影（差距 4.12：把事件流投影成可查询读模型）
 *
 * 对标 Akka Projection 的最小语义：
 * - 输入：`ReadJournal.currentEventsByTag(tag)`（跨 persistenceId，按时间戳/标识/序号排序）；
 * - 处理：对每个 persistenceId 记录**已处理序号**，只把新事件交给 `apply`；
 * - 进度：偏移量写入 `DurableStateStore`（复用现有存储，一处键存全部标识的偏移），重启后从断点续跑；
 * - 至少一次：偏移在**每条事件 apply 之后**立即落盘，崩溃时最多重放"已 apply、尚未记偏移"的那一条；
 *   因此 `apply` 必须幂等（按 (persistenceId, sequenceNr) 覆盖写，或天然可重复）。这是 at-least-once
 *   语义下的正确取舍：宁可重复，不能丢失（P1-19）。
 * - 重建：需要全量重建时 `reset()` 后重放，由调用方保证读模型可重建（例如先清空读模型）。
 *
 * 不复活已弃用的 `CQRSBus`：这里只做"事件 → 读模型"的驱动与进度，不绑定具体读模型类型。
 */
package cactor_persistence

import std.collection.*
import std.sync.*
import std.convert.*

public class Projection {
    private let name: String
    private let journal: ReadJournal
    private let offsetStore: DurableStateStore
    private let applyFn: (EventEnvelope) -> Unit
    private let offsetKey: String
    private let lock = Mutex()

    public init(name: String, journal: ReadJournal, offsetStore: DurableStateStore,
        apply: (EventEnvelope) -> Unit) {
        if (name.isEmpty()) {
            throw IllegalArgumentException("投影名称不能为空")
        }
        this.name = name
        this.journal = journal
        this.offsetStore = offsetStore
        this.applyFn = apply
        this.offsetKey = "projection-offset-${name}"
    }

    public prop projectionName: String {
        get() { name }
    }

    /**
     * 应用 tag 下尚未处理的事件；返回本次实际应用的条数。
     * 每个 persistenceId 只应用序号大于已记录偏移的事件；没有新事件时不写存储。
     */
    public func runOnce(tag: String): Int64 {
        synchronized(lock) {
            // 每个 persistenceId 的已处理序号按"每标识一个键"记录（见 offsetOf 注释），
            // 本方法内用局部缓存避免同一标识重复读存储
            let cache = HashMap<String, Int64>()
            var applied: Int64 = 0
            for (env in journal.currentEventsByTag(tag)) {
                let seen = match (cache.get(env.persistenceId)) {
                    case Some(v) => v
                    case None =>
                        let v = readOffset(env.persistenceId)
                        cache[env.persistenceId] = v
                        v
                }
                if (env.sequenceNr > seen) {
                    applyFn(env)
                    // 每条事件后立即落盘**该标识自己的偏移键**（P2-5 写放大修复）：
                    // 此前每应用一条就把整张偏移表重写成一个大 blob（O(标识数) 次写），
                    // 事件多时写放大严重；改为单键 O(1) 写，同时仍满足 P1-19 的"崩溃最多重放一条"。
                    saveOne(env.persistenceId, env.sequenceNr)
                    cache[env.persistenceId] = env.sequenceNr
                    applied++
                }
            }
            applied
        }
    }

    /** 清除全部偏移（读模型由调用方清空/重建），之后 `runOnce` 会从头重放 */
    public func reset(): Unit {
        synchronized(lock) {
            // 删除全部"每标识偏移键"
            for (id in offsetStore.persistenceIds()) {
                if (id.startsWith(pidKeyPrefix())) {
                    let rev = offsetStore.revisionOf(id)
                    if (rev > 0) {
                        offsetStore.delete(id, rev)
                    }
                }
            }
            // 同时清空旧版 blob（兼容仍按 blob 读取的实例/迁移期）
            saveOffsets(HashMap<String, Int64>())
        }
    }

    /** 某持久化标识已处理到的序号（0 表示从未处理） */
    public func offsetOf(persistenceId: String): Int64 {
        synchronized(lock) {
            readOffset(persistenceId)
        }
    }

    /** 每标识偏移键的前缀（用于 reset 时清理） */
    private func pidKeyPrefix(): String {
        "${offsetKey}/"
    }

    private func pidKey(persistenceId: String): String {
        "${pidKeyPrefix()}${persistenceId}"
    }

    /** 读某标识的偏移：优先新格式的单键，缺失时回退旧版 blob（向后兼容） */
    private func readOffset(persistenceId: String): Int64 {
        match (offsetStore.get(pidKey(persistenceId))) {
            case Some(r) => match (Int64.tryParse(r.state)) {
                case Some(v) => v
                case None => 0
            }
            case None => loadOffsets().get(persistenceId) ?? 0
        }
    }

    /** 只写某标识自己的偏移键（O(1)） */
    private func saveOne(persistenceId: String, seq: Int64): Unit {
        let key = pidKey(persistenceId)
        offsetStore.upsert(key, offsetStore.revisionOf(key) + 1, "${seq}")
    }

    private func loadOffsets(): HashMap<String, Int64> {
        let out = HashMap<String, Int64>()
        match (offsetStore.get(offsetKey)) {
            case Some(r) =>
                for (line in r.state.split("\n")) {
                    if (line.isEmpty()) {
                        continue
                    }
                    match (line.indexOf("|")) {
                        case Some(i) =>
                            match (Int64.tryParse(line[0..i])) {
                                case Some(seq) => out[line[(i + 1)..]] = seq
                                case None => ()
                            }
                        case None => ()
                    }
                }
            case None => ()
        }
        out
    }

    private func saveOffsets(offsets: HashMap<String, Int64>): Unit {
        let sb = StringBuilder()
        for ((pid, seq) in offsets) {
            sb.append("${seq}|${pid}\n")
        }
        let revision = offsetStore.revisionOf(offsetKey) + 1
        offsetStore.upsert(offsetKey, revision, sb.toString())
    }
}
