/*
 * CActor Persistence.DurableTopic - 持久化主题：发布后订阅者离线也不丢消息（差距 4.8 的 Durable Subscriber）
 *
 * 与 `DistributedPubSub` 的区别：后者是内存扇出，订阅者离线期间的消息直接丢弃；
 * 这里把每条消息按序号写入 `DurableStateStore`，订阅者用持久游标续读：
 * - `publish` 返回全局递增序号（同一主题内单调）；
 * - `subscribe(name, offsets, handler)` 先补齐游标之后的历史，再接实时投递；
 *   handler 成功返回后才推进游标，崩溃/异常时下次重连会重放（至少一次）；
 * - `retention` 只保留最近 N 条，旧消息按序号删除（游标落后太多时会出现缺口并被明确跳过）。
 *
 * 不承担跨节点复制：存储提供者负责持久性与一致性（例如共享目录/数据库），
 * 主题本身只是"日志 + 游标"的语义层。
 */
package cactor_persistence

import std.collection.*
import std.convert.*
import std.sync.*
import cactor_foundation.hashing.{toHex}
import cactor_foundation.logging.{Logger, Logging}

let log_durable_topic: Logger = Logging.logger("cactor_persistence.durable_topic")

/** 持久订阅句柄：`unsubscribe` 只停止实时投递，已保存的游标保留 */
public class DurableSubscription {
    private let topic: DurableTopic
    private let name: String
    private let offsets: DurableStateStore
    let handler: (Int64, String) -> Unit
    private var active = true

    init(topic: DurableTopic, name: String, offsets: DurableStateStore, handler: (Int64, String) -> Unit) {
        this.topic = topic
        this.name = name
        this.offsets = offsets
        this.handler = handler
    }

    /** 业务处理成功后推进游标 */
    func mark(seq: Int64): Unit {
        topic.saveOffset(name, offsets, seq)
    }

    public prop subscriptionName: String {
        get() { name }
    }

    public func unsubscribe(): Unit {
        if (active) {
            active = false
            topic.removeSubscription(name)
        }
    }

    public func isActive(): Bool {
        active
    }
}

public class DurableTopic {
    private let topic: String
    private let store: DurableStateStore
    private let retention: Int64
    private let lock = Mutex()
    // 主题名可能含任意字符：键里用十六进制，避免与分隔符冲突
    private let prefix: String
    private let metaKey: String
    private let subscriptions = HashMap<String, DurableSubscription>()

    /**
     * @param retention > 0 时只保留最近 N 条消息（发布时按序号删除更早的）
     */
    public init(topic: String, store: DurableStateStore, retention!: Int64 = 0) {
        if (topic.isEmpty()) {
            throw IllegalArgumentException("主题名不能为空")
        }
        if (retention < 0) {
            throw IllegalArgumentException("保留条数不能为负")
        }
        this.topic = topic
        this.store = store
        this.retention = retention
        this.prefix = "topic-msg-${toHex(topic.toArray())}-"
        this.metaKey = "topic-meta-${toHex(topic.toArray())}"
    }

    public prop topicName: String {
        get() { topic }
    }

    /**
     * 发布一条消息，返回其在主题内的序号（从 1 开始单调递增）。
     *
     * `idempotencyKey`（可选，P2-7）：同一非空键重复发布只产生一条消息，后续调用直接返回首次的序号、
     * 不再重复写体/投递。映射存于同一 `DurableStateStore`（键 `topic-idem-<topic>-<key>`）。
     * 一致性边界：映射与"消息体 + 序号推进"不是同一次原子写——若进程恰好崩溃在序号已推进、
     * 幂等映射未落盘之间，重试会再产生一条消息（订阅者本就按序号/业务键幂等）。跨实例并发同一键不保证唯一。
     * 不自动回收映射（调用方以业务 ID 作键并自行控制空间，或处理后 `deleteIdempotencyKey`）。
     */
    public func publish(payload: String, idempotencyKey!: String = ""): Int64 {
        synchronized(lock) {
            if (!idempotencyKey.isEmpty()) {
                match (lookupIdempotent(idempotencyKey)) {
                    case Some(prev) => return prev
                    case None => ()
                }
            }
            let seq = currentSeq() + 1
            // 顺序很重要（P1-18）：先落消息体，再推进 meta 序号。
            // 反过来（先推进序号再写体）若在中途崩溃，会留下"序号被占、消息体永缺"的空洞，订阅者无从发现。
            // 先写体再推进，最坏是"体已写、序号未推进"，下次 publish 用同一序号覆盖，不产生缺口。
            // 修订号用 revisionOf+1：崩溃后重写同一序号、或删除幂等键后重写，都不会撞修订号检查。
            store.upsert(messageKey(seq), store.revisionOf(messageKey(seq)) + 1, payload)
            store.upsert(metaKey, store.revisionOf(metaKey) + 1, "${seq}")
            // 幂等映射放在序号推进之后：正常路径一次即可；上面声明的崩溃窗口会使重试再发一条
            if (!idempotencyKey.isEmpty()) {
                let idemKey = idempotencyKeyOf(idempotencyKey)
                store.upsert(idemKey, store.revisionOf(idemKey) + 1, "${seq}")
            }
            prune(seq)
            // 先快照订阅者再投递：handler 内可能 subscribe/unsubscribe/publish（Cangjie 的
            // synchronized 可重入，不会死锁），但直接遍历活表会在迭代中修改 HashMap 而失效。
            // 投递前再用 contains 过滤掉已退订者，避免给刚退订的订阅者继续投递。
            let snapshot = ArrayList<DurableSubscription>()
            for ((_, sub) in subscriptions) {
                snapshot.add(sub)
            }
            for (sub in snapshot) {
                if (subscriptions.contains(sub.subscriptionName)) {
                    deliver(sub, seq, payload)
                }
            }
            seq
        }
    }

    /** 某幂等键首次发布对应的序号；未使用/已删除返回 None */
    public func idempotentSeq(idempotencyKey: String): Option<Int64> {
        synchronized(lock) {
            lookupIdempotent(idempotencyKey)
        }
    }

    /** 删除幂等键映射，使同一键之后的 publish 视为新消息；返回是否原本存在 */
    public func deleteIdempotencyKey(idempotencyKey: String): Bool {
        if (idempotencyKey.isEmpty()) {
            return false
        }
        synchronized(lock) {
            let key = idempotencyKeyOf(idempotencyKey)
            let revision = store.revisionOf(key)
            if (revision <= 0) {
                return false
            }
            store.delete(key, revision)
            true
        }
    }

    private func idempotencyKeyOf(idempotencyKey: String): String {
        "topic-idem-${toHex(topic.toArray())}-${toHex(idempotencyKey.toArray())}"
    }

    private func lookupIdempotent(idempotencyKey: String): Option<Int64> {
        match (store.get(idempotencyKeyOf(idempotencyKey))) {
            case Some(r) => Int64.tryParse(r.state)
            case None => None<Int64>
        }
    }

    /** 从 fromSeq（含）开始的历史消息，按序号升序 */
    public func history(fromSeq: Int64): Array<(Int64, String)> {
        synchronized(lock) {
            let seqs = retainedSequences()
            let out = ArrayList<(Int64, String)>()
            for (seq in seqs) {
                if (seq >= fromSeq) {
                    match (store.get(messageKey(seq))) {
                        case Some(r) => out.add((seq, r.state))
                        case None => ()
                    }
                }
            }
            out.toArray()
        }
    }

    /**
     * 只回放历史（不注册实时投递）：把游标之后的消息按序号交给 handler，成功一条推进一条。
     * 供"在线扇出 + 持久补齐"组合使用（例如 DistributedPubSub）：回放与随后的在线订阅之间
     * 可能有重叠，业务应按序号/业务键幂等。返回最后一条成功处理的序号（没有则为起始游标）。
     */
    public func replay(name: String, offsets: DurableStateStore, handler: (Int64, String) -> Unit,
        fromSeq!: Int64 = 0): Int64 {
        if (name.isEmpty()) {
            throw IllegalArgumentException("订阅者名称不能为空")
        }
        synchronized(lock) {
            let start = if (fromSeq > 0) { fromSeq } else { offsetOf(name, offsets) + 1 }
            warnIfRetentionGap(name, start)
            var last = start - 1
            for ((seq, payload) in history(start)) {
                try {
                    handler(seq, payload)
                    saveOffset(name, offsets, seq)
                    last = seq
                } catch (_: Exception) {
                    break
                }
            }
            last
        }
    }

    /**
     * 持久订阅：fromSeq > 0 时从该序号开始，否则从已保存游标的下一条开始（首次为 1）。
     * 先补齐历史再接实时；handler 抛异常时该条不推进游标，断开后重连会重放。
     */
    public func subscribe(name: String, offsets: DurableStateStore, handler: (Int64, String) -> Unit,
        fromSeq!: Int64 = 0): DurableSubscription {
        if (name.isEmpty()) {
            throw IllegalArgumentException("订阅者名称不能为空")
        }
        synchronized(lock) {
            if (subscriptions.contains(name)) {
                throw IllegalStateException("订阅者 ${name} 已在主题 ${topic} 上")
            }
            let start = if (fromSeq > 0) { fromSeq } else { offsetOf(name, offsets) + 1 }
            warnIfRetentionGap(name, start)
            // 回放期间持有锁：与并发的 publish 串行，避免历史与实时之间出现缺口/重复
            for ((seq, payload) in history(start)) {
                try {
                    handler(seq, payload)
                    saveOffset(name, offsets, seq)
                } catch (_: Exception) {
                    // 回放中处理失败：停在该条之前，仍注册实时订阅（故障恢复后重连重放）
                    break
                }
            }
            let sub = DurableSubscription(this, name, offsets, handler)
            subscriptions[name] = sub
            sub
        }
    }

    /** 已保存的游标（0 = 从未投递过） */
    public func offsetOf(name: String, offsets: DurableStateStore): Int64 {
        match (offsets.get(offsetKey(name))) {
            case Some(r) => match (Int64.tryParse(r.state)) {
                case Some(v) => v
                case None => 0
            }
            case None => 0
        }
    }

    /** 当前最高序号（0 = 空主题） */
    public func highestSequenceNr(): Int64 {
        synchronized(lock) {
            currentSeq()
        }
    }

    func removeSubscription(name: String): Unit {
        synchronized(lock) {
            subscriptions.remove(name)
        }
    }

    private func deliver(sub: DurableSubscription, seq: Int64, payload: String): Unit {
        // 单一订阅者的处理失败不应影响其他订阅者；游标不推进，重连后重放
        try {
            sub.handler(seq, payload)
            sub.mark(seq)
        } catch (_: Exception) {
            ()
        }
    }

    private func currentSeq(): Int64 {
        match (store.get(metaKey)) {
            case Some(r) => match (Int64.tryParse(r.state)) {
                case Some(v) => v
                case None => 0
            }
            case None => 0
        }
    }

    private func messageKey(seq: Int64): String {
        "${prefix}${seq}"
    }

    private func offsetKey(name: String): String {
        "topic-offset-${toHex(topic.toArray())}-${toHex(name.toArray())}"
    }

    func saveOffset(name: String, offsets: DurableStateStore, seq: Int64): Unit {
        // 游标只增不减：handler 内重入 publish（Cangjie 锁可重入）会让外层稍后用更小的 seq 落盘，
        // 若不防护会把已确认游标回退，导致下次重连重复投递更早的消息。乱序投递同理。
        if (seq <= offsetOf(name, offsets)) {
            return
        }
        let key = offsetKey(name)
        offsets.upsert(key, offsets.revisionOf(key) + 1, "${seq}")
    }

    /** 现存最小序号（无消息返回 0）；retention 删除后会大于 1 */
    private func oldestRetainedSeq(): Int64 {
        let seqs = retainedSequences()
        if (seqs.isEmpty()) { 0 } else { seqs[0] }
    }

    /**
     * retention 造成的历史缺口此前对订阅者静默：游标落后于保留起点时，`history` 只从现存最早一条开始，
     * 中间被删掉的消息既补不回来也无提示。这里至少让运维看见缺了多少（与 P2-6 快照残缺同一思路）。
     */
    private func warnIfRetentionGap(name: String, start: Int64): Unit {
        let oldest = oldestRetainedSeq()
        if (oldest > 0 && start < oldest) {
            log_durable_topic.warn("订阅者 ${name} 从序号 ${start} 起读取，但主题 ${topic} 因 retention 只保留自 ${oldest} 起，" +
                "缺失 ${oldest - start} 条历史消息（无法补齐）")
        }
    }

    /** 现存消息序号（升序；被保留策略删除的会出现缺口） */
    private func retainedSequences(): Array<Int64> {
        let seqs = ArrayList<Int64>()
        for (id in store.persistenceIds()) {
            if (id.startsWith(prefix)) {
                let tail = id[prefix.size..]
                match (Int64.tryParse(tail)) {
                    case Some(seq) => seqs.add(seq)
                    case None => ()
                }
            }
        }
        // 插入排序：序号数量受 retention 约束，且避免额外依赖 std.sort
        for (i in 1..seqs.size) {
            let v = seqs[i]
            var j = i - 1
            while (j >= 0 && seqs[j] > v) {
                seqs[j + 1] = seqs[j]
                j--
            }
            seqs[j + 1] = v
        }
        seqs.toArray()
    }

    private func prune(seq: Int64): Unit {
        if (retention <= 0 || seq <= retention) {
            return
        }
        let old = seq - retention
        let key = messageKey(old)
        let revision = store.revisionOf(key)
        if (revision > 0) {
            store.delete(key, revision)
        }
    }
}
