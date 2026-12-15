/*
 * CActor Cluster.DData - Replicator（P2-20 拆分文件）
 *
 * 原 replicator.cj（2381 行）按分区注释拆分，公开 API 不变：
 * - replicator.cj           Replicator Actor、一致性级别（WriteMajority 等）与对外接口
 * - replicator_encoding.cj  状态的文本编码（带长度前缀）
 * - replicator_values.cj    可复制的值（GCounter / LWWMap 等）与 pruning 标记
 */
package cactor_cluster.ddata
import std.sync.*
import std.time.*
import std.collection.*
import std.convert.*
import std.sort.*
import std.random.*
import cactor.api.{CActorSystem}
import cactor_core.actor.{Actor, ActorContext, ActorRef}
import cactor_core.message.{Message, MessageResult, StringMessage}
import cactor_foundation.network.{NetworkAddress}
import cactor_foundation.logging.{Logger, Logging}
import cactor_foundation.coordination.{HybridLogicalClock}
import cactor_remote.{SimpleRemoteManager}
import cactor_core.typed.{TypedPromise}

// ======================= 可复制的值 =======================

/** Replicator 中保存的值：五种 CRDT 之一 */
/** Replicator 中保存的值：七种 CRDT 之一 */
public enum ReplicatedValue {
    | Counter(GCounter)
    | PNCounterValue(PNCounter)
    | GSetValue(GSet)
    | ORSetValue(ORSet)
    | Register(LWWRegister<String>)
    | ORMapValue(ORMap)
    | LWWMapValue(LWWMap)

    public func kind(): String {
        match (this) {
            case Counter(_) => "GCounter"
            case PNCounterValue(_) => "PNCounter"
            case GSetValue(_) => "GSet"
            case ORSetValue(_) => "ORSet"
            case Register(_) => "LWWRegister"
            case ORMapValue(_) => "ORMap"
            case LWWMapValue(_) => "LWWMap"
        }
    }

    /**
     * 值里出现的最大 LWW 时间戳（仅寄存器系有；其余类型为 0）。
     * Replicator 每次应用值后用它推进 HLC（P1-10）：只要本地合并过某个写，
     * 之后 facade 侧的 now() 一定大于它，避免"已看到新值又用更小时间戳覆盖"。
     */
    func maxTimestamp(): Int64 {
        match (this) {
            case Register(r) => r.timestamp
            case LWWMapValue(m) => m.maxTimestamp()
            case _ => 0
        }
    }

    /** 与同类型的值合并；类型不同时抛出 IllegalArgumentException */
    public func merge(other: ReplicatedValue): ReplicatedValue {
        match ((this, other)) {
            case (Counter(a), Counter(b)) => Counter(a.merge(b))
            case (PNCounterValue(a), PNCounterValue(b)) => PNCounterValue(a.merge(b))
            case (GSetValue(a), GSetValue(b)) => GSetValue(a.merge(b))
            case (ORSetValue(a), ORSetValue(b)) => ORSetValue(a.merge(b))
            case (Register(a), Register(b)) => Register(a.merge(b))
            case (ORMapValue(a), ORMapValue(b)) => ORMapValue(a.merge(b))
            case (LWWMapValue(a), LWWMapValue(b)) => LWWMapValue(a.merge(b))
            case _ => throw IllegalArgumentException("不能合并 ${kind()} 与 ${other.kind()}")
        }
    }

    /**
     * 相对 before 的增量（来源 origin 的一次本地修改）；无法表示为增量时返回 None（改发整值）。
     * 计数器、GSet、寄存器的增量是同类型的部分状态，ORSet 的是 ORSetDelta
     */
    func deltaFrom(before: ReplicatedValue, origin: String): Option<ReplicatedDelta> {
        match ((this, before)) {
            case (Counter(a), Counter(b)) => match (a.deltaFrom(b)) {
                case Some(d) => Some(ReplicatedDelta.Partial(Counter(d)))
                case None => None
            }
            case (PNCounterValue(a), PNCounterValue(b)) => match (a.deltaFrom(b)) {
                case Some(d) => Some(ReplicatedDelta.Partial(PNCounterValue(d)))
                case None => None
            }
            case (GSetValue(a), GSetValue(b)) => match (a.deltaFrom(b)) {
                case Some(d) => Some(ReplicatedDelta.Partial(GSetValue(d)))
                case None => None
            }
            case (ORSetValue(a), ORSetValue(b)) => match (a.deltaFrom(b, origin)) {
                case Some(d) => Some(ReplicatedDelta.OrSet(d))
                case None => None
            }
            case (Register(_), Register(_)) => Some(ReplicatedDelta.Partial(this))
            case _ => None
        }
    }

    /** 是否还含被移除节点 removed 的数据（计数器分量、ORSet 的点或版本向量条目） */
    public func needsPruning(removed: String): Bool {
        match (this) {
            case Counter(c) => c.needsPruning(removed)
            case PNCounterValue(c) => c.needsPruning(removed)
            case ORSetValue(o) => o.needsPruning(removed)
            case ORMapValue(m) => m.needsPruning(removed)
            case _ => false
        }
    }

    /** 在值里留下数据的节点（计数器分量、ORSet 的版本向量与点；GSet / 寄存器为空——它们不按节点区分，不需要 pruning） */
    public func modifiedByNodes(): Array<String> {
        match (this) {
            case Counter(c) => c.modifiedByNodes()
            case PNCounterValue(c) => c.modifiedByNodes()
            case ORSetValue(o) => o.modifiedByNodes()
            case ORMapValue(m) => m.modifiedByNodes()
            case _ => Array<String>()
        }
    }

    func prune(removed: String, collapseInto: String): ReplicatedValue {
        match (this) {
            case Counter(c) => Counter(c.prune(removed, collapseInto))
            case PNCounterValue(c) => PNCounterValue(c.prune(removed, collapseInto))
            case ORSetValue(o) => ORSetValue(o.prune(removed, collapseInto))
            case ORMapValue(m) => ORMapValue(m.prune(removed, collapseInto))
            case _ => this
        }
    }

    func cleanup(removed: String): ReplicatedValue {
        match (this) {
            case Counter(c) => Counter(c.cleanup(removed))
            case PNCounterValue(c) => PNCounterValue(c.cleanup(removed))
            case ORSetValue(o) => ORSetValue(o.cleanup(removed))
            case ORMapValue(m) => ORMapValue(m.cleanup(removed))
            case _ => this
        }
    }

    /** 按节点区分的分量个数（计数器的分量、ORSet 的版本向量条目；GSet / 寄存器为 0）：pruning 的观测指标 */
    public func nodeComponents(): Int64 {
        match (this) {
            case Counter(c) => c.componentCount()
            case PNCounterValue(c) => c.componentCount()
            case ORSetValue(o) => o.componentCount()
            case ORMapValue(m) => m.componentCount()
            case _ => 0
        }
    }

    /** 用户可见的值是否相同（用于决定是否通知订阅者） */
    public func sameValue(other: ReplicatedValue): Bool {
        match ((this, other)) {
            case (Counter(a), Counter(b)) => a == b
            case (PNCounterValue(a), PNCounterValue(b)) => a == b
            case (GSetValue(a), GSetValue(b)) => a == b
            case (ORSetValue(a), ORSetValue(b)) => a == b
            case (Register(a), Register(b)) => a.timestamp == b.timestamp && a.node == b.node && a.value == b.value
            case (ORMapValue(a), ORMapValue(b)) => a == b
            case (LWWMapValue(a), LWWMapValue(b)) => a == b
            case _ => false
        }
    }

    public func encode(): String {
        let w = FieldWriter()
        w.put(kind())
        match (this) {
            case Counter(c) => encodeCounter(w, c)
            case PNCounterValue(c) =>
                encodeCounter(w, c.increments)
                encodeCounter(w, c.decrements)
            case GSetValue(g) =>
                let es = g.toArray()
                sort(es)
                w.put(es.size)
                for (e in es) {
                    w.put(e)
                }
            case ORSetValue(o) =>
                encodeORSetBody(w, o)
            case Register(r) =>
                w.put(r.value)
                w.put(r.timestamp)
                w.put(r.node)
            case ORMapValue(m) =>
                // 键值对集合的规范编码与 ORSet 相同（元素已含 key 长度前缀）
                encodeORSetBody(w, m.pairs)
            case LWWMapValue(m) =>
                let ks = sortedKeys(m.entries)
                w.put(ks.size)
                for (k in ks) {
                    let r = m.entries[k]
                    w.put(k)
                    w.put(r.value)
                    w.put(r.timestamp)
                    w.put(r.node)
                }
        }
        w.done()
    }

    /** ORSet 的规范编码（元素与点、版本向量都按键/节点排序） */
    private static func encodeORSetBody(w: FieldWriter, o: ORSet): Unit {
        let es = sortedKeys(o.entries)
        w.put(es.size)
        for (e in es) {
            let dots = o.entries[e].toArray()
            sort(dots)
            w.put(e)
            w.put(dots.size)
            for (d in dots) {
                w.put(d)
            }
        }
        let ns = sortedKeys(o.vv)
        w.put(ns.size)
        for (n in ns) {
            w.put(n)
            w.put(o.vv[n])
        }
    }

    private static func encodeCounter(w: FieldWriter, c: GCounter): Unit {
        let ns = sortedKeys(c.state)
        w.put(ns.size)
        for (n in ns) {
            w.put(n)
            w.put(c.state[n])
        }
    }

    private static func sortedKeys<V>(m: HashMap<String, V>): Array<String> {
        let ks = ArrayList<String>()
        for ((k, _) in m) {
            ks.add(k)
        }
        let arr = ks.toArray()
        sort(arr)
        arr
    }

    /** 内容摘要：规范编码的 64 位 FNV-1a，相同内容在任何节点上相同 */
    public func digest(): String {
        fnv64(encode()).toString()
    }

    public static func decode(text: String): ReplicatedValue {
        decodeFrom(FieldReader(text))
    }

    static func decodeFrom(r: FieldReader): ReplicatedValue {
        match (r.next()) {
            case "GCounter" => Counter(decodeCounter(r))
            case "PNCounter" =>
                let inc = decodeCounter(r)
                let dec = decodeCounter(r)
                PNCounterValue(PNCounter(inc, dec))
            case "GSet" =>
                let n = r.nextInt()
                let set = HashSet<String>()
                for (_ in 0..n) {
                    set.add(r.next())
                }
                GSetValue(GSet(set))
            case "ORSet" => ORSetValue(decodeORSetBody(r))
            case "LWWRegister" =>
                let value = r.next()
                let ts = r.nextInt()
                let node = r.next()
                Register(LWWRegister<String>(value, ts, node))
            case "ORMap" =>
                ORMapValue(ORMap(decodeORSetBody(r)))
            case "LWWMap" =>
                let n = r.nextInt()
                let entries = HashMap<String, LWWRegister<String>>()
                for (_ in 0..n) {
                    let k = r.next()
                    let value = r.next()
                    let ts = r.nextInt()
                    let node = r.next()
                    entries[k] = LWWRegister<String>(value, ts, node)
                }
                LWWMapValue(LWWMap(entries))
            case other => throw IllegalArgumentException("未知的 CRDT 类型: ${other}")
        }
    }

    private static func decodeORSetBody(r: FieldReader): ORSet {
        let n = r.nextInt()
        let entries = HashMap<String, HashSet<String>>()
        for (_ in 0..n) {
            let e = r.next()
            let m = r.nextInt()
            let dots = HashSet<String>()
            for (_ in 0..m) {
                dots.add(r.next())
            }
            entries[e] = dots
        }
        let k = r.nextInt()
        let vv = HashMap<String, Int64>()
        for (_ in 0..k) {
            let node = r.next()
            vv[node] = r.nextInt()
        }
        ORSet(entries, vv)
    }

    private static func decodeCounter(r: FieldReader): GCounter {
        let n = r.nextInt()
        let m = HashMap<String, Int64>()
        for (_ in 0..n) {
            let node = r.next()
            m[node] = r.nextInt()
        }
        GCounter(m)
    }
}

// ======================= pruning 标记（E64，对标 Akka PruningInitialized / PruningPerformed） =======================

/**
 * 一个键上针对某个被移除节点的 pruning 标记（不可变）。
 * - 准备中（performed = false）：owner（发起时的 Leader）等全部成员把自己登记进 seen——
 *   成员登记时以整值推送，它手里该节点的数据随之回到 owner，所以执行时 owner 持有的是该节点数据的最终值；
 * - 已执行（performed = true）：owner 已把该节点的数据并入自己的分量；任何节点合并前先剥掉该节点的数据，
 *   陈旧副本里的数据不会被重复计数、也不会让已删除的元素复活。performedAt（墙钟毫秒）后 TTL 到期即删除标记
 */
class PruningMarker {
    let owner: String
    let seen: HashSet<String>
    let performed: Bool
    let performedAt: Int64

    init(owner: String, seen: HashSet<String>, performed: Bool, performedAt: Int64) {
        this.owner = owner
        this.seen = seen
        this.performed = performed
        this.performedAt = performedAt
    }

    static func initialized(owner: String): PruningMarker {
        let s = HashSet<String>()
        s.add(owner)
        PruningMarker(owner, s, false, 0)
    }

    func withSeen(node: String): PruningMarker {
        let s = HashSet<String>(seen)
        s.add(node)
        PruningMarker(owner, s, false, 0)
    }

    /** 已执行的胜出（取较晚的执行时间）；都在准备中时同一发起者合并 seen，不同发起者取标识较小的（确定性） */
    func merge(other: PruningMarker): PruningMarker {
        if (performed || other.performed) {
            let at = if (performed && other.performed) {
                max(performedAt, other.performedAt)
            } else if (performed) {
                performedAt
            } else {
                other.performedAt
            }
            return PruningMarker(if (performed) { owner } else { other.owner }, HashSet<String>(), true, at)
        }
        if (owner == other.owner) {
            let s = HashSet<String>(seen)
            s.add(all: other.seen)
            return PruningMarker(owner, s, false, 0)
        }
        if (owner < other.owner) { this } else { other }
    }

    func same(other: PruningMarker): Bool {
        if (owner != other.owner || performed != other.performed || performedAt != other.performedAt ||
            seen.size != other.seen.size) {
            return false
        }
        for (n in seen) {
            if (!other.seen.contains(n)) {
                return false
            }
        }
        true
    }
}

func mergeMarkers(a: Option<HashMap<String, PruningMarker>>, b: HashMap<String, PruningMarker>): HashMap<String, PruningMarker> {
    let out = HashMap<String, PruningMarker>()
    if (let Some(m) <- a) {
        for ((r, x) in m) {
            out[r] = x
        }
    }
    for ((r, x) in b) {
        out[r] = match (out.get(r)) {
            case Some(y) => y.merge(x)
            case None => x
        }
    }
    out
}

func sameMarkers(a: Option<HashMap<String, PruningMarker>>, b: HashMap<String, PruningMarker>): Bool {
    let m = a ?? HashMap<String, PruningMarker>()
    if (m.size != b.size) {
        return false
    }
    for ((r, x) in b) {
        match (m.get(r)) {
            case Some(y) where y.same(x) => ()
            case _ => return false
        }
    }
    true
}

/** 规范编码（按被移除节点、seen 排序）：相同标记在任何节点上编码相同，摘要才能比较 */
func encodeMarkers(w: FieldWriter, markers: Option<HashMap<String, PruningMarker>>): Unit {
    let m = markers ?? HashMap<String, PruningMarker>()
    let rs = ArrayList<String>()
    for ((r, _) in m) {
        rs.add(r)
    }
    let arr = rs.toArray()
    sort(arr)
    w.put(arr.size)
    for (r in arr) {
        let x = m[r]
        w.put(r)
        w.put(x.owner)
        w.put(if (x.performed) { 1 } else { 0 })
        w.put(x.performedAt)
        let seen = x.seen.toArray()
        sort(seen)
        w.put(seen.size)
        for (n in seen) {
            w.put(n)
        }
    }
}

func decodeMarkers(r: FieldReader): HashMap<String, PruningMarker> {
    let n = r.nextInt()
    let m = HashMap<String, PruningMarker>()
    for (_ in 0..n) {
        let removed = r.next()
        let owner = r.next()
        let performed = r.nextInt() == 1
        let at = r.nextInt()
        let k = r.nextInt()
        let seen = HashSet<String>()
        for (_ in 0..k) {
            seen.add(r.next())
        }
        m[removed] = PruningMarker(owner, seen, performed, at)
    }
    m
}

/** "地址#uid" -> (地址, uid)；不是这种形式时为 None */
func splitNode(node: String): Option<(String, String)> {
    match (node.lastIndexOf("#")) {
        case Some(i) where i > 0 && i + 1 < node.size => Some((node[..i], node[i + 1..]))
        case _ => None
    }
}

func wallNowMillis(): Int64 {
    DateTime.now().toUnixTimeStamp().toMilliseconds()
}

/** pruning 需要的成员视图：本节点是否 Leader、当前成员（未 Down）的节点标识 */
class PruningMembership {
    let isLeader: () -> Bool
    let members: () -> Array<String>

    init(isLeader: () -> Bool, members: () -> Array<String>) {
        this.isLeader = isLeader
        this.members = members
    }
}

/** pruning 标记默认保留 6 小时（同 Akka pruning-marker-time-to-live） */
public let DEFAULT_PRUNING_MARKER_TTL: Duration = Duration.hour * 6

/**
 * Replicator 协议版本：2 = 增量 / 整值报文带（来源, 键）序号（DL / DQ），一致性读写与反熵报文附带 pruning 标记（E64）。
 * 3 = 所有报文以版本、类型、远程地址和启动 UID 开头，含原先无来源的反熵整值 S。
 * 作为内置兼容键 cactor.ddata.protocol 参与集群加入检查（E42）：报文格式不同的节点不能混部
 */
public let REPLICATOR_PROTOCOL_VERSION: String = "3"

/** 默认每隔多久检查一次 pruning（扫描全部键；Akka 默认 120 s，这里的扫描只看节点集合，代价小得多） */
public let DEFAULT_PRUNING_INTERVAL: Duration = Duration.second * 5

/**
 * 节点被移除后等多久才发起 pruning（Akka max-pruning-dissemination 默认 300 s）：
 * 让它生前发出、还在途中的更新先传遍集群，否则这些更新会在 pruning 后被丢弃
 */
public let DEFAULT_PRUNING_DISSEMINATION: Duration = Duration.second * 60

/** 推送给对等节点的一次更新：部分状态（merge 即可）、ORSet 增量（按序应用）、整值（merge 并补齐序号） */
enum ReplicatedDelta {
    | Partial(ReplicatedValue)
    | OrSet(ORSetDelta)
    | Full(ReplicatedValue)

    func encode(w: FieldWriter): Unit {
        match (this) {
            case Partial(v) =>
                w.put("P")
                w.sb.append(v.encode())
            case Full(v) =>
                w.put("F")
                w.sb.append(v.encode())
            case OrSet(d) =>
                w.put("O")
                w.put(d.origin)
                w.put(d.originSeq)
                encodeDots(w, d.added)
                encodeDots(w, d.removed)
        }
    }

    private static func encodeDots(w: FieldWriter, m: HashMap<String, HashSet<String>>): Unit {
        w.put(m.size)
        for ((e, dots) in m) {
            w.put(e)
            w.put(dots.size)
            for (d in dots) {
                w.put(d)
            }
        }
    }

    private static func decodeDots(r: FieldReader): HashMap<String, HashSet<String>> {
        let n = r.nextInt()
        let m = HashMap<String, HashSet<String>>()
        for (_ in 0..n) {
            let e = r.next()
            let k = r.nextInt()
            let dots = HashSet<String>()
            for (_ in 0..k) {
                dots.add(r.next())
            }
            m[e] = dots
        }
        m
    }

    static func decodeFrom(r: FieldReader): ReplicatedDelta {
        match (r.next()) {
            case "P" => Partial(ReplicatedValue.decodeFrom(r))
            case "F" => Full(ReplicatedValue.decodeFrom(r))
            case "O" =>
                let origin = r.next()
                let seq = r.nextInt()
                let added = decodeDots(r)
                let removed = decodeDots(r)
                OrSet(ORSetDelta(origin, seq, added, removed))
            case other => throw IllegalArgumentException("未知的增量类型: ${other}")
        }
    }
}

@OverflowWrapping
func fnv64(s: String): UInt64 {
    var h: UInt64 = 0xcbf29ce484222325
    for (b in s) {
        h = h ^ UInt64(b)
        h = h * 0x100000001b3
    }
    h
}

let log_replicator: Logger = Logging.logger("cactor_cluster.ddata.replicator")

