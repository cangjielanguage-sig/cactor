/*
 * CActor Cluster - 成员管理（P2-20 拆分文件）
 *
 * 原 membership.cj（2236 行）按分区注释拆为同包多个文件，公开 API 不变：
 * - membership.cj            ClusterMembership 守护 Actor 与对外接口
 * - membership_member.cj     成员（Member）与成员状态
 * - membership_gossip.cj     成员视图的 gossip 传播
 * - membership_events.cj     集群事件与设置
 * - membership_compat.cj     加入时的哈希/协议版本兼容检查（E42）
 */
package cactor_cluster.membership
import std.sync.*
import std.time.*
import std.random.*
import std.collection.*
import std.sort.*
import std.convert.*
import cactor.api.{CActorSystem}
import cactor_runtime.lifecycle.CoordinatedShutdown
import cactor_core.actor.{Actor, ActorContext, ActorRef}
import cactor_core.message.{Message, MessageResult, StringMessage}
import cactor_foundation.network.{NetworkAddress}
import cactor_foundation.detector.{PhiAccrualFailureDetector, monotonicMillis}
import cactor_foundation.config.{LayeredConfig, ConfigException}
import cactor_foundation.logging.{Logging}
import cactor_remote.{SimpleRemoteManager}
import cactor_cluster.ddata.{FieldWriter, FieldReader, REPLICATOR_PROTOCOL_VERSION}

// ======================= Gossip =======================

/** 某个观察者（某个实例）看到的不可达成员（只有观察者自己修改，版本号递增） */
class ReachRow {
    let version: Int64
    let subjects: HashSet<String>
    // 观察者的启动标识：同一地址重启后版本号从 0 重新计数，旧实例的行不能压过新实例的行
    let uid: UInt64

    init(version: Int64, subjects: HashSet<String>, uid: UInt64) {
        this.version = version
        this.subjects = subjects
        this.uid = uid
    }
}

/** 一份成员视图（不可变） */
class Gossip {
    // 地址 -> 该地址当前的实例（同一地址同一时刻只保留一个实例的记录）
    let members: HashMap<String, Member>
    let seen: HashSet<String>
    // 可达性表：观察者 -> 它看到的不可达成员（随 gossip 传播，合并时每个观察者取版本更高的一行）
    let rows: HashMap<String, ReachRow>
    // 已被移除的实例（"地址#uid" -> 移除时的墙钟毫秒）：合并取并集（同一实例取较大的时间），
    // 成员表里不再保留它们的记录；超过 pruneTombstonesAfter 后各节点按这里带的时间一致地清除
    let tombstones: HashMap<String, Int64>

    init(members: HashMap<String, Member>, seen: HashSet<String>) {
        this(members, seen, HashMap<String, ReachRow>(), HashMap<String, Int64>())
    }

    init(members: HashMap<String, Member>, seen: HashSet<String>, rows: HashMap<String, ReachRow>,
        tombstones: HashMap<String, Int64>) {
        this.members = members
        this.seen = seen
        this.rows = rows
        this.tombstones = tombstones
    }

    /** 每个观察者只保留与其当前实例 uid 一致的行；同一实例取版本更高的一行 */
    static func mergeRows(a: HashMap<String, ReachRow>, b: HashMap<String, ReachRow>, m: HashMap<String, Member>): HashMap<String, ReachRow> {
        let r = HashMap<String, ReachRow>()
        for (src in [a, b]) {
            for ((obs, row) in src) {
                match (m.get(obs)) {
                    case Some(mb) where mb.uid == row.uid => ()
                    case _ => continue
                }
                match (r.get(obs)) {
                    case Some(cur) where cur.version >= row.version => ()
                    case _ => r[obs] = row
                }
            }
        }
        r
    }

    static func sameRows(x: HashMap<String, ReachRow>, y: HashMap<String, ReachRow>): Bool {
        if (x.size != y.size) {
            return false
        }
        for ((k, v) in x) {
            match (y.get(k)) {
                case Some(w) where w.version == v.version && w.uid == v.uid => ()
                case _ => return false
            }
        }
        true
    }

    func withRow(observer: String, row: ReachRow): Gossip {
        let r = HashMap<String, ReachRow>(rows)
        r[observer] = row
        Gossip(members, seen, r, tombstones)
    }

    /** 同一实例的两条记录：状态取更靠后者，upNumber 取非零最小值 */
    private static func mergeSame(x: Member, y: Member): Member {
        let status = if (y.status.rank() > x.status.rank()) { y.status } else { x.status }
        let up = if (x.upNumber == 0) {
            y.upNumber
        } else if (y.upNumber == 0) {
            x.upNumber
        } else {
            min(x.upNumber, y.upNumber)
        }
        // 角色取并集：旧版节点发来的记录没有角色段，若简单取一侧会把新节点的角色抹掉
        let all = ArrayList<String>()
        for (r in x.roles) {
            all.add(r)
        }
        for (r in y.roles) {
            all.add(r)
        }
        // 数据中心：优先非默认值（旧节点发来的记录没有该段，不能把真实 DC 覆盖成 default）；
        // 两侧都非默认且不同时取字典序较大者，保证合并确定
        let dc = if (x.dataCenter == DEFAULT_DATA_CENTER) {
            y.dataCenter
        } else if (y.dataCenter == DEFAULT_DATA_CENTER) {
            x.dataCenter
        } else {
            if (x.dataCenter >= y.dataCenter) { x.dataCenter } else { y.dataCenter }
        }
        Member(x.address, status, up, x.uid, all.toArray(), dc)
    }

    /** 墓碑里的实例一律视为 Removed */
    private static func buried(x: Member, tomb: HashMap<String, Int64>): Member {
        if (x.status != MemberStatus.Removed && tomb.contains(x.uniqueAddress())) {
            x.withStatus(MemberStatus.Removed)
        } else {
            x
        }
    }

    /**
     * 同一地址、不同实例的两条记录：活着的（不在墓碑中、未 Removed）胜出。
     * 新实例只有在旧实例被移除、并记入墓碑之后才会被接纳，带着新实例的 gossip 必然带着旧实例的墓碑，
     * 所以迟到的旧视图（旧实例仍是 Up）合并后也会让位给新实例。两者都活着或都已移除时取 uid 大者，保证合并确定
     */
    private static func pick(x: Member, y: Member, tomb: HashMap<String, Int64>): Member {
        if (x.uid == y.uid) {
            return buried(mergeSame(x, y), tomb)
        }
        let bx = buried(x, tomb)
        let by = buried(y, tomb)
        let xDead = bx.status == MemberStatus.Removed
        let yDead = by.status == MemberStatus.Removed
        if (xDead != yDead) {
            return if (xDead) { by } else { bx }
        }
        if (bx.uid > by.uid) { bx } else { by }
    }

    static func mergeTombstones(a: HashMap<String, Int64>, b: HashMap<String, Int64>): HashMap<String, Int64> {
        let tomb = HashMap<String, Int64>(a)
        for ((k, at) in b) {
            match (tomb.get(k)) {
                case Some(cur) where cur >= at => ()
                case _ => tomb[k] = at
            }
        }
        tomb
    }

    /**
     * 合并：墓碑取并集；同一地址的记录按 pick 选出，已移除（在墓碑中或状态为 Removed）的记录不保留——
     * 被移除的成员只以墓碑的形式存在（E12′，N14），成员表的大小只随当前成员变化
     */
    static func merge(a: Gossip, b: Gossip): Gossip {
        let tomb = mergeTombstones(a.tombstones, b.tombstones)
        let m = HashMap<String, Member>()
        for ((addr, ma) in a.members) {
            let x = match (b.members.get(addr)) {
                case Some(mb) => pick(ma, mb, tomb)
                case None => buried(ma, tomb)
            }
            if (x.status != MemberStatus.Removed) {
                m[addr] = x
            }
        }
        for ((addr, mb) in b.members) {
            if (!a.members.contains(addr)) {
                let x = buried(mb, tomb)
                if (x.status != MemberStatus.Removed) {
                    m[addr] = x
                }
            }
        }
        let seen = HashSet<String>()
        if (sameState(m, tomb, a)) {
            seen.add(all: a.seen)
        }
        if (sameState(m, tomb, b)) {
            seen.add(all: b.seen)
        }
        Gossip(m, seen, mergeRows(a.rows, b.rows, m), tomb)
    }

    private static func sameState(m: HashMap<String, Member>, tomb: HashMap<String, Int64>, g: Gossip): Bool {
        tomb.size == g.tombstones.size && sameMembers(m, g.members)
    }

    static func sameMembers(x: HashMap<String, Member>, y: HashMap<String, Member>): Bool {
        if (x.size != y.size) {
            return false
        }
        for ((k, v) in x) {
            match (y.get(k)) {
                case Some(w) where v.sameAs(w) => ()
                case _ => return false
            }
        }
        true
    }

    func withMembers(m: HashMap<String, Member>, self: String): Gossip {
        withMembers(m, self, tombstones)
    }

    func withMembers(m: HashMap<String, Member>, self: String, tomb: HashMap<String, Int64>): Gossip {
        let seen = HashSet<String>()
        seen.add(self)
        // 地址上换了新实例时，旧实例的可达性行随即作废（否则要等下一次合并才被过滤，期间会被当成间接连接的证据）
        let live = HashMap<String, ReachRow>()
        for ((obs, row) in rows) {
            match (m.get(obs)) {
                case Some(mb) where mb.uid == row.uid => live[obs] = row
                case _ => ()
            }
        }
        Gossip(m, seen, live, tomb)
    }

    func seenBy(addr: String): Gossip {
        if (seen.contains(addr)) {
            return this
        }
        let s = HashSet<String>(seen)
        s.add(addr)
        Gossip(members, s, rows, tombstones)
    }

    /** 该地址当前记录的实例是否就是 uid 这一个 */
    func hasInstance(addr: String, uid: UInt64): Bool {
        match (members.get(addr)) {
            case Some(m) => m.uid == uid
            case None => false
        }
    }

    func encode(): String {
        let w = FieldWriter()
        w.put(members.size)
        for ((_, m) in members) {
            w.put(m.address)
            w.put(m.status.toString())
            w.put(m.upNumber)
            w.put(m.uid.toString())
        }
        w.put(seen.size)
        for (s in seen) {
            w.put(s)
        }
        // 已离开成员表（或已被同址新实例替换）的观察者不再传播
        let live = ArrayList<(String, ReachRow)>()
        for ((obs, row) in rows) {
            if (hasInstance(obs, row.uid)) {
                live.add((obs, row))
            }
        }
        w.put(live.size)
        for ((obs, row) in live) {
            w.put(obs)
            w.put(row.uid.toString())
            w.put(row.version)
            w.put(row.subjects.size)
            for (x in row.subjects) {
                w.put(x)
            }
        }
        w.put(tombstones.size)
        for ((t, at) in tombstones) {
            w.put(t)
            w.put(at)
        }
        // 角色扩展段（可选尾段）：旧读者按固定字段数读完就停，天然忽略；
        // 新读者没有该段时按"无角色"处理，因此不需要升 gossip 版本。
        w.put(members.size)
        for ((addr, m) in members) {
            w.put(addr)
            w.put(m.roles.size)
            for (role in m.roles) {
                w.put(role)
            }
        }
        // 数据中心扩展段（同样可选尾段；比角色段更晚加入，旧读者一律忽略）
        w.put(members.size)
        for ((addr, m) in members) {
            w.put(addr)
            w.put(m.dataCenter)
        }
        w.done()
    }

    static func decodeFrom(r: FieldReader): Gossip {
        let n = r.nextInt()
        let m = HashMap<String, Member>()
        for (_ in 0..n) {
            let addr = r.next()
            let status = MemberStatus.parse(r.next())
            let up = r.nextInt()
            m[addr] = Member(addr, status, up, parseUid(r.next()))
        }
        let k = r.nextInt()
        let seen = HashSet<String>()
        for (_ in 0..k) {
            seen.add(r.next())
        }
        let rows = HashMap<String, ReachRow>()
        let nr = r.nextInt()
        for (_ in 0..nr) {
            let obs = r.next()
            let uid = parseUid(r.next())
            let version = r.nextInt()
            let ns = r.nextInt()
            let subjects = HashSet<String>()
            for (_ in 0..ns) {
                subjects.add(r.next())
            }
            rows[obs] = ReachRow(version, subjects, uid)
        }
        let nt = r.nextInt()
        let tomb = HashMap<String, Int64>()
        for (_ in 0..nt) {
            let t = r.next()
            tomb[t] = r.nextInt()
        }
        // 角色扩展段：旧节点不会写；没有就保持空角色。未知地址（已移除/被替换）直接忽略
        if (r.hasMore()) {
            let roleEntries = r.nextInt()
            for (_ in 0..roleEntries) {
                let addr = r.next()
                let k = r.nextInt()
                let roles = ArrayList<String>()
                for (_ in 0..k) {
                    roles.add(r.next())
                }
                match (m.get(addr)) {
                    case Some(prev) => m[addr] = prev.withRoles(roles.toArray())
                    case None => ()
                }
            }
        }
        // 数据中心扩展段
        if (r.hasMore()) {
            let dcEntries = r.nextInt()
            for (_ in 0..dcEntries) {
                let addr = r.next()
                let dc = r.next()
                match (m.get(addr)) {
                    case Some(prev) => m[addr] = prev.withDataCenter(dc)
                    case None => ()
                }
            }
        }
        Gossip(m, seen, rows, tomb)
    }
}

func parseUid(text: String): UInt64 {
    match (UInt64.tryParse(text)) {
        case Some(u) => u
        case None => throw IllegalArgumentException("编码损坏：启动标识不是整数")
    }
}

