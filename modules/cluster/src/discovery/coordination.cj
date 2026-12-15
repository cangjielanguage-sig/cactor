/*
 * CActor Cluster.Discovery - 有界探测、种子退避与增量成员表（W08）
 *
 * 1) ProbeScheduler：每轮固定探测额度、轮转样本（计划 §6.2 域内探测"每节点固定探测额度，轮转样本避免长期遗漏"）。
 *    直接心跳只发给本轮选中的成员；额度为 0 时由调用方退回旧行为（全量心跳）。
 * 2) SeedJoinPolicy：冷启动无入口时的退避状态机（指数退避 + 上限 + 确定性抖动）。全部种子不可达时停留
 *    Isolated，不自行组成新域；策略只决定"下一次尝试等多久"，是否成域仍由调用方（集群首个种子逻辑）决定。
 * 3) VersionedMemberTable：带版本的成员表。gossip 可携带"自 fromVersion 起的变更"（按版本差分），
 *    版本超出保留水位（丢版本）时回退全量分页。变更是相对上一个版本的状态，合并方按地址覆盖即可。
 */
package cactor_cluster.discovery

import std.collection.*
import std.sort.*
import std.convert.*
import std.net.{TcpSocket}
import std.time.*
import cactor_foundation.network.{NetworkAddress}
import cactor_cluster.membership.{Member, MemberStatus}

// ======================= 发现 + 可达性判定 =======================

/** 真实 TCP 探活：能完成 connect 即"可能可达"；这仍不是成员资格，握手与准入另行完成 */
func probeReachable(address: String, timeout: Duration): Bool {
    let addr = try {
        NetworkAddress.parse(address)
    } catch (_: Exception) {
        return false
    }
    let socket = TcpSocket(addr.host, UInt16(addr.port))
    try {
        socket.connect(timeout: timeout)
        true
    } catch (_: Exception) {
        false
    } finally {
        try { socket.close() } catch (_: Exception) {}
    }
}

/** 一次发现决策的结果 */
public class JoinDecision {
    public let state: SeedJoinState
    /** 可达候选（调用方用它们向 Cluster.join 提供种子）；Isolated 时为空 */
    public let targets: Array<String>
    public let candidateCount: Int64
    public let probedCount: Int64
    /** 本次失败后建议等待的毫秒数（Connected 时为 0） */
    public let retryDelayMillis: Int64

    public init(state: SeedJoinState, targets: Array<String>, candidateCount: Int64, probedCount: Int64,
        retryDelayMillis: Int64) {
        this.state = state
        this.targets = targets
        this.candidateCount = candidateCount
        this.probedCount = probedCount
        this.retryDelayMillis = retryDelayMillis
    }

    public func toString(): String {
        "JoinDecision(${state}, targets=${targets}, candidates=${candidateCount}, probed=${probedCount}, delay=${retryDelayMillis}ms)"
    }
}

/**
 * 发现 + 探活 + 退避的启动协调器：
 *   - 每轮从所有 provider 汇总候选，按 ProbeScheduler 的固定额度轮转探测（有界）；
 *   - 任一个可达 → Connected 并给出可用种子；全都不可达 → Isolated，不产生任何 join 目标，
 *     记一次失败并给出指数退避时长。调用方在 Isolated 时**不要**启动 Cluster/组成新域——
 *     计划 §6.2："首次启动无可信入口时停留 Isolated，仅显式 bootstrap 能创建新域"。
 * 本类不启动线程；由启动层在重试循环里调用 decide()。
 */
public class DiscoveryJoinCoordinator {
    private let providers: Array<DiscoveryProvider>
    private let policy: SeedJoinPolicy
    private let scheduler: ProbeScheduler
    private let probeTimeout: Duration
    private var decisions: Int64 = 0

    public init(providers: Array<DiscoveryProvider>, policy: SeedJoinPolicy, probeBudget: Int64,
        probeTimeout!: Duration = Duration.millisecond * 300) {
        this.providers = providers
        this.policy = policy
        this.scheduler = ProbeScheduler(probeBudget)
        this.probeTimeout = probeTimeout
    }

    public func decide(): JoinDecision {
        decisions++
        let seen = HashMap<String, Candidate>()
        for (p in providers) {
            for (c in p.discover()) {
                if (!seen.contains(c.address)) {
                    seen[c.address] = c
                }
            }
        }
        let all = ArrayList<String>()
        for ((a, _) in seen) {
            all.add(a)
        }
        let candidates = all.toArray()
        // 本轮只探测固定额度（轮转），避免候选很多时一次性全拨
        let round = scheduler.selectRound(candidates, "")
        let reachable = ArrayList<String>()
        var probed: Int64 = 0
        for (addr in round) {
            probed++
            if (probeReachable(addr, probeTimeout)) {
                reachable.add(addr)
            }
        }
        if (!reachable.isEmpty()) {
            policy.recordAttempt(true)
            let targets = reachable.toArray()
            sort(targets)
            return JoinDecision(SeedJoinState.Connected, targets, candidates.size, probed, 0)
        }
        policy.recordAttempt(false)
        JoinDecision(SeedJoinState.Isolated, Array<String>(), candidates.size, probed, policy.nextDelayMillis())
    }

    public func decisionCount(): Int64 {
        decisions
    }

    public func probeScheduler(): ProbeScheduler {
        scheduler
    }

    public func joinPolicy(): SeedJoinPolicy {
        policy
    }
}

// ======================= 有界探测 =======================

/**
 * 每轮最多探测 budget 个成员，按排序后的成员列表轮转（cursor 前进），
 * 因此任意 N 个成员在 ceil(N/budget) 轮内被全部覆盖，不会长期遗漏。
 */
public class ProbeScheduler {
    private let budget: Int64
    private var cursor: Int64 = 0
    private var rounds: Int64 = 0
    private var probed: Int64 = 0

    public init(budget: Int64) {
        if (budget <= 0) {
            throw IllegalArgumentException("探测额度必须为正：${budget}")
        }
        this.budget = budget
    }

    /** 本轮要探测的成员（排除自己；排序保证轮转确定） */
    public func selectRound(members: Array<String>, self: String): Array<String> {
        let others = ArrayList<String>()
        for (m in members) {
            if (m != self) {
                others.add(m)
            }
        }
        if (others.isEmpty()) {
            rounds++
            return Array<String>()
        }
        let arr = others.toArray()
        sort(arr)
        let n = arr.size
        let take = if (budget < n) { budget } else { n }
        let out = ArrayList<String>()
        for (i in 0..take) {
            out.add(arr[(cursor + i) % n])
        }
        cursor = (cursor + take) % n
        rounds++
        probed += take
        out.toArray()
    }

    public func roundCount(): Int64 {
        rounds
    }

    public func totalProbes(): Int64 {
        probed
    }

    public func probeBudget(): Int64 {
        budget
    }
}

// ======================= 种子退避 =======================

public enum SeedJoinState <: ToString & Equatable<SeedJoinState> {
    | Joining
    | Isolated
    | Connected

    public func toString(): String {
        match (this) {
            case Joining => "Joining"
            case Isolated => "Isolated"
            case Connected => "Connected"
        }
    }

    public operator func ==(other: SeedJoinState): Bool {
        match ((this, other)) {
            case (Joining, Joining) => true
            case (Isolated, Isolated) => true
            case (Connected, Connected) => true
            case _ => false
        }
    }

    public operator func !=(other: SeedJoinState): Bool {
        !(this == other)
    }
}

/**
 * 冷启动/无入口的退避策略。纯本地状态机，不启动线程、不访问网络：
 * 调用方每次轮询前用 nextDelayMillis() 决定等待，再 recordAttempt(reachable)。
 * 指数退避 base * 2^n（n 封顶 6）后取 min(maxDelay)，再加确定性抖动（0..base/2），避免同时重连风暴。
 */
public class SeedJoinPolicy {
    private let baseDelayMs: Int64
    private let maxDelayMs: Int64
    private let jitterSeed: Int64
    private var attempts: Int64 = 0
    private var currentState: SeedJoinState = SeedJoinState.Joining
    private let delays = ArrayList<Int64>()

    public init(baseDelayMs: Int64, maxDelayMs: Int64, jitterSeed: Int64) {
        if (baseDelayMs <= 0 || maxDelayMs < baseDelayMs) {
            throw IllegalArgumentException("退避参数非法：base=${baseDelayMs} max=${maxDelayMs}")
        }
        this.baseDelayMs = baseDelayMs
        this.maxDelayMs = maxDelayMs
        this.jitterSeed = jitterSeed
    }

    /** 下一次尝试前应等待的毫秒数（单调不减、封顶 maxDelay；抖动确定可复现） */
    public func nextDelayMillis(): Int64 {
        let exp = if (attempts < 6) { attempts } else { 6 }
        var d = baseDelayMs
        for (_ in 0..exp) {
            if (d > maxDelayMs / 2) {
                d = maxDelayMs
                break
            }
            d = d * 2
        }
        if (d > maxDelayMs) {
            d = maxDelayMs
        }
        let span = baseDelayMs / 2 + 1
        let mix = (jitterSeed * 1103515245 + attempts * 12345) % span
        let jitter = if (mix < 0) { -mix } else { mix }
        let total = d + jitter
        if (total > maxDelayMs + span) {
            maxDelayMs
        } else {
            total
        }
    }

    /** 记录一次尝试：可达则 Connected（并清空退避计数），不可达则 Isolated */
    public func recordAttempt(reachable: Bool): Unit {
        delays.add(nextDelayMillis())
        if (reachable) {
            currentState = SeedJoinState.Connected
            attempts = 0
        } else {
            currentState = SeedJoinState.Isolated
            attempts++
        }
    }

    public func state(): SeedJoinState {
        currentState
    }

    public func attemptCount(): Int64 {
        attempts
    }

    /** 已经用过的等待序列（诊断/测试用） */
    public func delayHistory(): Array<Int64> {
        delays.toArray()
    }

    public func reset(): Unit {
        attempts = 0
        currentState = SeedJoinState.Joining
    }
}

// ======================= 增量成员表 =======================

/** 一条带版本的成员记录 */
public class VersionedMember {
    public let version: Int64
    public let member: Member

    public init(version: Int64, member: Member) {
        this.version = version
        this.member = member
    }

    func encode(w: RecordFields): Unit {
        w.put(member.address).put(member.status.toString()).put(member.upNumber).put(member.uid.toString())
        w.put(member.dataCenter)
        w.put(member.roles.size)
        for (r in member.roles) {
            w.put(r)
        }
        w.put(version)
    }

    static func decode(r: RecordFieldsReader): VersionedMember {
        let addr = r.next()
        let status = MemberStatus.parse(r.next())
        let up = r.nextInt()
        let uid = UInt64.parse(r.next())
        let dc = r.next()
        let n = r.nextInt()
        let roles = ArrayList<String>()
        for (_ in 0..n) {
            roles.add(r.next())
        }
        let version = r.nextInt()
        VersionedMember(version, Member(addr, status, up, uid, roles.toArray(), dc))
    }
}

/**
 * 成员表的版本化视图：
 *   - put/remove 分配严格递增的版本号；
 *   - deltaSince(from) 返回版本 > from 的条目；from 低于保留水位（watermark）时返回 None，调用方改用全量分页；
 *   - encodeFullPage / pageCount 提供分页全量（丢版本时逐页拉取）。
 * 只保留当前条目（成员表天然按地址覆盖），历史版本内容不保留——这正是"丢版本回退全量"的原因。
 */
public class VersionedMemberTable {
    private let entries = HashMap<String, VersionedMember>()
    private var nextVersion: Int64 = 0
    // 小于等于该版本的条目已不再保证可差分（例如做了压缩/清理）
    private var watermarkVersion: Int64 = 0

    public init() {}

    /** 写入/更新一个成员，返回分配到的版本 */
    public func put(member: Member): Int64 {
        nextVersion++
        entries[member.address] = VersionedMember(nextVersion, member)
        nextVersion
    }

    public func remove(address: String): Int64 {
        match (entries.get(address)) {
            case Some(vm) => put(vm.member.withStatus(MemberStatus.Removed))
            case None => nextVersion
        }
    }

    public func currentVersion(): Int64 {
        nextVersion
    }

    public func get(address: String): Option<Member> {
        match (entries.get(address)) {
            case Some(vm) => Some(vm.member)
            case None => None<Member>
        }
    }

    public func size(): Int64 {
        entries.size
    }

    /** 标记 fromVersion 之前的差分不再可用（压缩后调用）；from < watermark 时 deltaSince 返回 None */
    public func advanceWatermark(fromVersion: Int64): Unit {
        if (fromVersion > watermarkVersion) {
            watermarkVersion = fromVersion
        }
    }

    public func watermark(): Int64 {
        watermarkVersion
    }

    /** 版本 > from 的条目；from 低于水位返回 None（丢版本 → 必须全量） */
    public func deltaSince(fromVersion: Int64): Option<Array<VersionedMember>> {
        if (fromVersion < watermarkVersion) {
            return None<Array<VersionedMember>>
        }
        let out = ArrayList<VersionedMember>()
        for ((_, vm) in entries) {
            if (vm.version > fromVersion) {
                out.add(vm)
            }
        }
        Some(out.toArray())
    }

    private func encodeList(list: Array<VersionedMember>): String {
        let w = RecordFields()
        w.put(list.size)
        for (vm in list) {
            vm.encode(w)
        }
        w.done()
    }

    /** 差分帧文本：头部（kind, fromVersion）+ 条目编码；from 低于水位时返回 None */
    public func encodeDelta(fromVersion: Int64): Option<String> {
        match (deltaSince(fromVersion)) {
            case Some(list) => Some(RecordFields().put("DELTA").put(fromVersion).put(encodeList(list)).done())
            case None => None<String>
        }
    }

    /** 全量分页编码：头部（kind, page, pages）+ 该页条目（按地址排序，保证分页确定） */
    public func encodeFullPage(pageIndex: Int64, pageSize: Int64): String {
        if (pageSize <= 0 || pageIndex < 0) {
            throw IllegalArgumentException("分页参数非法：page=${pageIndex} size=${pageSize}")
        }
        let addrs = ArrayList<String>()
        for ((a, _) in entries) {
            addrs.add(a)
        }
        let sorted = addrs.toArray()
        sort(sorted)
        let pages = if (sorted.isEmpty()) { 1 } else { (sorted.size + pageSize - 1) / pageSize }
        if (pageIndex >= pages) {
            throw IllegalArgumentException("页码越界：${pageIndex} >= ${pages}")
        }
        let start = pageIndex * pageSize
        let end = min(start + pageSize, sorted.size)
        let page = ArrayList<VersionedMember>()
        for (i in start..end) {
            page.add(entries[sorted[i]])
        }
        RecordFields().put("FULL").put(pageIndex).put(pages).put(encodeList(page.toArray())).done()
    }

    public func pageCount(pageSize: Int64): Int64 {
        if (pageSize <= 0) {
            throw IllegalArgumentException("分页大小必须为正：${pageSize}")
        }
        if (entries.isEmpty()) {
            return 1
        }
        (entries.size + pageSize - 1) / pageSize
    }

    /** 应用差分/全量页（按地址覆盖）。返回应用的条目数 */
    public func applyEncoded(text: String): Int64 {
        let frame = RecordFieldsReader(text)
        let kind = frame.next()
        if (kind != "DELTA" && kind != "FULL") {
            throw IllegalArgumentException("未知成员帧类型：${kind}")
        }
        if (kind == "DELTA") {
            let _ = frame.nextInt()
        } else {
            let _ = frame.nextInt()   // pageIndex
            let _ = frame.nextInt()   // pages
        }
        let r = RecordFieldsReader(frame.next())
        let n = r.nextInt()
        for (_ in 0..n) {
            let vm = VersionedMember.decode(r)
            // 版本只增：迟到的旧版本不覆盖新版本
            match (entries.get(vm.member.address)) {
                case Some(cur) where cur.version >= vm.version => ()
                case _ =>
                    entries[vm.member.address] = vm
                    if (vm.version > nextVersion) {
                        nextVersion = vm.version
                    }
            }
        }
        n
    }
}
