/*
 * CActor Cluster - 集群成员协议（对标 Akka Cluster 的成员管理）
 *
 * 成员状态只会向前推进：Joining → Up → Leaving → Exiting → Removed，任何状态都可以被标记为 Down，Down → Removed。
 * 每个节点保存一份 Gossip（全部成员及其状态 + 已看到这份状态的节点集合 seen），定期随机发给其他成员：
 * - 合并规则：同一成员取状态更靠后的一方（状态单调推进，因此合并满足交换律、结合律、幂等律，gossip 必然收敛）；
 *   upNumber（成为 Up 的先后顺序，越小越老）取非零最小值。
 * - 收敛：所有可达、且未 Down / Removed 的成员都在 seen 中，说明大家看到的是同一份状态。
 * - Leader：可达的 Up / Leaving 成员中地址最小者（还没有 Up 成员时在 Joining 中选）。
 *   只有 Leader 推进状态，并且只在收敛时推进：Joining → Up（分配 upNumber）、Leaving → Exiting、
 *   Exiting → Removed、Down → Removed。因此所有节点看到的成员变化顺序一致。
 * - 可达性：节点之间定期心跳，用 Phi Accrual 故障检测器判定；不可达成员会阻止收敛。
 *   默认 downing 为 KeepMajority（可达性视图稳定 7 s 后把少数派一侧的不可达成员 down 掉，见 sbr.cj），
 *   使网络长时间断开的分区能自行收敛；其他可选 KeepOldest / StaticQuorum / NoDowning（不安全的 AutoDownAfter 仅适合不会分区的环境）。
 *   显式配置 NoDowning 时不可达成员只能手动 down。
 *
 * 节点实例（对标 Akka UniqueAddress，N4）：成员记录带上远程层的启动标识 uid，"地址#uid" 唯一确定一个进程。
 * 同一地址重启的新进程不继承旧成员的身份：加入时旧实例先被 down、由 Leader 移除，之后新实例才以 Joining 加入；
 * 被移除的实例从成员表删除、只记入墓碑（tombstones，"地址#uid" -> 移除时间），随 gossip 传播，迟到的旧视图不能把它复活；
 * 被移除的实例永远不能再加入。墓碑超过 pruneTombstonesAfter（默认 24 h，同 Akka）后清除（E12′，N14：此前 Removed 记录永不删除）。
 *
 * 种子加入（对标 Akka JoinSeedNodeProcess / FirstSeedNodeProcess，N5）：首个种子不再立即自己组成集群，
 * 而是先向其他种子发 JOIN；还没加入集群的节点回 NACK，已在集群中的节点接纳它或回 WAIT（旧实例移除中）。
 * 其他种子全部回 NACK（大家都是新启动的），或 seedNodeTimeout 内没有任何集群回应，首个种子才自己组成集群。
 * 因此首个种子重启后会重新加入原集群，而不是另起一个（两个集群、两个 Singleton）。
 *
 * 传输复用 cactor_remote：每个节点把成员守护 Actor 以名称 "cluster" 暴露出去。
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

// ======================= 守护 Actor =======================

class Tick <: Message {
    let kind: String

    init(kind: String) {
        this.kind = kind
    }

    public func messageType(): String {
        "ClusterTick"
    }
}

class LocalCommand <: Message {
    let kind: String
    let target: String

    init(kind: String, target: String) {
        this.kind = kind
        this.target = target
    }

    public func messageType(): String {
        "ClusterCommand"
    }
}

/** 守护 Actor 与外部共享的状态 */
class ClusterShared {
    let lock = Mutex()
    var snapshot: ClusterSnapshot = ClusterSnapshot([], [], None<String>, false)
    let subscribers = ArrayList<(ClusterEvent) -> Unit>()
    var terminated = false
    // 本节点因脑裂处理判定为不存活而停止
    var downedBySbr = false
    // 以 NoDowning 启动时已记录 WARN（G1-11，供日志不便断言时查询）
    var noDowningWarned = false
    var gossipsSent: Int64 = 0
    // 加入被拒绝的原因（配置不兼容，E42）
    var joinRejection: Option<String> = None
    // 诊断（E12′）：gossip 中的成员记录数、墓碑数、故障检测器数
    var gossipRecords: Int64 = 0
    var tombstoneCount: Int64 = 0
    var detectorCount: Int64 = 0
}

class ClusterDaemon <: Actor {
    let selfAddress: String
    // 本进程的启动标识：成员记录、可达性行都带上它，同一地址重启后不继承旧身份（N4）
    let selfUid: UInt64
    let seeds: Array<String>
    let remote: SimpleRemoteManager
    let settings: ClusterSettings
    let shared: ClusterShared
    var gossip: Gossip
    let detectors = HashMap<String, PhiAccrualFailureDetector>()
    // 地址 -> 首次被判定不可达的时间（毫秒）
    let unreachableSince = HashMap<String, Int64>()
    var leaderValue: Option<String> = None
    let rnd = Random()
    var stopped = false
    // 不可达集合最近一次变化的时间（毫秒），SBR 据此判断视图是否稳定
    var reachabilityChangedAt: Int64 = 0
    // 本节点可达性记录的版本，以及最近一次计算的间接连接成员
    var ownRowVersion: Int64 = 0
    var lastIndirect = HashSet<String>()
    let log = Logging.logger("cactor.cluster")

    // ---- 种子加入（N5）----
    // 首个种子（或没有种子的单节点集群）才可能自己组成集群
    let firstSeed: Bool
    let otherSeeds: Array<String>
    // 本节点已经自己组成了集群（首个种子在其他种子全部 NACK 或超时后）
    var formed: Bool
    var startedAt: Int64 = 0
    // 最近一次得知"已有集群在运行"的时间（收到 WAIT，或收到不含本实例的 gossip），-1 表示从未
    var lastClusterEvidence: Int64 = -1
    // 回过 NACK（自己也还没加入集群）的其他种子
    let nacks = HashSet<String>()
    // 首个种子尚未组成集群时收到的 JOIN：组成集群后立即接纳，不必等对方下一轮重试
    let pendingJoins = HashMap<String, (UInt64, Option<HashMap<String, String>>)>()
    // 加入时比对的兼容键（E42）与编码后的文本；被拒绝后不再发 JOIN、也不自己组成集群
    let compatibility: Array<(String, String)>
    let compatibilityText: String
    var rejected: Option<String> = None

    init(selfAddress: String, selfUid: UInt64, seeds: Array<String>, remote: SimpleRemoteManager, settings: ClusterSettings,
        shared: ClusterShared, roles: Array<String>, dataCenter: String) {
        this.selfAddress = selfAddress
        this.selfUid = selfUid
        this.seeds = seeds
        this.remote = remote
        this.settings = settings
        this.shared = shared
        let m = HashMap<String, Member>()
        m[selfAddress] = Member(selfAddress, MemberStatus.Joining, 0, selfUid, roles, dataCenter)
        let seen = HashSet<String>()
        seen.add(selfAddress)
        this.gossip = Gossip(m, seen)
        this.firstSeed = seeds.isEmpty() || seeds[0] == selfAddress
        let others = ArrayList<String>()
        for (s in seeds) {
            if (s != selfAddress && !others.contains(s)) {
                others.add(s)
            }
        }
        this.otherSeeds = others.toArray()
        this.compatibility = compatibilityOf(settings)
        this.compatibilityText = encodeCompatibility(compatibility)
        // 没有其他种子可问：直接组成集群
        this.formed = firstSeed && otherSeeds.isEmpty()
    }

    public prop name: String {
        get() { "cluster" }
    }

    public prop description: String {
        get() { "cluster membership daemon" }
    }

    public func onStarted(context: ActorContext): Unit {
        startedAt = monotonicMillis()
        // G1-11：以 NoDowning 启动时记一条 WARN。NoDowning 下不可达成员不会被自动 down，
        // 分片移交与单例 HandOver 会一直等待它，生产环境应改用 KeepMajority 等 SBR 策略。
        match (settings.downing) {
            case NoDowning =>
                log.warn("集群以 NoDowning 启动（${selfAddress}）：网络断开的成员会一直是「不可达但 Up」，不会被自动 down——"
                    + "分片获取 / 移交与单例 HandOver 会一直等待它，相关分片与单例在它恢复或被手动 down 之前不可用。"
                    + "生产环境请改用 KeepMajority（默认）/ KeepOldest / StaticQuorum。")
                synchronized(shared.lock) {
                    shared.noDowningWarned = true
                }
            case _ => ()
        }
        context.timers.startTimerWithFixedDelay("gossip", Tick("gossip"), settings.gossipInterval)
        context.timers.startTimerWithFixedDelay("heartbeat", Tick("heartbeat"), settings.heartbeatInterval)
        publish(gossip, gossip, None<String>, HashSet<String>())
        if (formed) {
            // 单节点集群，或种子列表里只有自己：直接组成集群
            leaderActions()
        }
        // 首个种子也先向其他种子发 JOIN：原集群还在（例如首个种子重启）时应加入它，而不是另起一个
        sendJoin()
    }

    public func receive(message: Message, context: ActorContext): MessageResult {
        if (stopped) {
            return MessageResult.Handled
        }
        match (message) {
            case t: Tick =>
                if (t.kind == "gossip") {
                    onGossipTick()
                } else {
                    onHeartbeatTick()
                }
            case c: LocalCommand => onCommand(c)
            case s: StringMessage => onRemote(s.getContent())
            case _ => return MessageResult.Unhandled
        }
        MessageResult.Handled
    }

    /** 回外部客户端的成员查询：`<replyAddr>|<replyName>` → `$cc-members|<replyName>|<count>|<a1,a2,...>` */
    private func respondClientQuery(rest: String) {
        let parts = rest.split("|")
        if (parts.size < 2) {
            return
        }
        let replyAddr = parts[0]
        let replyName = parts[1]
        let names = ArrayList<String>()
        for ((a, m) in gossip.members) {
            if (m.status == MemberStatus.Up) {
                names.add(a)
            }
        }
        let arr = names.toArray()
        sort(arr)
        let sb = StringBuilder()
        var first = true
        for (a in arr) {
            if (!first) {
                sb.append(",")
            }
            first = false
            sb.append(a)
        }
        try {
            remote.sendMessage(NetworkAddress.parse(replyAddr), replyName,
                StringMessage("${CLUSTER_CLIENT_QUERY}${replyName}|${arr.size}|${sb.toString()}"))
        } catch (_: Exception) {
            // 查询方已离开：忽略
        }
    }

    // ---------- 发送 ----------

    private func send(to: String, text: String): Unit {
        if (to == selfAddress) {
            return
        }
        try {
            // 成员协议（JOIN / GOSSIP / HB / HBR）走优先通道；发送只入队、不阻塞（E40）：
            // 此前同步 connect，黑洞一个地址就让守护 Actor 每次发送卡 3–6 s，心跳停发、健康节点被误判（N1）
            remote.sendControl(NetworkAddress.parse(to), "cluster", StringMessage(text))
        } catch (_: Exception) {
            // 地址非法或传输已停止：心跳会判定不可达，gossip 下一轮重试
        }
    }

    private func sendGossip(to: String): Unit {
        let w = FieldWriter()
        w.put("GOSSIP")
        w.put(selfAddress)
        send(to, w.done() + gossip.encode())
        synchronized(shared.lock) {
            shared.gossipsSent++
        }
    }

    /** 还没加入任何集群：成员表里只有自己，且自己没有组成集群 */
    private func notYetJoined(): Bool {
        !formed && selfStatus() == MemberStatus.Joining && gossip.members.size == 1
    }

    /** JOIN|地址|启动标识|兼容键（E42；旧版本没有第 4 个字段） */
    private func joinText(): String {
        FieldWriter().put("JOIN").put(selfAddress).put(selfUid.toString()).put(compatibilityText).done()
    }

    private func sendJoin(): Unit {
        if (!notYetJoined() || rejected.isSome()) {
            return
        }
        for (s in otherSeeds) {
            send(s, joinText())
        }
    }

    /**
     * 首个种子决定是否自己组成集群（对标 Akka FirstSeedNodeProcess）：
     * 最近 seedNodeTimeout 内得知已有集群在运行就继续加入它；否则其他种子全部回 NACK、或等满 seedNodeTimeout 才组成
     */
    private func maybeFormCluster(): Unit {
        // 被已有集群以配置不兼容拒绝：不能另起一个集群（否则新旧版本各成一个集群，同一实体各有一份）
        if (formed || !firstSeed || !notYetJoined() || rejected.isSome()) {
            return
        }
        let now = monotonicMillis()
        let timeout = settings.seedNodeTimeout.toMilliseconds()
        if (lastClusterEvidence >= 0 && now - lastClusterEvidence < timeout) {
            return
        }
        var allNacked = true
        for (s in otherSeeds) {
            if (!nacks.contains(s)) {
                allNacked = false
            }
        }
        if (!allNacked && now - startedAt < timeout) {
            return
        }
        formed = true
        log.info("${selfAddress} 组成新集群（${if (allNacked) { "其他种子都还没有加入集群" } else { "等待 ${settings.seedNodeTimeout} 未收到任何集群的回应" }}）")
        leaderActions()
        let pending = ArrayList<(String, UInt64, Option<HashMap<String, String>>)>()
        for ((a, (u, c)) in pendingJoins) {
            pending.add((a, u, c))
        }
        pendingJoins.clear()
        for ((a, u, c) in pending) {
            onJoin(a, u, c)
        }
    }

    // ---------- 接收 ----------

    private func onRemote(text: String): Unit {
        // 集群客户端（C2c）查询：不加入集群的外部进程向任一成员的 "cluster" 查询当前 Up 成员。
        // 用独立前缀在 FieldReader 之前分流，避免与成员协议字段混淆
        if (text.startsWith(CLUSTER_CLIENT_QUERY)) {
            respondClientQuery(text[CLUSTER_CLIENT_QUERY.size..])
            return
        }
        try {
            let r = FieldReader(text)
            let kind = r.next()
            let from = r.next()
            match (kind) {
                case "JOIN" =>
                    let uid = parseUid(r.next())
                    let compat = if (r.hasMore()) { Some(decodeCompatibility(r.next())) } else { None<HashMap<String, String>> }
                    onJoin(from, uid, compat)
                case "REJECT" => onRejected(from, r.next())
                case "NACK" =>
                    // 对方也还没加入集群（首个种子据此判断是否可以自己组成集群）
                    nacks.add(from)
                    maybeFormCluster()
                case "WAIT" =>
                    // 已有集群在运行，只是本地址的旧实例还没移除：不能自己组成集群，继续重试 JOIN
                    lastClusterEvidence = monotonicMillis()
                case "GOSSIP" =>
                    heartbeatFrom(from)
                    onGossip(from, Gossip.decodeFrom(r))
                case "HB" =>
                    heartbeatFrom(from)
                    send(from, FieldWriter().put("HBR").put(selfAddress).done())
                case "HBR" => heartbeatFrom(from)
                case _ => ()
            }
        } catch (e: Exception) {
            log.warn("忽略无法解析的集群消息: ${e}")
        }
    }

    /**
     * 加入请求（from 地址上启动标识为 uid 的实例）：
     * - 自己还没加入集群：回 NACK（首个种子据此判断大家是否都是新启动的），首个种子记下请求，组成集群后立即接纳；
     * - 已是成员：回送 gossip；该实例已被 down / 移除：拒绝（被移除的实例永远不能再加入）；
     * - 同一地址的旧实例还在（进程在同一地址重启，N4）：down 旧实例并回 WAIT，Leader 移除旧实例后，
     *   新实例下一次 JOIN 才被接纳（同 Akka）。新实例从不继承旧实例的 upNumber 与状态
     */
    private func onJoin(from: String, uid: UInt64, compat: Option<HashMap<String, String>>): Unit {
        if (from == selfAddress) {
            return
        }
        if (notYetJoined()) {
            send(from, FieldWriter().put("NACK").put(selfAddress).done())
            if (firstSeed) {
                pendingJoins[from] = (uid, compat)
            }
            return
        }
        // 配置兼容检查（E42）：分片哈希、移交协议或用户兼容键不一致的节点不能成为成员——
        // 新旧版本混部时同一实体会被两种算法放到两个节点上（N9）
        if (let Some(reason) <- joinIncompatibility(compatibility, compat)) {
            log.warn("拒绝 ${uniqueAddressOf(from, uid)} 加入：配置不兼容（${reason}）")
            send(from, FieldWriter().put("REJECT").put(selfAddress).put(reason).done())
            return
        }
        if (gossip.tombstones.contains(uniqueAddressOf(from, uid))) {
            log.warn("拒绝已被移除的实例重新加入: ${uniqueAddressOf(from, uid)}")
            return
        }
        match (gossip.members.get(from)) {
            case Some(m) where m.uid == uid =>
                if (m.status == MemberStatus.Removed || m.status == MemberStatus.Down) {
                    log.warn("拒绝已被移除的实例重新加入: ${m.uniqueAddress()}")
                    return
                }
            case Some(old) where old.status == MemberStatus.Removed =>
                // 旧实例已移除：记入墓碑，新实例以 Joining 加入
                let next = HashMap<String, Member>(gossip.members)
                next[from] = Member(from, MemberStatus.Joining, 0, uid)
                let tomb = HashMap<String, Int64>(gossip.tombstones)
                tomb[old.uniqueAddress()] = wallClockMillis()
                update(gossip.withMembers(next, selfAddress, tomb))
            case Some(old) =>
                if (old.status.rank() < MemberStatus.Down.rank()) {
                    log.info("${from} 以新的启动标识 ${uid} 请求加入，down 旧实例 ${old.uniqueAddress()}")
                    setStatus(from, MemberStatus.Down)
                }
                send(from, FieldWriter().put("WAIT").put(selfAddress).done())
                return
            case None =>
                let m = HashMap<String, Member>(gossip.members)
                m[from] = Member(from, MemberStatus.Joining, 0, uid)
                update(gossip.withMembers(m, selfAddress))
        }
        sendGossip(from)
    }

    /** 加入被拒绝（配置不兼容）：不再发 JOIN，也不自己组成集群；原因经 Cluster.joinRejection() 可查 */
    private func onRejected(from: String, reason: String): Unit {
        if (!notYetJoined() || rejected.isSome()) {
            return
        }
        rejected = Some(reason)
        log.error("${selfAddress} 加入集群被 ${from} 拒绝：配置不兼容（${reason}）。本节点不会成为成员，请统一版本或兼容键后重启")
        synchronized(shared.lock) {
            shared.joinRejection = Some(reason)
        }
    }

    private func onGossip(from: String, incoming: Gossip): Unit {
        if (incoming.tombstones.contains(uniqueAddressOf(selfAddress, selfUid))) {
            // 本实例已被移除并被替换（只可能是误判后被隔离的僵尸进程）：停止参与集群
            if (let Some(m) <- gossip.members.get(selfAddress)) {
                if (m.uid == selfUid && m.status != MemberStatus.Removed) {
                    let next = HashMap<String, Member>(gossip.members)
                    next[selfAddress] = m.withStatus(MemberStatus.Removed)
                    update(gossip.withMembers(next, selfAddress))
                }
            }
            return
        }
        if (!incoming.hasInstance(selfAddress, selfUid)) {
            // 对方还不认识本实例：自己正在加入，或对方记录的是本地址上的旧实例（本进程是重启后的新实例）。
            // 不合并：旧实例的状态与 upNumber 不属于本实例。这份 gossip 说明已有集群在运行，首个种子不再自己组成集群
            lastClusterEvidence = monotonicMillis()
            if (selfStatus() == MemberStatus.Joining) {
                send(from, joinText())
            }
            return
        }
        let merged = Gossip.merge(gossip, incoming).seenBy(selfAddress)
        let changedForSender = !Gossip.sameMembers(merged.members, incoming.members) || !incoming.seen.contains(selfAddress) ||
            !Gossip.sameRows(merged.rows, incoming.rows) || merged.tombstones.size != incoming.tombstones.size
        update(merged)
        if (changedForSender && !stopped) {
            // push-pull：对方的版本比合并结果旧，回送一份
            sendGossip(from)
        }
    }

    /**
     * 只为当前成员记录心跳（E12′，N14）：此前任意来源地址发来 HB / GOSSIP 都会建一个故障检测器、永不删除；
     * 还不是成员的节点（正在加入）在成为成员时由心跳定时器建检测器
     */
    private func heartbeatFrom(addr: String): Unit {
        if (addr != selfAddress && isLive(addr)) {
            detectorFor(addr).heartbeat()
        }
    }

    private func detectorFor(addr: String): PhiAccrualFailureDetector {
        match (detectors.get(addr)) {
            case Some(d) => d
            case None =>
                let d = PhiAccrualFailureDetector(settings.phiThreshold, 200, Duration.millisecond * 100,
                    settings.acceptableHeartbeatPause, settings.heartbeatInterval, { => monotonicMillis() })
                // 从加入时开始监控：从未回应过的节点也会被判定不可达
                d.heartbeat()
                detectors[addr] = d
                d
        }
    }

    // ---------- 定时 ----------

    private func onGossipTick(): Unit {
        maybeFormCluster()
        sendJoin()
        pruneTombstones()
        let targets = ArrayList<String>()
        for ((addr, m) in gossip.members) {
            if (addr != selfAddress && m.status != MemberStatus.Removed && m.status != MemberStatus.Down) {
                targets.add(addr)
            }
        }
        // 随机选最多 3 个，优先选还没看到当前状态的
        let notSeen = ArrayList<String>()
        for (t in targets) {
            if (!gossip.seen.contains(t)) {
                notSeen.add(t)
            }
        }
        let pool = if (notSeen.isEmpty()) { targets } else { notSeen }
        var count = 0
        while (count < 3 && !pool.isEmpty()) {
            let i = Int64(rnd.nextUInt64() % UInt64(pool.size))
            sendGossip(pool.remove(at: i))
            count++
        }
        leaderActions()
    }

    private func onHeartbeatTick(): Unit {
        for ((addr, m) in gossip.members) {
            if (addr != selfAddress && m.status != MemberStatus.Removed && m.status != MemberStatus.Down) {
                detectorFor(addr)
                send(addr, FieldWriter().put("HB").put(selfAddress).done())
            }
        }
        syncStats()
        // 可达性变化
        let before = currentUnreachable()
        let now = monotonicMillis()
        for ((addr, m) in gossip.members) {
            if (addr == selfAddress || m.status == MemberStatus.Removed || m.status == MemberStatus.Down) {
                unreachableSince.remove(addr)
                continue
            }
            let available = detectorFor(addr).isAvailable()
            if (!available && !unreachableSince.contains(addr)) {
                unreachableSince[addr] = now
            } else if (available) {
                unreachableSince.remove(addr)
            }
        }
        let after = currentUnreachable()
        // 本节点的一行：本地不可达集合变化时版本加一，随 gossip 传播
        let ownRow = gossip.rows.get(selfAddress)
        let ownSame = match (ownRow) {
            case Some(row) => sameSet(row.subjects, after)
            case None => after.isEmpty()
        }
        if (!ownSame) {
            ownRowVersion++
            gossip = gossip.withRow(selfAddress, ReachRow(ownRowVersion, after, selfUid))
        }
        // 可达性视图（本地不可达 + 间接连接）变化时重新计时
        let indirect = indirectlyConnected()
        if (!sameSet(before, after) || !sameSet(lastIndirect, indirect)) {
            reachabilityChangedAt = now
        }
        lastIndirect = indirect
        publish(gossip, gossip, leaderValue, before)
        selfDowningCheck(now)
    }

    /**
     * 间接连接的成员：本节点能连上，但某个本节点能连上的观察者报告连不上它（非对称分区，例如只有 A 与 B 之间断开）。
     * 只采用本节点可达的观察者的报告：已宕机或在对侧的观察者留下的旧记录不会误伤。
     * 这类成员无法让集群收敛，SBR 会把它们与不可达成员一起 down（与 Akka 的处理相同）。
     */
    private func indirectlyConnected(): HashSet<String> {
        let result = HashSet<String>()
        for ((obs, row) in gossip.rows) {
            if (obs == selfAddress || !isReachable(obs) || !isLive(obs)) {
                continue
            }
            for (x in row.subjects) {
                if (x != selfAddress && x != obs && isReachable(x) && isLive(x)) {
                    result.add(x)
                }
            }
        }
        result
    }

    private func isLive(addr: String): Bool {
        match (gossip.members.get(addr)) {
            case Some(m) => m.status != MemberStatus.Removed && m.status != MemberStatus.Down
            case None => false
        }
    }

    private static func sameSet(a: HashSet<String>, b: HashSet<String>): Bool {
        if (a.size != b.size) {
            return false
        }
        for (x in a) {
            if (!b.contains(x)) {
                return false
            }
        }
        true
    }

    /**
     * 可达性视图已稳定足够久时的 SBR 判定；None 表示不使用 SBR 或尚未稳定
     *
     * margin：额外等待的毫秒数。存活一侧的 Leader 比不存活一侧的自我停止多等 acceptableHeartbeatPause，
     * 覆盖两侧检测到分区的时间差，保证对侧的 Singleton / 分片实体先停止，本侧再接管。
     */
    private func sbrDecision(now: Int64, margin: Int64): Option<SbrDecision> {
        match (settings.downing.stableAfter()) {
            case Some(stable) =>
                if ((unreachableSince.isEmpty() && lastIndirect.isEmpty()) ||
                    now - reachabilityChangedAt < stable.toMilliseconds() + margin) {
                    return None
                }
                let live = ArrayList<Member>()
                for ((_, m) in gossip.members) {
                    if (m.status != MemberStatus.Removed && m.status != MemberStatus.Down) {
                        live.add(m)
                    }
                }
                Some(sbrDecide(settings.downing, live.toArray(), currentUnreachable(), lastIndirect))
            case None => None
        }
    }

    /** SBR 判定本侧不存活时，每个节点各自停止参与集群（不依赖 Leader，也不需要与对侧通信） */
    private func selfDowningCheck(now: Int64): Unit {
        if (stopped) {
            return
        }
        if (let Some(SbrDecision.DownSelf) <- sbrDecision(now, 0)) {
            log.warn("脑裂处理：${selfAddress} 所在的一侧不满足存活条件（不可达 ${unreachableSince.size} 个），停止参与集群")
            stopped = true
            synchronized(shared.lock) {
                shared.terminated = true
                shared.downedBySbr = true
            }
            publish(gossip, gossip, leaderValue, currentUnreachable())
        }
    }

    private func currentUnreachable(): HashSet<String> {
        let s = HashSet<String>()
        for ((a, _) in unreachableSince) {
            s.add(a)
        }
        s
    }

    // ---------- 本地命令 ----------

    private func onCommand(c: LocalCommand): Unit {
        match (c.kind) {
            case "leave" => setStatus(c.target, MemberStatus.Leaving)
            case "down" => setStatus(c.target, MemberStatus.Down)
            case _ => ()
        }
    }

    private func setStatus(addr: String, s: MemberStatus): Unit {
        match (gossip.members.get(addr)) {
            case Some(m) where m.status.rank() < s.rank() =>
                let next = HashMap<String, Member>(gossip.members)
                next[addr] = m.withStatus(s)
                update(gossip.withMembers(next, selfAddress))
                // 立即通知其他成员
                for ((a, mm) in gossip.members) {
                    if (a != selfAddress && mm.status != MemberStatus.Removed) {
                        sendGossip(a)
                    }
                }
            case _ => ()
        }
    }

    // ---------- Leader ----------

    private func isReachable(addr: String): Bool {
        addr == selfAddress || !unreachableSince.contains(addr)
    }

    /**
     * Leader：可达成员中地址最小者，按候选集合的优先级依次选择：
     * Up / Leaving → Exiting（集群中剩下的成员都在离开时，由它们自己完成移除）→ Joining（集群刚启动）
     */
    private func computeLeader(g: Gossip): Option<String> {
        var best: Option<String> = None
        var bestExiting: Option<String> = None
        var bestJoining: Option<String> = None
        for ((addr, m) in g.members) {
            if (!isReachable(addr)) {
                continue
            }
            if (m.status == MemberStatus.Up || m.status == MemberStatus.Leaving) {
                best = minOf(best, addr)
            } else if (m.status == MemberStatus.Exiting) {
                bestExiting = minOf(bestExiting, addr)
            } else if (m.status == MemberStatus.Joining) {
                bestJoining = minOf(bestJoining, addr)
            }
        }
        best ?? (bestExiting ?? bestJoining)
    }

    private static func minOf(cur: Option<String>, addr: String): Option<String> {
        match (cur) {
            case Some(b) where b <= addr => cur
            case _ => Some(addr)
        }
    }

    private func converged(g: Gossip): Bool {
        for ((addr, m) in g.members) {
            if (m.status == MemberStatus.Down || m.status == MemberStatus.Removed) {
                continue
            }
            if (!isReachable(addr)) {
                return false
            }
            if (!g.seen.contains(addr)) {
                return false
            }
        }
        true
    }

    private func leaderActions(): Unit {
        if (notYetJoined()) {
            // 还没加入任何集群的非首个种子节点：成员表里只有自己，不能自己组成集群
            //（否则加入应答较慢时会各自 Up、各自分配 upNumber，随后合并出重复的 upNumber）
            return
        }
        if (computeLeader(gossip) != Some(selfAddress)) {
            return
        }
        let next = HashMap<String, Member>(gossip.members)
        var changed = false
        let removedNow = ArrayList<String>()
        let tomb = HashMap<String, Int64>(gossip.tombstones)
        // down 不可达成员：不需要收敛（不可达成员本身就阻止收敛）
        let now = monotonicMillis()
        let toDown = ArrayList<String>()
        match (settings.downing) {
            case AutoDownAfter(after) =>
                for ((addr, since) in unreachableSince) {
                    if (now - since >= after.toMilliseconds()) {
                        toDown.add(addr)
                    }
                }
            case _ =>
                if (let Some(SbrDecision.DownUnreachable(list)) <- sbrDecision(now, settings.acceptableHeartbeatPause.toMilliseconds())) {
                    toDown.add(all: list)
                }
        }
        for (addr in toDown) {
            if (let Some(m) <- next.get(addr)) {
                if (m.status.rank() < MemberStatus.Down.rank()) {
                    log.info("down 不可达成员 ${addr}")
                    next[addr] = m.withStatus(MemberStatus.Down)
                    changed = true
                }
            }
        }
        if (converged(gossip)) {
            var maxUp: Int64 = 0
            for ((_, m) in next) {
                maxUp = max(maxUp, m.upNumber)
            }
            // 按地址顺序推进，保证 upNumber 的分配确定
            let addrs = ArrayList<String>()
            for ((a, _) in next) {
                addrs.add(a)
            }
            sort(addrs)
            for (addr in addrs) {
                let m = next[addr]
                match (m.status) {
                    case Joining =>
                        maxUp++
                        // 推进 Up 时必须保留角色：直接 new Member(...) 会把本节点自述的角色丢掉，
                        // 其他节点靠并集还能记住，但本节点视图里就查不到自己的角色了
                        next[addr] = Member(addr, MemberStatus.Up, maxUp, m.uid, m.roles, m.dataCenter)
                        changed = true
                    case Leaving =>
                        next[addr] = m.withStatus(MemberStatus.Exiting)
                        changed = true
                    case Exiting | Down =>
                        // 移除 = 删除记录 + 记入墓碑（E12′）：成员表不再保留 Removed 记录
                        next.remove(addr)
                        tomb[m.uniqueAddress()] = wallClockMillis()
                        removedNow.add(addr)
                        changed = true
                    case _ => ()
                }
            }
        }
        if (changed) {
            update(gossip.withMembers(next, selfAddress, tomb))
            for (a in removedNow) {
                // 被移除的节点不再出现在 gossip 目标中，单独通知它一次（gossip 里带着它的墓碑，它据此停止）
                sendGossip(a)
            }
        }
    }

    /**
     * 清除超过保留时长的墓碑（E12′）：时间随 gossip 传播，各节点清除同一批；
     * 尚未清除的节点把它传回来时，下一轮按同一时间再次清除
     */
    private func pruneTombstones(): Unit {
        if (gossip.tombstones.isEmpty()) {
            return
        }
        let cutoff = wallClockMillis() - settings.pruneTombstonesAfter.toMilliseconds()
        var expired = false
        for ((_, at) in gossip.tombstones) {
            if (at < cutoff) {
                expired = true
                break
            }
        }
        if (!expired) {
            return
        }
        let kept = HashMap<String, Int64>()
        for ((t, at) in gossip.tombstones) {
            if (at >= cutoff) {
                kept[t] = at
            }
        }
        update(gossip.withMembers(gossip.members, selfAddress, kept))
    }

    private func syncStats(): Unit {
        synchronized(shared.lock) {
            shared.gossipRecords = gossip.members.size
            shared.tombstoneCount = gossip.tombstones.size
            shared.detectorCount = detectors.size
        }
    }

    // ---------- 状态更新与事件 ----------

    /** 本实例的状态；本地址的记录已换成别的实例时视为 Removed */
    private func selfStatus(): MemberStatus {
        match (gossip.members.get(selfAddress)) {
            case Some(m) where m.uid == selfUid => m.status
            case _ => MemberStatus.Removed
        }
    }

    private func update(next: Gossip): Unit {
        let old = gossip
        gossip = next
        let unreachableBefore = currentUnreachable()
        // 地址上换了新实例：旧实例的故障检测历史与不可达记录不属于新实例
        for ((addr, m) in next.members) {
            if (let Some(p) <- old.members.get(addr)) {
                if (p.uid != m.uid) {
                    detectors.remove(addr)
                    unreachableSince.remove(addr)
                }
            }
        }
        // 已不是成员（被移除）或已 down 的地址：故障检测器与不可达记录一并删除（E12′，N14）
        let staleDetectors = ArrayList<String>()
        for ((addr, _) in detectors) {
            match (next.members.get(addr)) {
                case Some(m) where m.status != MemberStatus.Down && m.status != MemberStatus.Removed => ()
                case _ => staleDetectors.add(addr)
            }
        }
        for (addr in staleDetectors) {
            detectors.remove(addr)
        }
        let staleUnreachable = ArrayList<String>()
        for ((addr, _) in unreachableSince) {
            if (!next.members.contains(addr)) {
                staleUnreachable.add(addr)
            }
        }
        for (addr in staleUnreachable) {
            unreachableSince.remove(addr)
        }
        // 被 down 后移除的实例：隔离它的 uid（对标 Akka 移除 Down 成员时隔离其 UniqueAddress）——
        // 被误判的僵尸进程再也连不进来，入站连接随之关闭（N14）；同址的新实例不受影响
        for ((addr, p) in old.members) {
            if (addr == selfAddress || p.status != MemberStatus.Down) {
                continue
            }
            let gone = match (next.members.get(addr)) {
                case Some(m) => m.uid != p.uid
                case None => true
            }
            if (gone && next.tombstones.contains(p.uniqueAddress())) {
                try {
                    remote.quarantine(NetworkAddress.parse(addr), p.uid, "集群成员被 down 后移除")
                } catch (e: Exception) {
                    log.warn("隔离被移除的成员 ${p.uniqueAddress()} 失败: ${e}")
                }
            }
        }
        publish(old, next, leaderValue, unreachableBefore)
        syncStats()
        let st = selfStatus()
        if (st == MemberStatus.Removed || st == MemberStatus.Down) {
            if (!stopped) {
                log.info("${selfAddress} 已${if (st == MemberStatus.Down) { "被 down" } else { "移除" }}，停止参与集群")
                stopped = true
                synchronized(shared.lock) {
                    shared.terminated = true
                }
            }
        }
    }

    /** 计算 old → next 的成员事件、可达性事件与 Leader 变化，更新快照并通知订阅者 */
    private func publish(old: Gossip, next: Gossip, oldLeader: Option<String>, oldUnreachable: HashSet<String>): Unit {
        let events = ArrayList<ClusterEvent>()
        // 从成员表消失的地址（被移除，只留墓碑）：补发移除事件（按地址排序，各节点顺序一致）
        let goneAddrs = ArrayList<String>()
        for ((a, p) in old.members) {
            if (!next.members.contains(a) && p.status != MemberStatus.Removed) {
                goneAddrs.add(a)
            }
        }
        sort(goneAddrs)
        for (a in goneAddrs) {
            events.add(ClusterEvent.MemberRemoved(old.members[a].withStatus(MemberStatus.Removed)))
        }
        let addrs = ArrayList<String>()
        for ((a, _) in next.members) {
            addrs.add(a)
        }
        sort(addrs)
        for (addr in addrs) {
            let m = next.members[addr]
            let prevRank = match (old.members.get(addr)) {
                case Some(p) where p.uid != m.uid =>
                    // 地址上换了新实例：旧实例若还没发过移除事件，先补一条，新实例按新成员发事件
                    if (p.status != MemberStatus.Removed) {
                        events.add(ClusterEvent.MemberRemoved(p.withStatus(MemberStatus.Removed)))
                    }
                    -1
                case Some(p) => p.status.rank()
                case None => -1
            }
            if (refEq(old, next) && prevRank >= 0) {
                continue
            }
            if (m.status.rank() > prevRank || prevRank == -1) {
                match (m.status) {
                    case Joining => events.add(ClusterEvent.MemberJoined(m))
                    case Up => events.add(ClusterEvent.MemberUp(m))
                    case Leaving => events.add(ClusterEvent.MemberLeft(m))
                    case Exiting => events.add(ClusterEvent.MemberExited(m))
                    case Down => events.add(ClusterEvent.MemberDowned(m))
                    case Removed => events.add(ClusterEvent.MemberRemoved(m))
                }
            }
        }
        let unreachable = currentUnreachable()
        for (a in unreachable) {
            if (!oldUnreachable.contains(a)) {
                if (let Some(m) <- next.members.get(a)) {
                    events.add(ClusterEvent.UnreachableMember(m))
                }
            }
        }
        for (a in oldUnreachable) {
            if (!unreachable.contains(a)) {
                if (let Some(m) <- next.members.get(a)) {
                    // 换了新实例的地址不算"恢复可达"：不可达的是旧实例
                    let sameInstance = match (old.members.get(a)) {
                        case Some(p) => p.uid == m.uid
                        case None => false
                    }
                    if (sameInstance && m.status.rank() < MemberStatus.Down.rank()) {
                        events.add(ClusterEvent.ReachableMember(m))
                    }
                }
            }
        }
        let newLeader = computeLeader(next)
        if (newLeader != oldLeader) {
            events.add(ClusterEvent.LeaderChanged(newLeader))
        }
        leaderValue = newLeader
        // 快照
        let live = ArrayList<Member>()
        for (a in addrs) {
            let m = next.members[a]
            if (m.status != MemberStatus.Removed) {
                live.add(m)
            }
        }
        let unr = ArrayList<String>()
        for (a in unreachable) {
            unr.add(a)
        }
        sort(unr)
        let snap = ClusterSnapshot(live.toArray(), unr.toArray(), newLeader, converged(next))
        let subs = synchronized(shared.lock) {
            shared.snapshot = snap
            shared.subscribers.toArray()
        }
        for (e in events) {
            for (cb in subs) {
                try {
                    cb(e)
                } catch (ex: Exception) {
                    log.warn("集群事件订阅者异常: ${ex}")
                }
            }
        }
    }
}

// ======================= 对外接口 =======================

/**
 * 本节点的集群成员身份
 *
 * ```
 * let cluster = Cluster(system, remote, [seed1, seed2], ClusterSettings.defaults())
 * cluster.subscribe({ e => log.info(e.toString()) })
 * cluster.awaitUp(Duration.second * 10)
 * ```
 */
public class Cluster {
    public let selfAddress: String
    /** 本进程的启动标识（同 SimpleRemoteManager.selfUid） */
    public let selfUid: UInt64
    private let shared = ClusterShared()
    private let daemon: ActorRef
    private let system: CActorSystem
    // 排空可靠投递通道时需要读它的未确认计数（见 installCoordinatedShutdown）
    private let remote: SimpleRemoteManager
    private let shutdownInstalled = AtomicBool(false)
    private let downing: DowningStrategy

    /**
     * @param roles 本节点角色（对标 Akka roles）：随 gossip 传播，供集群感知路由/分片筛选节点。
     *              旧版本节点忽略角色扩展段，因此加入含旧节点的集群也安全。
     */
    public init(system: CActorSystem, remote: SimpleRemoteManager, seeds: Array<NetworkAddress>, settings: ClusterSettings,
        roles!: Array<String> = Array<String>(), dataCenter!: String = DEFAULT_DATA_CENTER) {
        this.system = system
        this.remote = remote
        this.selfAddress = remote.getLocalAddress().toString()
        this.selfUid = remote.selfUid()
        this.downing = settings.downing
        let seedAddrs = Array<String>(seeds.size, { i => seeds[i].toString() })
        let me = selfAddress
        let uid = selfUid
        let sh = shared
        let r = normalizeRoles(roles)
        this.daemon = system.actorOf({ => ClusterDaemon(me, uid, seedAddrs, remote, settings, sh, r, dataCenter) },
            "cluster-${me.replace(":", "_").replace(".", "_")}")
        remote.exposeActor("cluster", daemon)
        // G1-13：可靠消息编码失败 / 通道或预算满额被拒时，交给本系统的死信（对标 Akka dead letters）。
        // Cluster 同时持有 system 与 remote，是库内唯一的接线点；业务侧订阅 subscribeDeadLetters 即可看到这些消息
        remote.onDropped({ ev => system.publishDeadLetter(ev.message, ev.target) })
    }

    /**
     * 本节点使用的 downing 策略（来自 ClusterSettings.downing）。默认是 KeepMajority(7s)：可达性视图稳定后把
     * 少数派一侧的不可达成员 down 掉。显式配置 NoDowning 时不可达成员只能手动 down，分片获取与单例 HandOver
     * 会一直等待它们（见 ShardingSettings / ClusterSingletonSettings 的说明）。
     */
    public func downingStrategy(): DowningStrategy {
        downing
    }

    /**
     * 以 NoDowning 启动时是否已记录 WARN（可观测性，G1-11）。默认配置（KeepMajority）下为 false。
     * 日志不便断言时用这个查询确认提醒已发出；生产请勿依赖 NoDowning。
     */
    public func noDowningWarningEmitted(): Bool {
        synchronized(shared.lock) {
            shared.noDowningWarned
        }
    }

    /** 本节点的角色（与 Member.roles 一致，排序去重） */
    public func roles(): Array<String> {
        match (selfMember()) {
            case Some(m) => m.roles
            case None => Array<String>()
        }
    }

    /** 本节点所属数据中心（未配置时为 "default"） */
    public func dataCenter(): String {
        match (selfMember()) {
            case Some(m) => m.dataCenter
            case None => DEFAULT_DATA_CENTER
        }
    }

    public func state(): ClusterSnapshot {
        synchronized(shared.lock) {
            shared.snapshot
        }
    }

    /**
     * 成员层的内部规模（E12′，诊断用）：(gossip 中的成员记录数, 墓碑数, 故障检测器数)。
     * 被移除的成员只留墓碑、墓碑按 pruneTombstonesAfter 清除，检测器只为当前成员建立——三者都不随历史增长
     */
    public func membershipStats(): (Int64, Int64, Int64) {
        synchronized(shared.lock) {
            (shared.gossipRecords, shared.tombstoneCount, shared.detectorCount)
        }
    }

    /** 加入被拒绝的原因（配置不兼容，E42）；None 表示没有被拒绝 */
    public func joinRejection(): Option<String> {
        synchronized(shared.lock) {
            shared.joinRejection
        }
    }

    /**
     * 一次加锁同时读取"快照 + 是否已终止"。
     * 分片路由每次投递都要判断成员视图与终止状态，分成两次加锁会在热路径上多一次锁往返；
     * 快照按不可变对象整体替换，返回引用即可安全使用。
     */
    public func stateAndTerminated(): (ClusterSnapshot, Bool) {
        synchronized(shared.lock) {
            (shared.snapshot, shared.terminated)
        }
    }

    public func members(): Array<Member> {
        state().members
    }

    /** "地址#uid"：本节点实例的唯一标识（对标 Akka Cluster.selfUniqueAddress） */
    public func selfUniqueAddress(): String {
        uniqueAddressOf(selfAddress, selfUid)
    }

    /** 本实例的成员记录（本地址的记录属于别的实例时为 None） */
    public func selfMember(): Option<Member> {
        match (state().member(selfAddress)) {
            case Some(m) where m.uid == selfUid => Some(m)
            case _ => None<Member>
        }
    }

    public func leader(): Option<String> {
        state().leader
    }

    public func isUp(): Bool {
        match (selfMember()) {
            case Some(m) => m.status == MemberStatus.Up
            case None => false
        }
    }

    /** 已离开或被 down，不再参与集群 */
    public func isTerminated(): Bool {
        synchronized(shared.lock) {
            shared.terminated
        }
    }

    /** 本节点是否因脑裂处理（本侧不满足存活条件）而停止参与集群 */
    public func isDownedBySbr(): Bool {
        synchronized(shared.lock) {
            shared.downedBySbr
        }
    }

    /** 最老的、可达的 Up 成员（Cluster Singleton 运行在这里） */
    public func oldest(): Option<Member> {
        let s = state()
        var best: Option<Member> = None
        for (m in s.members) {
            if (m.status != MemberStatus.Up) {
                continue
            }
            var unreachable = false
            for (u in s.unreachable) {
                if (u == m.address) {
                    unreachable = true
                }
            }
            if (unreachable) {
                continue
            }
            match (best) {
                case Some(b) where b.isOlderThan(m) => ()
                case _ => best = Some(m)
            }
        }
        best
    }

    /**
     * 订阅集群事件。订阅时先按当前状态回放（每个成员一条与其状态对应的事件、当前 Leader），
     * 之后推送变化；回调在集群守护 Actor 线程中执行，不要在其中阻塞。
     */
    public func subscribe(callback: (ClusterEvent) -> Unit): Unit {
        let snap = synchronized(shared.lock) {
            shared.subscribers.add(callback)
            shared.snapshot
        }
        for (m in snap.members) {
            let e = match (m.status) {
                case Joining => ClusterEvent.MemberJoined(m)
                case Up => ClusterEvent.MemberUp(m)
                case Leaving => ClusterEvent.MemberLeft(m)
                case Exiting => ClusterEvent.MemberExited(m)
                case Down => ClusterEvent.MemberDowned(m)
                case Removed => ClusterEvent.MemberRemoved(m)
            }
            callback(e)
        }
        if (snap.leader.isSome()) {
            callback(ClusterEvent.LeaderChanged(snap.leader))
        }
    }

    /** 优雅离开：Leaving → Exiting → Removed */
    public func leave(): Unit {
        daemon.tell(LocalCommand("leave", selfAddress))
    }

    /** 把某个成员标记为 Down（通常用于确认已宕机的不可达节点） */
    public func down(address: String): Unit {
        daemon.tell(LocalCommand("down", address))
    }

    /** 等待本节点变为 Up */
    public func awaitUp(timeout: Duration): Bool {
        let deadline = MonoTime.now() + timeout
        while (!isUp()) {
            if (MonoTime.now() > deadline) {
                return false
            }
            sleep(Duration.millisecond * 5)
        }
        true
    }

    /** (已发送的 gossip 数) */
    public func gossipCount(): Int64 {
        synchronized(shared.lock) {
            shared.gossipsSent
        }
    }

    /** 停止本节点的集群守护 Actor（不通知其他成员；模拟宕机请同时停止远程管理器） */
    public func shutdown(): Unit {
        system.stop(daemon)
    }

    /**
     * 把优雅离开接入协调关闭（差距 4.1 / C3，G1-7）：在 cluster-leave 阶段按顺序收尾：
     * 1. 发送 leave，等待本地离开 Up（其余节点看到 Leaving/Exiting，而不是直接不可达）；
     * 2. 等待本地托管的分片实体全部移交出去（归属重算后旧节点上的实体停止）；
     * 3. 等待本地运行的 ClusterSingleton 实例 HandOver 停止（其他节点成为最老成员后发起移交）；
     * 4. 排空可靠投递通道：给在途未确认消息一个被确认的机会。
     * 之后 actor-system-terminate 阶段才停止守护 Actor。四个等待共用一个预算，超时只记日志、继续关闭。
     *
     * @param waitForLeave 各等待共用的总预算（有界）；超时只记日志、不阻塞关闭流程
     * @param shardings 本节点上需要等待移交的分片区域；空数组表示不等分片
     * @param singletons 本节点上需要等待 HandOver 的单例；空数组表示不等单例
     *
     * 单节点集群（或视图里已只剩自己）跳过 2~4，避免无意义的等待。
     * 幂等；与 Akka 的阶段超时语义一致，任何一步卡住都不会让关闭永远结束不了。
     */
    public func installCoordinatedShutdown(waitForLeave!: Duration = Duration.second * 2,
        shardings!: Array<ClusterSharding> = Array<ClusterSharding>(),
        singletons!: Array<ClusterSingleton> = Array<ClusterSingleton>()): Unit {
        if (!shutdownInstalled.compareAndSwap(false, true)) {
            return
        }
        let cs = system.getRuntime().getCoordinatedShutdown()
        cs.registerTask(CoordinatedShutdown.PhaseClusterLeave, "cluster-leave-${selfAddress}", { =>
            try {
                leave()
                let deadline = MonoTime.now() + waitForLeave
                while (isUp() && MonoTime.now() < deadline) {
                    sleep(Duration.millisecond * 10)
                }
                // 只剩自己时没有接管者，2~4 无意义（徒然耗尽预算）
                let multiNode = state().members.size > 1
                // C3：等本地托管的实体全部移交（离开后分片归属重算，旧节点上的实体停止）
                if (multiNode && shardings.size > 0 && MonoTime.now() < deadline) {
                    while (MonoTime.now() < deadline) {
                        var local: Int64 = 0
                        for (s in shardings) {
                            local += s.localEntityCount()
                        }
                        if (local == 0) {
                            break
                        }
                        sleep(Duration.millisecond * 10)
                    }
                }
                // G1-7：等本节点的单例实例 HandOver 停止（新最老成员会发 HANDOVER_TO_ME）
                if (multiNode && singletons.size > 0 && MonoTime.now() < deadline) {
                    while (MonoTime.now() < deadline) {
                        var running = false
                        for (s in singletons) {
                            if (s.isRunningHere()) {
                                running = true
                                break
                            }
                        }
                        if (!running) {
                            break
                        }
                        sleep(Duration.millisecond * 10)
                    }
                }
                // G1-7：可靠投递通道排空——在途未确认消息先被确认，再让上层停远程管理器
                if (MonoTime.now() < deadline) {
                    while (remote.reliableBudgetUsage().retainedUnacked > 0 && MonoTime.now() < deadline) {
                        sleep(Duration.millisecond * 10)
                    }
                }
            } catch (e: Exception) {
                // 已经离开或守护 Actor 已停止：关闭流程继续
            }
        })
    }
}
