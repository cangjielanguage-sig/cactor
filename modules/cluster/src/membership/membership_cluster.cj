/*
 * CActor Cluster - 成员管理：Cluster 对外接口（P2-20 拆分文件）
 *
 * 原 membership.cj（1331 行）拆为同包两个文件，公开 API 不变：
 * - membership.cj          ClusterDaemon（成员守护 Actor）与内部消息
 * - membership_cluster.cj  Cluster 对外接口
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
