/*
 * CActor Platform.Party - 多方会话（F2 / AR9）
 *
 * Party 是一个有主持者的成员表：加入/离开、广播、成员上限、主持人失联自动转移。
 * 成员可以是本地或远程 ActorRef（跨节点的广播直接 tell），因此 Party 本身放在哪个节点
 * 不影响成员分布；主持人 = 最早加入的存活成员（离开/失联后自动顺延，无需额外选举）。
 *
 * 成员失联检测复用 DeathWatch：加入时 context.watch，Terminated 时移除；显式 leave 时 unwatch。
 * 本原语不做业务语义（群聊/协作/辩论的规则由使用方定义），只维护成员关系与投递。
 *
 * 邀请（F2 扩展）：由 Party 成员签发、可撤销、可过期的邀请令牌，复用 G1 的 ScopedToken
 * （HMAC 签名、路径绑定到本 Party、scope=call），不引入新密码学。
 */
package cactor_platform.party

import std.collection.*
import std.time.*
import cactor.api.{CActorSystem}
import cactor_core.actor.{Actor, ActorContext, ActorRef, Terminated}
import cactor_core.dsl.{AskInbox}
import cactor_core.message.{Message, MessageResult, StringMessage}
import cactor_remote.{RemoteActorRef}
import cactor_platform.auth.{AccessOp, ScopedToken, ScopedTokenCodec, ScopedTokenResult}

/** 派对成员：id 唯一，ref 用于广播与 DeathWatch */
public class PartyMember {
    public let id: String
    public let role: String
    public let ref: ActorRef
    public let joinedAtMillis: Int64

    public init(id: String, role: String, ref: ActorRef, joinedAtMillis: Int64) {
        this.id = id
        this.role = role
        this.ref = ref
        this.joinedAtMillis = joinedAtMillis
    }

    public static func create(id: String, role: String, ref: ActorRef): PartyMember {
        PartyMember(id, role, ref, DateTime.now().toUnixTimeStamp().toMilliseconds())
    }

    /** 可序列化标识：用于睡眠/重启后按路径解析回引用（远程与本地共用同一路径形态） */
    public func pathString(): String {
        ref.path.toString()
    }
}

/** 加入结果：上限拒绝是明确结果（accepted=false + reason），不是静默丢弃 */
public struct PartyJoinOutcome {
    public let accepted: Bool
    public let reason: String
    public let hostId: String

    public init(accepted: Bool, reason: String, hostId: String) {
        this.accepted = accepted
        this.reason = reason
        this.hostId = hostId
    }
}

/**
 * 邀请（F2 扩展）：`id` 用于撤销/查询，`token` 是交给客户端的 G1 ScopedToken
 * （绑定本 Party 路径、scope=call、带过期时间）。
 */
public class PartyInvite {
    public let id: String
    public let token: String
    public let partyPath: String
    public let expiresAtMillis: Int64

    public init(id: String, token: String, partyPath: String, expiresAtMillis: Int64) {
        this.id = id
        this.token = token
        this.partyPath = partyPath
        this.expiresAtMillis = expiresAtMillis
    }
}

/** 邀请签发结果：未配置密钥 / 签发者非成员 / TTL 非正数都以明确原因返回（不静默失败） */
public struct PartyInviteOutcome {
    public let invite: Option<PartyInvite>
    public let reason: String

    public init(invite: Option<PartyInvite>, reason: String) {
        this.invite = invite
        this.reason = reason
    }
}

/** 管理操作结果（踢人/转移主持人）：拒绝带明确原因，不静默 */
public struct PartyAdminOutcome {
    public let ok: Bool
    public let reason: String
    public let hostId: String

    public init(ok: Bool, reason: String, hostId: String) {
        this.ok = ok
        this.reason = reason
        this.hostId = hostId
    }
}

/** Party 概要（GetPartySummary）：成员、主持人、公开性、未撤销邀请数与空闲状态 */
public class PartySummary {
    public let memberIds: Array<String>
    public let hostId: String
    public let isPublic: Bool
    public let inviteCount: Int64
    /** 是否处于空闲（SetPartyToIdle 后、下一条活动消息之前） */
    public let idle: Bool
    /** 进入空闲的时刻（毫秒时间戳）；非空闲为 0 */
    public let idleSinceMillis: Int64

    public init(memberIds: Array<String>, hostId: String, isPublic: Bool, inviteCount: Int64,
        idle!: Bool = false, idleSinceMillis!: Int64 = 0) {
        this.memberIds = memberIds
        this.hostId = hostId
        this.isPublic = isPublic
        this.inviteCount = inviteCount
        this.idle = idle
        this.idleSinceMillis = idleSinceMillis
    }

    public func memberCount(): Int64 {
        Int64(memberIds.size)
    }
}

/** 成员自述信息（GetPartySelfProfile）：调用者本人在 Party 里的身份 */
public class PartySelfProfile {
    public let memberId: String
    public let role: String
    public let joinedAtMillis: Int64
    public let isHost: Bool

    public init(memberId: String, role: String, joinedAtMillis: Int64, isHost: Bool) {
        this.memberId = memberId
        this.role = role
        this.joinedAtMillis = joinedAtMillis
        this.isHost = isHost
    }
}

/** Party 对外概要（GetPartyProfile）：只给公开元信息，不含成员明细 */
public class PartyProfile {
    public let path: String
    public let hostId: String
    public let isPublic: Bool
    public let memberCount: Int64
    public let idle: Bool
    public let createdAtMillis: Int64

    public init(path: String, hostId: String, isPublic: Bool, memberCount: Int64, idle: Bool,
        createdAtMillis: Int64) {
        this.path = path
        this.hostId = hostId
        this.isPublic = isPublic
        this.memberCount = memberCount
        this.idle = idle
        this.createdAtMillis = createdAtMillis
    }
}

/** 自身视角概要（GetPartySelfSummary）：Party 概要 + 调用者自己的成员信息（非成员时 self 为空） */
public class PartySelfSummary {
    public let summary: PartySummary
    public let self: Option<PartySelfProfile>

    public init(summary: PartySummary, self: Option<PartySelfProfile>) {
        this.summary = summary
        this.self = self
    }
}

// ---------------- 内部协议（经典消息，只在进程内使用） ----------------

class PartyJoin <: Message {
    let member: PartyMember

    init(member: PartyMember) {
        this.member = member
    }

    public func messageType(): String { "PartyJoin" }
}

class PartyLeave <: Message {
    let memberId: String

    init(memberId: String) {
        this.memberId = memberId
    }

    public func messageType(): String { "PartyLeave" }
}

class PartyBroadcastCmd <: Message {
    let text: String
    let exceptMemberId: Option<String>

    init(text: String, exceptMemberId: Option<String>) {
        this.text = text
        this.exceptMemberId = exceptMemberId
    }

    public func messageType(): String { "PartyBroadcast" }
}

/** 非阻塞广播（不需要回复；用于匹配结果等异步通知） */
class PartyNotify <: Message {
    let text: String

    init(text: String) {
        this.text = text
    }

    public func messageType(): String { "PartyNotify" }
}

class PartyMembersQuery <: Message {
    public func messageType(): String { "PartyMembersQuery" }
}

class PartyJoinReply <: Message {
    let outcome: PartyJoinOutcome

    init(outcome: PartyJoinOutcome) {
        this.outcome = outcome
    }

    public func messageType(): String { "PartyJoinReply" }
}

class PartyLeaveReply <: Message {
    let removed: Bool

    init(removed: Bool) {
        this.removed = removed
    }

    public func messageType(): String { "PartyLeaveReply" }
}

class PartyBroadcastReply <: Message {
    let delivered: Int64

    init(delivered: Int64) {
        this.delivered = delivered
    }

    public func messageType(): String { "PartyBroadcastReply" }
}

class PartyMembersReply <: Message {
    let members: Array<String>
    let hostId: String

    init(members: Array<String>, hostId: String) {
        this.members = members
        this.hostId = hostId
    }

    public func messageType(): String { "PartyMembersReply" }
}

// ---------------- 邀请协议（F2 扩展） ----------------

class PartyCreateInvite <: Message {
    let inviterId: String
    let subject: String
    let ttlMillis: Int64

    init(inviterId: String, subject: String, ttlMillis: Int64) {
        this.inviterId = inviterId
        this.subject = subject
        this.ttlMillis = ttlMillis
    }

    public func messageType(): String { "PartyCreateInvite" }
}

class PartyRevokeInvite <: Message {
    let inviteId: String

    init(inviteId: String) {
        this.inviteId = inviteId
    }

    public func messageType(): String { "PartyRevokeInvite" }
}

class PartyInviteQuery <: Message {
    let inviteId: String

    init(inviteId: String) {
        this.inviteId = inviteId
    }

    public func messageType(): String { "PartyInviteQuery" }
}

class PartyJoinByInvite <: Message {
    let inviteId: String
    let member: PartyMember

    init(inviteId: String, member: PartyMember) {
        this.inviteId = inviteId
        this.member = member
    }

    public func messageType(): String { "PartyJoinByInvite" }
}

class PartyCreateInviteReply <: Message {
    let outcome: PartyInviteOutcome

    init(outcome: PartyInviteOutcome) {
        this.outcome = outcome
    }

    public func messageType(): String { "PartyCreateInviteReply" }
}

class PartyRevokeInviteReply <: Message {
    let revoked: Bool

    init(revoked: Bool) {
        this.revoked = revoked
    }

    public func messageType(): String { "PartyRevokeInviteReply" }
}

class PartyInviteQueryReply <: Message {
    let partyPath: Option<String>
    let reason: String

    init(partyPath: Option<String>, reason: String) {
        this.partyPath = partyPath
        this.reason = reason
    }

    public func messageType(): String { "PartyInviteQueryReply" }
}

// ---------------- 管理协议（F2 扩展：踢人/转移主持人/公开性/概要） ----------------

class PartyKick <: Message {
    let kickerId: String
    let targetId: String

    init(kickerId: String, targetId: String) {
        this.kickerId = kickerId
        this.targetId = targetId
    }

    public func messageType(): String { "PartyKick" }
}

class PartyTransfer <: Message {
    let targetId: String

    init(targetId: String) {
        this.targetId = targetId
    }

    public func messageType(): String { "PartyTransfer" }
}

class PartySetPublicity <: Message {
    let value: Bool

    init(value: Bool) {
        this.value = value
    }

    public func messageType(): String { "PartySetPublicity" }
}

/** 把 Party 标记为空闲（SetPartyToIdle）；任何成员活动都会自动唤醒 */
class PartySetIdle <: Message {
    public func messageType(): String { "PartySetIdle" }
}

class PartySummaryQuery <: Message {
    public func messageType(): String { "PartySummaryQuery" }
}

class PartyAdminReply <: Message {
    let outcome: PartyAdminOutcome

    init(outcome: PartyAdminOutcome) {
        this.outcome = outcome
    }

    public func messageType(): String { "PartyAdminReply" }
}

class PartyPublicityReply <: Message {
    let value: Bool

    init(value: Bool) {
        this.value = value
    }

    public func messageType(): String { "PartyPublicityReply" }
}

class PartySummaryReply <: Message {
    let summary: PartySummary

    init(summary: PartySummary) {
        this.summary = summary
    }

    public func messageType(): String { "PartySummaryReply" }
}

class PartyProfileQuery <: Message {
    public func messageType(): String { "PartyProfileQuery" }
}

class PartyProfileReply <: Message {
    let profile: PartyProfile

    init(profile: PartyProfile) {
        this.profile = profile
    }

    public func messageType(): String { "PartyProfileReply" }
}

class PartySelfQuery <: Message {
    let memberId: String

    init(memberId: String) {
        this.memberId = memberId
    }

    public func messageType(): String { "PartySelfQuery" }
}

class PartySelfReply <: Message {
    let selfSummary: PartySelfSummary

    init(selfSummary: PartySelfSummary) {
        this.selfSummary = selfSummary
    }

    public func messageType(): String { "PartySelfReply" }
}

// ---------------- 睡眠/恢复（P1-12）：可序列化成员关系 ----------------

/** 取可落盘快照（成员只含路径字符串） */
class PartySnapshotQuery <: Message {
    public func messageType(): String { "PartySnapshotQuery" }
}

class PartySnapshotReply <: Message {
    let snapshot: PartySnapshot

    init(snapshot: PartySnapshot) {
        this.snapshot = snapshot
    }

    public func messageType(): String { "PartySnapshotReply" }
}

/** 取恢复时无法解析回引用的成员（观测"睡眠后哪些成员丢失"） */
class PartyDisconnectedQuery <: Message {
    public func messageType(): String { "PartyDisconnectedQuery" }
}

class PartyDisconnectedReply <: Message {
    let members: Array<PartyDisconnectedMember>

    init(members: Array<PartyDisconnectedMember>) {
        this.members = members
    }

    public func messageType(): String { "PartyDisconnectedReply" }
}

/** 维护成员表与主持者；所有状态只在本 Actor 线程上修改，无需锁 */
class PartyActor <: Actor {
    private let maxMembers: Int64
    // 邀请签名密钥；空 = 未启用邀请
    private let secret: String
    // 按加入顺序保存；主持人 = 第一个存活成员
    private let members = ArrayList<PartyMember>()
    // 未撤销的邀请：inviteId -> ScopedToken
    private let invites = HashMap<String, String>()
    private var inviteSeq: Int64 = 0
    private var partyPath: String = ""
    // 显式指定的主持人（TransferPartyOwnership）；为空时回退到"最早加入的存活成员"
    private var hostOverride: Option<String> = None<String>
    private var isPublic: Bool = false
    // SetPartyToIdle 标记；任何成员活动（加入/离开/广播/管理）都会清除
    private var idle: Bool = false
    private var idleSinceMillis: Int64 = 0
    // Party 创建时刻（GetPartyProfile 用）
    private var createdAtMillis: Int64 = 0
    // 睡眠/重启恢复（P1-12）：可序列化快照 + 路径→引用解析器
    private let restoreFrom: Option<PartySnapshot>
    private let resolver: Option<PartyMemberResolver>
    // 恢复时无法解析回引用的成员：可观测，不静默丢弃
    private let disconnected = ArrayList<PartyDisconnectedMember>()

    init(maxMembers: Int64, secret: String, restoreFrom!: Option<PartySnapshot> = None,
        resolver!: Option<PartyMemberResolver> = None) {
        this.maxMembers = maxMembers
        this.secret = secret
        this.restoreFrom = restoreFrom
        this.resolver = resolver
    }

    public func onStarted(context: ActorContext): Unit {
        partyPath = context.self.path.toString()
        createdAtMillis = nowMillis()
        match (restoreFrom) {
            case Some(snapshot) => restoreMembers(context, snapshot)
            case None => ()
        }
    }

    /**
     * 按快照重建成员：每个成员经解析器把路径还原为引用；失败者记入 `disconnected` 并通知其余成员。
     * 成员顺序保持快照顺序（主持人回退逻辑不变）。
     */
    private func restoreMembers(context: ActorContext, snapshot: PartySnapshot): Unit {
        createdAtMillis = snapshot.createdAtMillis
        isPublic = snapshot.isPublic
        idle = snapshot.idle
        idleSinceMillis = snapshot.idleSinceMillis
        for (m in snapshot.members) {
            let resolved = match (resolver) {
                case Some(r) => r.resolve(m.path)
                case None => None<ActorRef>
            }
            match (resolved) {
                case Some(ref) =>
                    if (Int64(members.size) >= maxMembers) {
                        disconnected.add(PartyDisconnectedMember(m.id, m.role, m.path, "party is full after restore"))
                    } else {
                        let member = PartyMember(m.id, m.role, ref, m.joinedAtMillis)
                        members.add(member)
                        // 远程成员不能走本地 DeathWatch（与 join 一致）
                        match (member.ref) {
                            case _: RemoteActorRef => ()
                            case _ => context.watch(member.ref)
                        }
                    }
                case None =>
                    disconnected.add(PartyDisconnectedMember(m.id, m.role, m.path, "unresolved actor path"))
            }
        }
        if (!snapshot.hostId.isEmpty() && indexOf(snapshot.hostId) >= 0) {
            hostOverride = Some<String>(snapshot.hostId)
        }
        // 把"谁没回来"告诉其余成员：恢复不是静默丢人
        for (d in disconnected) {
            let notice = StringMessage("party.member.disconnected:${d.id}")
            for (m in members) {
                m.ref.tell(notice)
            }
        }
    }

    private func buildSnapshot(): PartySnapshot {
        let arr = ArrayList<PartyMemberSnapshot>()
        for (m in members) {
            arr.add(PartyMemberSnapshot(m.id, m.role, m.pathString(), m.joinedAtMillis))
        }
        PartySnapshot(arr.toArray(), hostId(), isPublic, idle, idleSinceMillis, createdAtMillis)
    }

    private func nowMillis(): Int64 {
        DateTime.now().toUnixTimeStamp().toMilliseconds()
    }

    /** 有成员活动：退出空闲。放在所有活动分支入口，避免逐处重复判断 */
    private func markActive(): Unit {
        if (idle) {
            idle = false
            idleSinceMillis = 0
        }
    }

    private func buildSummary(): PartySummary {
        let ids = ArrayList<String>()
        for (m in members) {
            ids.add(m.id)
        }
        PartySummary(ids.toArray(), hostId(), isPublic, Int64(invites.size),
            idle: idle, idleSinceMillis: idleSinceMillis)
    }

    private func selfProfileOf(memberId: String): Option<PartySelfProfile> {
        let idx = indexOf(memberId)
        if (idx < 0) {
            return None<PartySelfProfile>
        }
        let m = members[idx]
        Some<PartySelfProfile>(PartySelfProfile(m.id, m.role, m.joinedAtMillis, m.id == hostId()))
    }

    /** 校验邀请：存在、未撤销、签名有效、未过期、绑定本 Party 且允许 call */
    private func verifyInvite(inviteId: String): (Option<ScopedToken>, String) {
        let token = match (invites.get(inviteId)) {
            case Some(t) => t
            case None => return (None<ScopedToken>, "invite not found or revoked")
        }
        if (secret.isEmpty()) {
            return (None<ScopedToken>, "invites disabled: party secret not configured")
        }
        match (ScopedTokenCodec.verify(secret, token, nowMillis: nowMillis())) {
            case ScopedTokenResult.Valid(t) =>
                if (!t.covers(partyPath) || !t.allows(AccessOp.Call)) {
                    (None<ScopedToken>, "invite scope mismatch")
                } else {
                    (Some<ScopedToken>(t), "")
                }
            case ScopedTokenResult.Expired(_) => (None<ScopedToken>, "invite expired")
            case ScopedTokenResult.Invalid(reason) => (None<ScopedToken>, "invite invalid: ${reason}")
        }
    }

    /** 加入的公共逻辑（普通加入与按邀请加入共用） */
    private func joinOutcome(member: PartyMember, context: ActorContext): PartyJoinOutcome {
        if (indexOf(member.id) >= 0) {
            return PartyJoinOutcome(true, "already joined", hostId())
        }
        if (Int64(members.size) >= maxMembers) {
            return PartyJoinOutcome(false, "party is full", hostId())
        }
        members.add(member)
        // 远程成员不能走本地 DeathWatch；跨节点离开由客户端显式 leave
        match (member.ref) {
            case _: RemoteActorRef => ()
            case _ => context.watch(member.ref)
        }
        PartyJoinOutcome(true, "", hostId())
    }

    public prop name: String {
        get() { "party" }
    }

    public prop description: String {
        get() { "party member registry" }
    }

    private func hostId(): String {
        if (let Some(id) <- hostOverride) {
            if (indexOf(id) >= 0) {
                return id
            }
        }
        if (members.size > 0) {
            members[0].id
        } else {
            ""
        }
    }

    /** 移除成员后清理失效的主持人覆盖（回退到"最早加入的存活成员"） */
    private func clearHostIf(removedId: String): Unit {
        match (hostOverride) {
            case Some(h) => if (h == removedId) { hostOverride = None<String> }
            case None => ()
        }
    }

    /** 踢人：只有主持人可踢、不能踢自己、目标必须存在（拒绝带明确原因） */
    private func kickOutcome(kickerId: String, targetId: String, context: ActorContext): PartyAdminOutcome {
        if (indexOf(kickerId) < 0) {
            return PartyAdminOutcome(false, "kicker is not a member", hostId())
        }
        if (kickerId != hostId()) {
            return PartyAdminOutcome(false, "only host can kick", hostId())
        }
        if (targetId == kickerId) {
            return PartyAdminOutcome(false, "cannot kick self", hostId())
        }
        let idx = indexOf(targetId)
        if (idx < 0) {
            return PartyAdminOutcome(false, "member not found", hostId())
        }
        let m = removeAt(idx)
        match (m.ref) {
            case _: RemoteActorRef => ()
            case _ => context.unwatch(m.ref)
        }
        clearHostIf(m.id)
        PartyAdminOutcome(true, "", hostId())
    }

    private func indexOf(id: String): Int64 {
        for (i in 0..members.size) {
            if (members[i].id == id) {
                return i
            }
        }
        -1
    }

    private func removeAt(index: Int64): PartyMember {
        let m = members[index]
        members.remove(at: index)
        m
    }

    public func receive(message: Message, context: ActorContext): MessageResult {
        match (message) {
            case j: PartyJoin =>
                markActive()
                context.reply(PartyJoinReply(joinOutcome(j.member, context)))
            case ji: PartyJoinByInvite =>
                let (token, reason) = verifyInvite(ji.inviteId)
                match (token) {
                    case Some(_) =>
                        markActive()
                        context.reply(PartyJoinReply(joinOutcome(ji.member, context)))
                    case None => context.reply(PartyJoinReply(PartyJoinOutcome(false, reason, hostId())))
                }
            case ci: PartyCreateInvite =>
                if (secret.isEmpty()) {
                    context.reply(PartyCreateInviteReply(
                        PartyInviteOutcome(None<PartyInvite>, "invites disabled: party secret not configured")))
                } else if (indexOf(ci.inviterId) < 0) {
                    context.reply(PartyCreateInviteReply(
                        PartyInviteOutcome(None<PartyInvite>, "inviter is not a member")))
                } else if (ci.ttlMillis <= 0) {
                    context.reply(PartyCreateInviteReply(
                        PartyInviteOutcome(None<PartyInvite>, "invite ttl must be positive")))
                } else {
                    markActive()
                    let now = nowMillis()
                    let token = ScopedTokenCodec.issue(secret, ci.subject, partyPath, ["call"],
                        ttlMillis: ci.ttlMillis, nowMillis: now)
                    inviteSeq++
                    let id = "inv-${inviteSeq}"
                    invites[id] = token
                    context.reply(PartyCreateInviteReply(
                        PartyInviteOutcome(Some<PartyInvite>(PartyInvite(id, token, partyPath, now + ci.ttlMillis)), "")))
                }
            case ri: PartyRevokeInvite =>
                markActive()
                let existed = invites.contains(ri.inviteId)
                if (existed) {
                    invites.remove(ri.inviteId)
                }
                context.reply(PartyRevokeInviteReply(existed))
            case iq: PartyInviteQuery =>
                let (token, reason) = verifyInvite(iq.inviteId)
                match (token) {
                    case Some(_) => context.reply(PartyInviteQueryReply(Some<String>(partyPath), ""))
                    case None => context.reply(PartyInviteQueryReply(None<String>, reason))
                }
            case k: PartyKick =>
                markActive()
                context.reply(PartyAdminReply(kickOutcome(k.kickerId, k.targetId, context)))
            case tr: PartyTransfer =>
                markActive()
                if (indexOf(tr.targetId) < 0) {
                    context.reply(PartyAdminReply(PartyAdminOutcome(false, "target is not a member", hostId())))
                } else {
                    hostOverride = Some<String>(tr.targetId)
                    context.reply(PartyAdminReply(PartyAdminOutcome(true, "", hostId())))
                }
            case sp: PartySetPublicity =>
                markActive()
                isPublic = sp.value
                context.reply(PartyPublicityReply(isPublic))
            case _: PartySetIdle =>
                let wasIdle = idle
                if (!idle) {
                    idle = true
                    idleSinceMillis = nowMillis()
                }
                context.reply(PartyAdminReply(PartyAdminOutcome(true,
                    if (wasIdle) { "already idle" } else { "" }, hostId())))
            case _: PartySummaryQuery =>
                context.reply(PartySummaryReply(buildSummary()))
            case _: PartyProfileQuery =>
                context.reply(PartyProfileReply(PartyProfile(partyPath, hostId(), isPublic,
                    Int64(members.size), idle, createdAtMillis)))
            case sq: PartySelfQuery =>
                context.reply(PartySelfReply(PartySelfSummary(buildSummary(), selfProfileOf(sq.memberId))))
            case l: PartyLeave =>
                markActive()
                let idx = indexOf(l.memberId)
                if (idx < 0) {
                    context.reply(PartyLeaveReply(false))
                } else {
                    let m = removeAt(idx)
                    match (m.ref) {
                        case _: RemoteActorRef => ()
                        case _ => context.unwatch(m.ref)
                    }
                    clearHostIf(m.id)
                    context.reply(PartyLeaveReply(true))
                }
            case b: PartyBroadcastCmd =>
                markActive()
                var delivered: Int64 = 0
                for (m in members) {
                    let skip = match (b.exceptMemberId) {
                        case Some(id) => id == m.id
                        case None => false
                    }
                    if (!skip) {
                        m.ref.tell(StringMessage(b.text))
                        delivered++
                    }
                }
                context.reply(PartyBroadcastReply(delivered))
            case n: PartyNotify =>
                // 非阻塞广播：异步通知没有调用方等待回复，逐成员 tell 即可
                markActive()
                for (m in members) {
                    m.ref.tell(StringMessage(n.text))
                }
            case q: PartyMembersQuery =>
                let ids = ArrayList<String>()
                for (m in members) {
                    ids.add(m.id)
                }
                context.reply(PartyMembersReply(ids.toArray(), hostId()))
            case _: PartySnapshotQuery =>
                context.reply(PartySnapshotReply(buildSnapshot()))
            case _: PartyDisconnectedQuery =>
                context.reply(PartyDisconnectedReply(disconnected.toArray()))
            case t: Terminated =>
                markActive()
                let path = t.actor.path.toString()
                for (i in 0..members.size) {
                    if (members[i].ref.path.toString() == path) {
                        let removed = members[i]
                        members.remove(at: i)
                        clearHostIf(removed.id)
                        break
                    }
                }
            case _ => return MessageResult.Unhandled
        }
        MessageResult.Handled
    }
}

/**
 * Party 的调用端：所有方法在调用线程同步等待 Actor 的回复。
 * 不要在有严格延迟要求的 Actor 处理方法里调用阻塞方法（用 tell 版本或放入 ThreadPerActor）。
 */
public class PartyHost {
    private let ref: ActorRef
    private let system: CActorSystem
    private let timeout: Duration

    private init(system: CActorSystem, ref: ActorRef, timeout: Duration) {
        this.system = system
        this.ref = ref
        this.timeout = timeout
    }

    /**
     * 创建并启动一个 Party Actor。
     * @param secret 邀请签名密钥（复用 G1 ScopedToken）；为空时创建邀请会以明确原因失败
     */
    public static func start(system: CActorSystem, name: String, maxMembers!: Int64 = 16,
        secret!: String = "", timeout!: Duration = Duration.second * 5): PartyHost {
        if (maxMembers <= 0) {
            throw IllegalArgumentException("Party 成员上限必须为正数: ${maxMembers}")
        }
        let ref = system.actorOf({ => PartyActor(maxMembers, secret) }, name)
        PartyHost(system, ref, timeout)
    }

    /**
     * 从可落盘快照恢复一个 Party（P1-12）：成员按路径经 `resolver` 解析回引用，
     * 解析失败的成员记入 `disconnectedMembers()` 并通知其余成员（不静默丢人）。
     * 与 `start` 的区别仅在于初始成员来自快照。
     */
    public static func resume(system: CActorSystem, name: String, snapshot: PartySnapshot,
        resolver: PartyMemberResolver, maxMembers!: Int64 = 16, secret!: String = "",
        timeout!: Duration = Duration.second * 5): PartyHost {
        if (maxMembers <= 0) {
            throw IllegalArgumentException("Party 成员上限必须为正数: ${maxMembers}")
        }
        let ref = system.actorOf({ => PartyActor(maxMembers, secret,
            restoreFrom: Some<PartySnapshot>(snapshot), resolver: Some<PartyMemberResolver>(resolver)) }, name)
        PartyHost(system, ref, timeout)
    }

    /** 签发邀请（仅 Party 现有成员可签发）；返回的 token 交给客户端 */
    public func createInvite(inviterId: String, subject: String, ttl: Duration): PartyInviteOutcome {
        let cmd = PartyCreateInvite(inviterId, subject, ttl.toMilliseconds())
        match (AskInbox.ask(ref, cmd).get(timeout) as PartyCreateInviteReply) {
            case Some(r) => r.outcome
            case None => throw IllegalStateException("Party.createInvite 收到了非预期回复")
        }
    }

    /** 撤销邀请（幂等：已撤销/不存在返回 false） */
    public func revokeInvite(inviteId: String): Bool {
        match (AskInbox.ask(ref, PartyRevokeInvite(inviteId)).get(timeout) as PartyRevokeInviteReply) {
            case Some(r) => r.revoked
            case None => throw IllegalStateException("Party.revokeInvite 收到了非预期回复")
        }
    }

    /** 按邀请查 Party 路径（GetPartyFromInvite）：有效则返回本 Party 路径 */
    public func partyOfInvite(inviteId: String): Option<String> {
        match (AskInbox.ask(ref, PartyInviteQuery(inviteId)).get(timeout) as PartyInviteQueryReply) {
            case Some(r) => r.partyPath
            case None => throw IllegalStateException("Party.partyOfInvite 收到了非预期回复")
        }
    }

    /** 按邀请加入（SendJoinRequest）：邀请无效/过期/被撤销时 accepted=false 并给出原因 */
    public func joinByInvite(inviteId: String, member: PartyMember): PartyJoinOutcome {
        match (AskInbox.ask(ref, PartyJoinByInvite(inviteId, member)).get(timeout) as PartyJoinReply) {
            case Some(r) => r.outcome
            case None => throw IllegalStateException("Party.joinByInvite 收到了非预期回复")
        }
    }

    /** 踢人（KickMember）：只有主持人可踢，不能踢自己；拒绝带明确原因 */
    public func kick(kickerId: String, targetId: String): PartyAdminOutcome {
        match (AskInbox.ask(ref, PartyKick(kickerId, targetId)).get(timeout) as PartyAdminReply) {
            case Some(r) => r.outcome
            case None => throw IllegalStateException("Party.kick 收到了非预期回复")
        }
    }

    /** 显式转移主持人（TransferPartyOwnership）：目标必须是当前成员 */
    public func transferOwnership(targetId: String): PartyAdminOutcome {
        match (AskInbox.ask(ref, PartyTransfer(targetId)).get(timeout) as PartyAdminReply) {
            case Some(r) => r.outcome
            case None => throw IllegalStateException("Party.transferOwnership 收到了非预期回复")
        }
    }

    /** 设置公开性（SetPartyPublicity），返回设置后的值 */
    public func setPublicity(value: Bool): Bool {
        match (AskInbox.ask(ref, PartySetPublicity(value)).get(timeout) as PartyPublicityReply) {
            case Some(r) => r.value
            case None => throw IllegalStateException("Party.setPublicity 收到了非预期回复")
        }
    }

    /**
     * 把 Party 标记为空闲（SetPartyToIdle）。幂等：已空闲时 ok=true、reason="already idle"。
     * 空闲只是状态标记，任何成员活动（加入/离开/广播/管理）都会自动清除，不需要显式唤醒。
     */
    public func setIdle(): PartyAdminOutcome {
        match (AskInbox.ask(ref, PartySetIdle()).get(timeout) as PartyAdminReply) {
            case Some(r) => r.outcome
            case None => throw IllegalStateException("Party.setIdle 收到了非预期回复")
        }
    }

    /** 当前是否空闲（读 Party 概要） */
    public func isIdle(): Bool {
        summary().idle
    }

    /** Party 对外概要（GetPartyProfile）：路径、主持人、公开性、成员数、空闲、创建时间 */
    public func profile(): PartyProfile {
        match (AskInbox.ask(ref, PartyProfileQuery()).get(timeout) as PartyProfileReply) {
            case Some(r) => r.profile
            case None => throw IllegalStateException("Party.profile 收到了非预期回复")
        }
    }

    /** 成员自述（GetPartySelfProfile）：调用者本人在 Party 里的身份，非成员返回 None */
    public func selfProfile(memberId: String): Option<PartySelfProfile> {
        match (AskInbox.ask(ref, PartySelfQuery(memberId)).get(timeout) as PartySelfReply) {
            case Some(r) => r.selfSummary.self
            case None => throw IllegalStateException("Party.selfProfile 收到了非预期回复")
        }
    }

    /** 自身视角概要（GetPartySelfSummary）：Party 概要 + 自己的成员信息（非成员时 self 为空） */
    public func selfSummary(memberId: String): PartySelfSummary {
        match (AskInbox.ask(ref, PartySelfQuery(memberId)).get(timeout) as PartySelfReply) {
            case Some(r) => r.selfSummary
            case None => throw IllegalStateException("Party.selfSummary 收到了非预期回复")
        }
    }

    /** Party 概要（GetPartySummary）：成员、主持人、公开性、未撤销邀请数 */
    public func summary(): PartySummary {
        match (AskInbox.ask(ref, PartySummaryQuery()).get(timeout) as PartySummaryReply) {
            case Some(r) => r.summary
            case None => throw IllegalStateException("Party.summary 收到了非预期回复")
        }
    }

    public func join(member: PartyMember): PartyJoinOutcome {
        match (AskInbox.ask(ref, PartyJoin(member)).get(timeout) as PartyJoinReply) {
            case Some(r) => r.outcome
            case None => throw IllegalStateException("Party.join 收到了非预期回复")
        }
    }

    public func leave(memberId: String): Bool {
        match (AskInbox.ask(ref, PartyLeave(memberId)).get(timeout) as PartyLeaveReply) {
            case Some(r) => r.removed
            case None => throw IllegalStateException("Party.leave 收到了非预期回复")
        }
    }

    /** 广播文本给所有成员（可排除一个成员，例如消息发起者） */
    public func broadcast(text: String, exceptMemberId!: Option<String> = None): Int64 {
        match (AskInbox.ask(ref, PartyBroadcastCmd(text, exceptMemberId)).get(timeout) as PartyBroadcastReply) {
            case Some(r) => r.delivered
            case None => throw IllegalStateException("Party.broadcast 收到了非预期回复")
        }
    }

    /** 非阻塞广播：发完即返回，不等待 Actor 回复（用于匹配结果等异步通知） */
    public func notify(text: String): Unit {
        ref.tell(PartyNotify(text))
    }

    /** 当前成员 id（按加入顺序） */
    public func memberIds(): Array<String> {
        match (AskInbox.ask(ref, PartyMembersQuery()).get(timeout) as PartyMembersReply) {
            case Some(r) => r.members
            case None => throw IllegalStateException("Party.members 收到了非预期回复")
        }
    }

    /** 当前主持人 id；成员为空时为空串 */
    public func hostId(): String {
        match (AskInbox.ask(ref, PartyMembersQuery()).get(timeout) as PartyMembersReply) {
            case Some(r) => r.hostId
            case None => throw IllegalStateException("Party.host 收到了非预期回复")
        }
    }

    public func memberCount(): Int64 {
        Int64(memberIds().size)
    }

    /** 当前成员关系的可落盘快照（P1-12）：睡眠/重启前保存，`resume` 时用来恢复 */
    public func snapshot(): PartySnapshot {
        match (AskInbox.ask(ref, PartySnapshotQuery()).get(timeout) as PartySnapshotReply) {
            case Some(r) => r.snapshot
            case None => throw IllegalStateException("Party.snapshot 收到了非预期回复")
        }
    }

    /** 恢复时无法解析回引用的成员（观测"睡眠后哪些成员丢失"，含原因） */
    public func disconnectedMembers(): Array<PartyDisconnectedMember> {
        match (AskInbox.ask(ref, PartyDisconnectedQuery()).get(timeout) as PartyDisconnectedReply) {
            case Some(r) => r.members
            case None => throw IllegalStateException("Party.disconnectedMembers 收到了非预期回复")
        }
    }

    public func stop(): Unit {
        system.stop(ref)
    }
}
