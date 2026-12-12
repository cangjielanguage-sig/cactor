/*
 * CActor Platform.Party - 多方会话：数据类型与消息（P2-20 拆分文件）
 *
 * 原 party.cj（1068 行）拆为同包两个文件，公开 API 不变：
 * - party_types.cj  数据类型（PartyMember / Profile / 邀请）与内部消息协议
 * - party.cj        PartyActor 与对外入口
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
