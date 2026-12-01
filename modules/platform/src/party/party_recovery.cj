/*
 * CActor Platform.Party - 可恢复的成员关系（P1-12）
 *
 * Party 的成员本质是 ActorRef，不能直接序列化。本文件把"成员关系"拆成可序列化标识
 * （id / role / 路径字符串 / 加入时间）与"当前引用"两部分：
 *   - `PartySnapshot` 只保存路径字符串，可落盘（JSON）后跨睡眠/重启保留；
 *   - 唤醒时由 `PartyMemberResolver` 按路径把引用解析回来（远程成员由解析器构造远程引用）；
 *   - 解析失败的成员不静默丢弃：记入 `PartyDisconnectedMember`（含原因），并通知其余成员。
 *
 * 边界：PartyActor 不会自动睡眠；这是"持久化成员关系 + 显式恢复"的载体。
 * 使用方在睡眠前 `PartyHost.snapshot()` 落盘，唤醒时 `PartyHost.resume(..., resolver)` 重建。
 */
package cactor_platform.party

import std.collection.*
import stdx.encoding.json.*
import cactor_core.actor.{ActorRef}

/** 成员的可序列化标识（不含引用；路径由 `ActorRef.path.toString()` 得到） */
public class PartyMemberSnapshot {
    public let id: String
    public let role: String
    public let path: String
    public let joinedAtMillis: Int64

    public init(id: String, role: String, path: String, joinedAtMillis: Int64) {
        this.id = id
        this.role = role
        this.path = path
        this.joinedAtMillis = joinedAtMillis
    }
}

/**
 * 恢复时无法解析回引用的成员：保留 id/role/路径与原因，供运维观测与显式处理。
 * 这类成员**不会**被当作普通成员继续广播（没有可用引用），也不会被静默删除而不留痕迹。
 */
public class PartyDisconnectedMember {
    public let id: String
    public let role: String
    public let path: String
    public let reason: String

    public init(id: String, role: String, path: String, reason: String) {
        this.id = id
        this.role = role
        this.path = path
        this.reason = reason
    }
}

/** 可落盘的 Party 状态：成员可序列化标识 + 主持人/公开性/空闲/创建时刻 */
public class PartySnapshot {
    public let members: Array<PartyMemberSnapshot>
    public let hostId: String
    public let isPublic: Bool
    public let idle: Bool
    public let idleSinceMillis: Int64
    public let createdAtMillis: Int64

    public init(members: Array<PartyMemberSnapshot>, hostId: String, isPublic: Bool, idle: Bool,
        idleSinceMillis: Int64, createdAtMillis: Int64) {
        this.members = members
        this.hostId = hostId
        this.isPublic = isPublic
        this.idle = idle
        this.idleSinceMillis = idleSinceMillis
        this.createdAtMillis = createdAtMillis
    }

    /** 序列化为 JSON（成员只存路径字符串，不含引用） */
    public func toJson(): String {
        var arr = JsonArray()
        for (m in members) {
            let o = JsonObject()
            o.put("id", JsonString(m.id))
            o.put("role", JsonString(m.role))
            o.put("path", JsonString(m.path))
            o.put("joinedAt", JsonInt(m.joinedAtMillis))
            arr = arr.add(o)
        }
        let root = JsonObject()
        root.put("members", arr)
        root.put("host", JsonString(hostId))
        root.put("public", JsonBool(isPublic))
        root.put("idle", JsonBool(idle))
        root.put("idleSince", JsonInt(idleSinceMillis))
        root.put("createdAt", JsonInt(createdAtMillis))
        root.toString()
    }

    /** 从 JSON 还原；格式不符返回 None（不抛给调用方，便于"坏快照回退为空 Party"） */
    public static func fromJson(text: String): Option<PartySnapshot> {
        try {
            let root = JsonValue.fromStr(text).asObject()
            let members = ArrayList<PartyMemberSnapshot>()
            match (root.get("members")) {
                case Some(v) =>
                    match (v) {
                        case a: JsonArray =>
                            for (item in a.getItems()) {
                                match (item) {
                                    case o: JsonObject => members.add(parseMember(o))
                                    case _ => ()
                                }
                            }
                        case _ => ()
                    }
                case None => ()
            }
            Some<PartySnapshot>(PartySnapshot(members.toArray(), strOf(root, "host"), boolOf(root, "public"),
                boolOf(root, "idle"), intOf(root, "idleSince"), intOf(root, "createdAt")))
        } catch (e: Exception) {
            None<PartySnapshot>
        }
    }

    private static func parseMember(o: JsonObject): PartyMemberSnapshot {
        PartyMemberSnapshot(strOf(o, "id"), strOf(o, "role"), strOf(o, "path"), intOf(o, "joinedAt"))
    }
}

func strOf(o: JsonObject, key: String): String {
    match (o.get(key)) {
        case Some(v: JsonString) => v.getValue()
        case _ => ""
    }
}

func intOf(o: JsonObject, key: String): Int64 {
    match (o.get(key)) {
        case Some(v: JsonInt) => v.getValue()
        case _ => 0
    }
}

func boolOf(o: JsonObject, key: String): Bool {
    match (o.get(key)) {
        case Some(v: JsonBool) => v.getValue()
        case _ => false
    }
}

/**
 * 成员路径 → ActorRef。本地成员按本地路径找；远程成员由实现构造 `RemoteActorRef`。
 * 解析失败返回 None，恢复逻辑据此把成员标记为断开。
 */
public interface PartyMemberResolver {
    func resolve(path: String): Option<ActorRef>
}
