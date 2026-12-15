/*
 * CActor Adapters - A2A 薄映射端口（计划 20261213 §5）
 *
 * 只提供 Card / Task / Message / Artifact / stream / cancel 与 CActor Run 的**数据映射**：
 *   - Task JSON ↔ `A2ATask`；`RunSnapshot` ↔ `A2ATaskState`；
 *   - `toRunSpec` 把任务输入映射为 `RunSpec`（clientRequestId = task.id，traceId = contextId），
 *     `fromSnapshot` 把运行终态/结果摘要映射回任务与 Artifact；
 *   - `streamCursor` 给出结果流续读游标（运行修订号），`cancelCommand` 映射为运行取消命令。
 * 不实现完整 A2A 协议栈、HTTP/SSE 传输或 Agent Card 编排（这些留在 pic 或外部服务）。
 */
package cactor_adapters

import std.collection.*
import cactor_agent.{RunSnapshot, RunSpec, RunState, RunCommand}
import cactor_foundation.hashing.{sha256, toHex}

/** A2A 协议映射错误 */
public class A2AProtocolException <: Exception {
    public init(message: String) {
        super(message)
    }
}

/** A2A 任务状态（与 A2A 规范的 TaskState 命名对应，小写连字符形式为线上值） */
public enum A2ATaskState <: ToString & Equatable<A2ATaskState> {
    | Submitted
    | Working
    | InputRequired
    | Completed
    | Canceled
    | Failed

    public func toString(): String {
        match (this) {
            case Submitted => "submitted"
            case Working => "working"
            case InputRequired => "input-required"
            case Completed => "completed"
            case Canceled => "canceled"
            case Failed => "failed"
        }
    }

    public static func parse(value: String): Option<A2ATaskState> {
        match (value) {
            case "submitted" => Some(Submitted)
            case "working" => Some(Working)
            case "input-required" => Some(InputRequired)
            case "completed" => Some(Completed)
            case "canceled" => Some(Canceled)
            case "failed" => Some(Failed)
            case _ => None<A2ATaskState>
        }
    }

    public operator func ==(other: A2ATaskState): Bool {
        toString() == other.toString()
    }

    public operator func !=(other: A2ATaskState): Bool {
        !(this == other)
    }
}

/** A2A 消息（文本 part 列表） */
public class A2AMessage <: ToString {
    public let role: String
    public let parts: Array<String>

    public init(role: String, parts: Array<String>) {
        if (role.isEmpty()) {
            throw A2AProtocolException("消息 role 不能为空")
        }
        this.role = role
        this.parts = parts
    }

    public func toString(): String {
        "A2AMessage(${role} ${parts.size} parts)"
    }
}

/** A2A 制品引用（只含摘要，不含大对象正文） */
public class A2AArtifact <: ToString {
    public let artifactId: String
    public let name: String
    public let digest: String
    public let size: Int64

    public init(artifactId: String, name: String, digest: String, size: Int64) {
        if (artifactId.isEmpty()) {
            throw A2AProtocolException("artifactId 不能为空")
        }
        if (size < 0) {
            throw A2AProtocolException("artifact.size 不能为负: ${size}")
        }
        this.artifactId = artifactId
        this.name = name
        this.digest = digest
        this.size = size
    }

    public func toString(): String {
        "A2AArtifact(${artifactId} ${name} ${digest})"
    }
}

/** A2A 任务 */
public class A2ATask <: ToString {
    public let id: String
    public let contextId: String
    public let state: A2ATaskState
    public let messages: Array<A2AMessage>
    public let artifacts: Array<A2AArtifact>

    public init(id: String, contextId: String, state: A2ATaskState, messages: Array<A2AMessage>,
        artifacts: Array<A2AArtifact>) {
        if (id.isEmpty()) {
            throw A2AProtocolException("task.id 不能为空")
        }
        if (contextId.isEmpty()) {
            throw A2AProtocolException("task.contextId 不能为空")
        }
        this.id = id
        this.contextId = contextId
        this.state = state
        this.messages = messages
        this.artifacts = artifacts
    }

    public func toString(): String {
        "A2ATask(${id}@${contextId} ${state.toString()})"
    }
}

/** A2A 映射桥：纯数据映射，不发起网络请求 */
public class A2ABridge {
    public init() {}

    /** Agent Card（最小字段；不含鉴权/端点编排） */
    public func card(agentId: String, name: String, description: String, skills: Array<String>): String {
        if (agentId.isEmpty() || name.isEmpty()) {
            throw A2AProtocolException("agentId / name 不能为空")
        }
        let skillNodes = ArrayList<JsonNode>()
        for (skill in skills) {
            skillNodes.add(JsonNode.JObj([("id", JsonNode.JStr(skill))]))
        }
        JsonNode.JObj([
            ("agentId", JsonNode.JStr(agentId)),
            ("name", JsonNode.JStr(name)),
            ("description", JsonNode.JStr(description)),
            ("skills", JsonNode.JArr(skillNodes.toArray()))
        ]).encode()
    }

    /** 渲染任务为 JSON */
    public func renderTask(task: A2ATask): String {
        let messageNodes = ArrayList<JsonNode>()
        for (m in task.messages) {
            let partNodes = ArrayList<JsonNode>()
            for (text in m.parts) {
                partNodes.add(JsonNode.JObj([
                    ("kind", JsonNode.JStr("text")),
                    ("text", JsonNode.JStr(text))
                ]))
            }
            messageNodes.add(JsonNode.JObj([
                ("role", JsonNode.JStr(m.role)),
                ("parts", JsonNode.JArr(partNodes.toArray()))
            ]))
        }
        let artifactNodes = ArrayList<JsonNode>()
        for (a in task.artifacts) {
            artifactNodes.add(JsonNode.JObj([
                ("artifactId", JsonNode.JStr(a.artifactId)),
                ("name", JsonNode.JStr(a.name)),
                ("digest", JsonNode.JStr(a.digest)),
                ("size", JsonNode.JInt(a.size))
            ]))
        }
        JsonNode.JObj([
            ("id", JsonNode.JStr(task.id)),
            ("contextId", JsonNode.JStr(task.contextId)),
            ("status", JsonNode.JObj([("state", JsonNode.JStr(task.state.toString()))])),
            ("messages", JsonNode.JArr(messageNodes.toArray())),
            ("artifacts", JsonNode.JArr(artifactNodes.toArray()))
        ]).encode()
    }

    /** 严格解析任务 JSON；缺必需字段或状态未知抛 A2AProtocolException */
    public func parseTask(json: String): A2ATask {
        let node = try {
            JsonNode.parse(json)
        } catch (e: JsonFormatException) {
            throw A2AProtocolException("任务 JSON 非法: ${e.message}")
        }
        func needStr(obj: JsonNode, key: String, scope: String): String {
            match (obj.get(key)) {
                case Some(v) =>
                    match (v.asString()) {
                        case Some(s) where !s.isEmpty() => s
                        case _ => throw A2AProtocolException("${scope}.${key} 必须是非空字符串")
                    }
                case None => throw A2AProtocolException("${scope} 缺少 ${key}")
            }
        }
        let id = needStr(node, "id", "task")
        let contextId = needStr(node, "contextId", "task")
        let statusNode = match (node.get("status")) {
            case Some(v) => v
            case None => throw A2AProtocolException("task 缺少 status")
        }
        let stateText = needStr(statusNode, "state", "task.status")
        let state = match (A2ATaskState.parse(stateText)) {
            case Some(s) => s
            case None => throw A2AProtocolException("task.status.state 未知: ${stateText}")
        }
        let messages = ArrayList<A2AMessage>()
        match (node.get("messages")) {
            case Some(v) =>
                match (v.asArray()) {
                    case Some(items) =>
                        for (item in items) {
                            let role = needStr(item, "role", "message")
                            let parts = ArrayList<String>()
                            match (item.get("parts")) {
                                case Some(pv) =>
                                    match (pv.asArray()) {
                                        case Some(partsArr) =>
                                            for (p in partsArr) {
                                                match (jget(p, "kind").asString()) {
                                                    case Some("text") =>
                                                        parts.add(needStr(p, "text", "part"))
                                                    case _ =>
                                                        throw A2AProtocolException("不支持的 part.kind（只接受 text）")
                                                }
                                            }
                                        case None => throw A2AProtocolException("message.parts 必须是数组")
                                    }
                                case None => ()
                            }
                            messages.add(A2AMessage(role, parts.toArray()))
                        }
                    case None => throw A2AProtocolException("task.messages 必须是数组")
                }
            case None => ()
        }
        let artifacts = ArrayList<A2AArtifact>()
        match (node.get("artifacts")) {
            case Some(v) =>
                match (v.asArray()) {
                    case Some(items) =>
                        for (item in items) {
                            let artId = needStr(item, "artifactId", "artifact")
                            let name = jstr(item, "name")
                            let digest = jstr(item, "digest")
                            let size = match (jget(item, "size").asInt()) {
                                case Some(n) => n
                                case None => 0
                            }
                            artifacts.add(A2AArtifact(artId, name, digest, size))
                        }
                    case None => throw A2AProtocolException("task.artifacts 必须是数组")
                }
            case None => ()
        }
        A2ATask(id, contextId, state, messages.toArray(), artifacts.toArray())
    }

    /** 任务输入摘要（消息角色/文本与制品摘要） */
    public func inputDigest(task: A2ATask): String {
        let sb = StringBuilder()
        sb.append("a2a|${task.id}|${task.contextId}\n")
        for (m in task.messages) {
            sb.append("m|${m.role}|")
            for (p in m.parts) {
                sb.append("${p.size}:${p}|")
            }
            sb.append("\n")
        }
        for (a in task.artifacts) {
            sb.append("a|${a.artifactId}|${a.digest}|${a.size}\n")
        }
        toHex(sha256(sb.toString().toArray()))
    }

    /** 任务 → 运行规格（clientRequestId = task.id，traceId = contextId） */
    public func toRunSpec(task: A2ATask, tenant: String, workflowVersion: Int64,
        totalBudget!: Int64 = 0, deadlineAt!: Int64 = 0): RunSpec {
        RunSpec(tenant, task.id, workflowVersion, traceId: task.contextId, totalBudget: totalBudget,
            deadlineAt: deadlineAt)
    }

    /** Runnable 状态 → A2A 任务状态 */
    public func statusOf(snapshot: RunSnapshot): A2ATaskState {
        match (snapshot.state) {
            case RunState.Created => A2ATaskState.Submitted
            case RunState.WaitingApproval => A2ATaskState.InputRequired
            case RunState.Completed => A2ATaskState.Completed
            case RunState.Cancelled => A2ATaskState.Canceled
            case RunState.Failed => A2ATaskState.Failed
            case _ => A2ATaskState.Working
        }
    }

    /**
     * 运行快照 → 任务视图。终态为 Completed 且带结果摘要时追加一个结果 Artifact；
     * 其它状态只更新 state，不改动调用方已有消息与制品。
     */
    public func fromSnapshot(task: A2ATask, snapshot: RunSnapshot): A2ATask {
        let state = statusOf(snapshot)
        let artifacts = ArrayList<A2AArtifact>()
        for (a in task.artifacts) {
            artifacts.add(a)
        }
        if (state == A2ATaskState.Completed && !snapshot.terminalDigest.isEmpty()) {
            let id = "run-${snapshot.runId}"
            var exists = false
            for (a in artifacts) {
                if (a.artifactId == id) {
                    exists = true
                }
            }
            if (!exists) {
                artifacts.add(A2AArtifact(id, "result", snapshot.terminalDigest, 0))
            }
        }
        A2ATask(task.id, task.contextId, state, task.messages, artifacts.toArray())
    }

    /** 结果流续读游标：运行修订号（与 DurableStream offset 同一正整数口径） */
    public func streamCursor(snapshot: RunSnapshot): Int64 {
        snapshot.revision
    }

    /** 取消映射：A2A cancel 请求 → 运行取消命令 */
    public func cancelCommand(taskId: String, reason: String): RunCommand {
        if (taskId.isEmpty()) {
            throw A2AProtocolException("取消请求缺少 taskId")
        }
        RunCommand.Cancel(if (reason.isEmpty()) { "a2a cancel" } else { reason })
    }
}
