/*
 * CActor - W15 端口与适配器自检（计划 20261213 §5）
 *
 * 只演示端口/参考适配器（本地 stub、无网络、无模型 SDK、无外部凭据）：
 *   ModelPort 摘要台账、MCP client 授权与令牌不转发、A2A 任务映射、租户流作用域续读。
 * 通过打印「w15_ports：通过」并以 0 退出。
 */
package cactor_examples.w15_ports

import std.time.*
import cactor_adapters.*
import cactor_agent.{RunEvent, RunReducer, RunSnapshot, RunState}
import cactor_platform.durable.{DurableStreamRegistry}
import cactor_platform.mcp.{McpServer, McpToolProvider, ToolDescriptor, McpCallContext, McpToolBusinessException}
import cactor_core.typed.{TypedPromise}
import cactor_persistence.{MemoryDurableStateStore}

class DemoProvider <: McpToolProvider {
    public func list(): Array<ToolDescriptor> {
        [ToolDescriptor("echo", "回显", "{\"type\":\"object\"}")]
    }

    public func call(name: String, argsJson: String, ctx: McpCallContext): TypedPromise<String> {
        let p = TypedPromise<String>()
        let _ = p.trySuccess("echo:${argsJson}")
        p
    }
}

main(): Int64 {
    // 1) ModelPort
    let model = MemoryModelAdapter()
    let reply = model.complete(ModelRequest("demo-1", "tenant-a", "reference",
        "prompt-digest", maxTokens: 32)).get(Duration.second)
    if (reply.status != ModelReplyStatus.ModelOk || reply.outputDigest.size != 64) {
        println("w15_ports：失败（模型端口）")
        return 1
    }
    println("MODEL ${reply.toString()}")

    // 2) MCP client via local stub
    let server = McpServer(serverName: "w15-stub").mount("/mcp", DemoProvider())
    let transport = RecordingMcpTransport(McpServerTransport(server))
    let mcp = McpClient(transport, path: "/mcp", clientName: "w15-demo")
    let info = mcp.initialize()
    let tools = mcp.listTools()
    let allow = AllowListAuthorizer(["echo"])
    let ctx = ToolCallContext("tenant-a", "user-1", callerToken: Some("upstream-token-must-not-leak"))
    let result = mcp.callTool("echo", #"{"text":"hi"}"#, allow, ctx)
    var denied = false
    try {
        let _ = mcp.callTool("echo", "{}", AllowListAuthorizer([]), ctx)
    } catch (e: McpToolForbiddenException) {
        denied = true
    }
    var tokenLeaked = false
    for (req in transport.recorded()) {
        if (req.headers.get("Authorization").isSome() || req.body.contains("upstream-token-must-not-leak")) {
            tokenLeaked = true
        }
    }
    if (info.protocolVersion.isEmpty() || tools.size != 1 || result.isError ||
        result.text != #"echo:{"text":"hi"}"# || !denied || tokenLeaked) {
        println("w15_ports：失败（MCP 客户端）")
        return 1
    }
    println("MCP protocol=${info.protocolVersion} tools=${tools.size} result=${result.text} denied=${denied} tokenLeaked=${tokenLeaked}")

    // 3) A2A mapping
    let bridge = A2ABridge()
    let task = A2ATask("task-1", "ctx-1", A2ATaskState.Working,
        [A2AMessage("user", ["hello", "中文"])], [A2AArtifact("a1", "draft", "dig", 3)])
    let parsed = bridge.parseTask(bridge.renderTask(task))
    if (parsed.messages[0].parts[1] != "中文" || bridge.inputDigest(task).size != 64) {
        println("w15_ports：失败（A2A 映射）")
        return 1
    }
    var snap = RunReducer.reduce(None<RunSnapshot>,
        RunCreated("run-1", "tenant-a", "task-1", "in", 1, "", "ctx-1", 10, 9000))
    snap = RunReducer.reduce(Some(snap), RunEvent.RunAdmitted)
    snap = RunReducer.reduce(Some(snap), RunEvent.RunStarted)
    snap = RunReducer.reduce(Some(snap), RunEvent.RunCompleted("result-digest"))
    let mapped = bridge.fromSnapshot(task, snap)
    if (mapped.state != A2ATaskState.Completed || mapped.artifacts.size != 2) {
        println("w15_ports：失败（A2A 终态）")
        return 1
    }
    println("A2A task=${mapped.id} state=${mapped.state.toString()} artifacts=${mapped.artifacts.size} digest=${bridge.inputDigest(task)}")

    // 4) Tenant stream scope
    let registry = DurableStreamRegistry(MemoryDurableStateStore())
    let ta = TenantStreamScope(registry, "tenant-a")
    let tb = TenantStreamScope(registry, "tenant-b")
    for (i in 1..5) {
        let _ = ta.append("results", "a-${i}")
    }
    let _ = tb.append("results", "b-1")
    let page = ta.readPage("results", 1, maxRows: 2)
    let next = ta.resume("results", page.nextOffset, maxRows: 10)
    var crossDenied = false
    try {
        let _ = ta.readByPath("tenant/tenant-b/results", 1)
    } catch (e: TenantIsolationException) {
        crossDenied = true
    }
    if (page.records.size != 2 || next.records.size != 2 || next.records[0].payload != "a-3" || !crossDenied) {
        println("w15_ports：失败（租户流）")
        return 1
    }
    println("STREAM tenant-a=${ta.tenant()} page=${page.records.size} resume=${next.records.size} crossDenied=${crossDenied}")

    println("w15_ports：通过")
    0
}
