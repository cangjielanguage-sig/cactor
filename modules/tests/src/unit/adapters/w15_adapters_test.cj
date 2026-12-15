/*
 * CActor - W15 端口与互操作测试（计划 docs/plan/20261213.md §5）
 *
 * 覆盖：
 *   1. ModelPort 契约：Memory/File 参考实现的 complete/stream/cancel 与取消竞态、台账只含摘要；
 *   2. MCP client：本地 platform MCP server stub 的 initialize / tools/list / tools/call；
 *      未授权工具拒绝且不发送；上游令牌不转发；业务错误 isError；协议错误与参数错误分类；
 *   3. A2A 薄映射：Card/Task/Message/Artifact 渲染与严格解析、RunSpec/RunSnapshot/游标/取消映射；
 *   4. 租户流作用域：命名空间隔离、跨租户拒绝、非法名称拒绝、游标分页与断线续读。
 */
package cactor_tests.unit.adapters

import std.collection.*
import std.fs.*
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import cactor_adapters.*
import cactor_agent.*
import cactor_core.typed.{TypedPromise, AskOutcome}
import cactor_persistence.{MemoryDurableStateStore}
import cactor_platform.durable.{DurableStreamRegistry}
import cactor_platform.mcp.{McpServer, McpToolProvider, ToolDescriptor, McpCallContext, McpToolBusinessException,
    MCP_INVALID_PARAMS, MCP_METHOD_NOT_FOUND}

func adapterTempDir(prefix: String): String {
    let base = "/tmp/cactor-w15-${prefix}-${DateTime.now().toUnixTimeStamp().toMilliseconds()}-${prefix.hashCode()}"
    Directory.create(base, recursive: true)
    base
}

/** 本地 MCP stub provider（无网络） */
class StubMcpProvider <: McpToolProvider {
    public func list(): Array<ToolDescriptor> {
        [
            ToolDescriptor("echo", "回显", "{\"type\":\"object\",\"properties\":{\"text\":{\"type\":\"string\"}}}"),
            ToolDescriptor("secret", "敏感操作", "{\"type\":\"object\"}")
        ]
    }

    public func call(name: String, argsJson: String, ctx: McpCallContext): TypedPromise<String> {
        let p = TypedPromise<String>()
        if (name == "echo") {
            let _ = p.trySuccess("echo-ok:${argsJson}")
        } else if (name == "fail") {
            let _ = p.tryFailure(McpToolBusinessException("业务失败"))
        } else {
            let _ = p.trySuccess("done")
        }
        p
    }
}

@Test
public class ModelPortTest {
    @TestCase
    public func memoryAdapterCompletesStreamsAndValidatesRequest(): Unit {
        let adapter = MemoryModelAdapter()
        let req = ModelRequest("m1", "tenant-a", "demo-model", "prompt-digest-1", paramsDigest: "p1",
            payload: "提示原文不应进入台账", maxTokens: 32)
        let reply = adapter.complete(req).get(Duration.second)
        @Expect(reply.status, ModelReplyStatus.ModelOk)
        @Expect(reply.tokensUsed, 16)
        @Expect(reply.outputDigest.isEmpty(), false)
        @Expect(reply.outputText.contains("demo-model"), true)
        // 相同请求摘要 → 确定性输出摘要
        let reply2 = adapter.complete(req).get(Duration.second)
        @Expect(reply2.outputDigest, reply.outputDigest)
        let chunks = adapter.stream(req).get(Duration.second)
        @Expect(chunks.size, 2)
        match (chunks[1]) {
            case ModelChunk.ModelDone(d) => @Expect(d, reply.outputDigest)
            case _ => @Fail("流应以 ModelDone 结束")
        }
        @Expect(adapter.history().size, 3)
        @Expect(adapter.history()[0].promptDigest, "prompt-digest-1")
        // 请求校验：空 requestId / 空 promptDigest / tenant 空
        func expectBad(build: () -> Unit): Unit {
            var rejected = false
            try {
                build()
            } catch (e: ModelRequestException) {
                rejected = true
            }
            @Expect(rejected, true)
        }
        expectBad({ => let _ = ModelRequest("", "t", "m", "d") })
        expectBad({ => let _ = ModelRequest("r", "t", "m", "") })
        expectBad({ => let _ = ModelRequest("r", "", "m", "d") })
        expectBad({ => let _ = ModelRequest("r", "t", "m", "d", maxTokens: -1) })
    }

    @TestCase
    public func cancelRaceAndAutoFailure(): Unit {
        let adapter = MemoryModelAdapter(manual: true)
        let req = ModelRequest("m-cancel", "tenant-a", "m", "digest-a")
        let fut = adapter.complete(req)
        @Expect(fut.isCompleted(), false)
        // 取消未完成的请求：Promise 以 ModelCancelledException 失败
        @Expect(adapter.cancel("m-cancel"), true)
        @Expect(fut.isCompleted(), true)
        var cancelled = false
        try {
            let _ = fut.get(Duration.second)
        } catch (e: ModelCancelledException) {
            cancelled = true
        }
        @Expect(cancelled, true)
        // 取消后迟到成功不再影响结果
        @Expect(adapter.succeed("m-cancel", "late"), false)
        // 重复取消返回 false
        @Expect(adapter.cancel("m-cancel"), false)
        // 手动成功路径
        let req2 = ModelRequest("m-ok", "tenant-a", "m", "digest-b")
        let fut2 = adapter.complete(req2)
        @Expect(adapter.succeed("m-ok", "answer", tokensUsed: 9), true)
        let reply = fut2.get(Duration.second)
        @Expect(reply.status, ModelReplyStatus.ModelOk)
        @Expect(reply.tokensUsed, 9)
        // 自动失败适配器
        let failing = MemoryModelAdapter(autoFailWith: Some("upstream down"))
        var failed = false
        try {
            let _ = failing.complete(req).get(Duration.second)
        } catch (e: ModelRequestException) {
            failed = true
        }
        @Expect(failed, true)
        var failedStream = false
        try {
            let _ = failing.stream(req).get(Duration.second)
        } catch (e: ModelRequestException) {
            failedStream = true
        }
        @Expect(failedStream, true)
    }

    @TestCase
    public func fileAdapterPersistsDigestLedgerOnly(): Unit {
        let dir = adapterTempDir("model")
        let adapter = FileModelAdapter(dir)
        let req = ModelRequest("f1", "tenant-a", "m-file", "prompt-digest-xyz", paramsDigest: "p",
            payload: "SECRET-PROMPT-TEXT-SHOULD-NOT-BE-PERSISTED")
        let reply = adapter.complete(req).get(Duration.second)
        @Expect(reply.status, ModelReplyStatus.ModelOk)
        // 新实例读取台账
        let reread = FileModelAdapter(dir).ledger()
        @Expect(reread.size, 1)
        @Expect(reread[0].requestId, "f1")
        @Expect(reread[0].outputDigest, reply.outputDigest)
        @Expect(reread[0].status, ModelReplyStatus.ModelOk)
        // 台账文件只含摘要，不含提示/载荷原文
        let raw = String.fromUtf8(File.readFrom("${dir}/model-ledger.jsonl"))
        @Expect(raw.contains("prompt-digest-xyz"), true)
        @Expect(raw.contains("SECRET-PROMPT-TEXT"), false)
        @Expect(raw.contains("model="), false)
        // 流也写台账
        let _ = adapter.stream(ModelRequest("f2", "tenant-a", "m-file", "d2")).get(Duration.second)
        @Expect(FileModelAdapter(dir).ledger().size, 2)
        @Expect(adapter.cancel("f1"), false)
    }
}

@Test
public class McpClientTest {
    private func stubClient(): (McpServer, RecordingMcpTransport, McpClient) {
        let server = McpServer().mount("/mcp", StubMcpProvider())
        let recording = RecordingMcpTransport(McpServerTransport(server))
        let client = McpClient(recording, path: "/mcp", clientName: "w15-test", clientVersion: "0.1")
        (server, recording, client)
    }

    @TestCase
    public func initializeListAndCallAgainstLocalStub(): Unit {
        let (_, recording, client) = stubClient()
        let info = client.initialize()
        @Expect(info.protocolVersion, "2024-11-05")
        @Expect(info.toolsSupported, true)
        @Expect(info.serverName, "cactor-mcp")
        let tools = client.listTools()
        @Expect(tools.size, 2)
        @Expect(tools[0].name, "echo")
        @Expect(tools[1].name, "secret")
        let auth = AllowListAuthorizer(["echo"])
        let ctx = ToolCallContext("tenant-a", "user-1")
        let result = client.callTool("echo", #"{"text":"hi"}"#, auth, ctx)
        @Expect(result.isError, false)
        @Expect(result.text, #"echo-ok:{"text":"hi"}"#)
        // 记录到的请求数：initialize + notification + tools/list + tools/call = 4
        @Expect(recording.count(), 4)
    }

    @TestCase
    public func unauthorizedToolIsRejectedWithoutSendingRequest(): Unit {
        let (_, recording, client) = stubClient()
        let auth1 = AllowListAuthorizer(["echo"])
        let ctx = ToolCallContext("tenant-a", "user-1")
        // 远端列出 secret 不代表授权：白名单不含它 → 拒绝且不发送
        var forbidden = false
        try {
            let _ = client.callTool("secret", "{}", auth1, ctx)
        } catch (e: McpToolForbiddenException) {
            forbidden = true
        }
        @Expect(forbidden, true)
        @Expect(recording.count(), 0)
        // 自定义授权器拒绝同样不发送
        let denyAll = AllowListAuthorizer([])
        var forbidden2 = false
        try {
            let _ = client.callTool("echo", "{}", denyAll, ctx)
        } catch (e: McpToolForbiddenException) {
            forbidden2 = true
        }
        @Expect(forbidden2, true)
        @Expect(recording.count(), 0)
    }

    @TestCase
    public func upstreamTokenIsNeverForwardedToDownstream(): Unit {
        let (_, recording, client) = stubClient()
        let auth = AllowListAuthorizer(["echo"])
        let ctx = ToolCallContext("tenant-a", "user-1", callerToken: Some("upstream-secret-token"))
        let result = client.callTool("echo", #"{"text":"x"}"#, auth, ctx)
        @Expect(result.isError, false)
        let sent = recording.recorded()
        @Expect(sent.size, 1)
        let headers = sent[0].headers
        // 没有 Authorization 头（客户端未配置自身 localCredential）
        @Expect(headers.contains("Authorization"), false)
        @Expect(sent[0].body.contains("upstream-secret-token"), false)
        // 客户端自身配置的凭据只来自 localCredential
        let server = McpServer().mount("/mcp", StubMcpProvider())
        let recording2 = RecordingMcpTransport(McpServerTransport(server))
        let client2 = McpClient(recording2, path: "/mcp", localCredential: Some("client-own-cred"))
        let _ = client2.callTool("echo", "{}", auth, ctx)
        let sent2 = recording2.recorded()
        @Expect(sent2.size, 1)
        @Expect(sent2[0].headers.get("Authorization").getOrThrow(), "Bearer client-own-cred")
        @Expect(sent2[0].headers.get("Authorization").getOrThrow().contains("upstream-secret-token"), false)
    }

    @TestCase
    public func errorClassificationAndArgumentValidation(): Unit {
        let (_, recording, client) = stubClient()
        let allowEcho = AllowListAuthorizer(["echo", "fail"])
        let ctx = ToolCallContext("tenant-a", "user-1")
        // 未授权先拒绝；授权后，server 对未知工具返回 -32602
        let allowUnknown = AllowListAuthorizer(["ghost"])
        var rpcFailed = false
        var rpcCode: Int64 = 0
        try {
            let _ = client.callTool("ghost", "{}", allowUnknown, ctx)
        } catch (e: McpRpcException) {
            rpcFailed = true
            rpcCode = e.code
        }
        @Expect(rpcFailed, true)
        @Expect(rpcCode, MCP_INVALID_PARAMS)
        // 参数不是 JSON 对象：客户端本地拒绝，不发送
        let before = recording.count()
        var badArg = false
        try {
            let _ = client.callTool("echo", "[1,2]", allowEcho, ctx)
        } catch (e: McpToolArgumentException) {
            badArg = true
        }
        @Expect(badArg, true)
        var badJson = false
        try {
            let _ = client.callTool("echo", "{not json", allowEcho, ctx)
        } catch (e: McpToolArgumentException) {
            badJson = true
        }
        @Expect(badJson, true)
        @Expect(recording.count(), before)
        // 空工具名拒绝
        var emptyName = false
        try {
            let _ = client.callTool("", "{}", allowEcho, ctx)
        } catch (e: McpToolArgumentException) {
            emptyName = true
        }
        @Expect(emptyName, true)
        // 未知 JSON-RPC 方法走默认 client 不暴露；直接验证 server 对坏路径/坏 method 的错误分类
        let server = McpServer().mount("/mcp", StubMcpProvider())
        let resp = server.handleRequest("/mcp", "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"nope\"}")
        @Expect(resp.status, 200)
        @Expect(resp.body.contains("-32601"), true)
        let resp2 = server.handleRequest("/missing", "{}")
        @Expect(Int64(resp2.status), 404)
        // 传输层非 200：自定义传输返回 500
        let failingClient = McpClient(FixedTransport(500, "boom"), path: "/mcp")
        var transportFailed = false
        try {
            let _ = failingClient.listTools()
        } catch (e: McpTransportException) {
            transportFailed = true
        }
        @Expect(transportFailed, true)
        // 响应不是合法 JSON
        let badClient = McpClient(FixedTransport(200, "not-json"), path: "/mcp")
        var protocolFailed = false
        try {
            let _ = badClient.listTools()
        } catch (e: McpProtocolException) {
            protocolFailed = true
        }
        @Expect(protocolFailed, true)
    }
}

/** 固定响应传输（错误分类用） */
class FixedTransport <: McpTransport {
    private let status: Int64
    private let body: String

    init(status: Int64, body: String) {
        this.status = status
        this.body = body
    }

    public func send(path: String, request: McpWireRequest): McpWireResponse {
        McpWireResponse(status, body)
    }
}

@Test
public class A2ABridgeTest {
    @TestCase
    public func taskRoundTripCardAndStrictParsing(): Unit {
        let bridge = A2ABridge()
        let card = bridge.card("agent-1", "Research", "研究助手", ["search", "summarize"])
        let cardNode = JsonNode.parse(card)
        @Expect(jstr(cardNode, "agentId"), "agent-1")
        match (jget(cardNode, "skills").asArray()) {
            case Some(items) => @Expect(items.size, 2)
            case None => @Fail("skills 应为数组")
        }
        let task = A2ATask("task-1", "ctx-1", A2ATaskState.Working,
            [A2AMessage("user", ["hello", "中文"])],
            [A2AArtifact("art-1", "draft", "abc123", 10)])
        let rendered = bridge.renderTask(task)
        let parsed = bridge.parseTask(rendered)
        @Expect(parsed.id, "task-1")
        @Expect(parsed.contextId, "ctx-1")
        @Expect(parsed.state, A2ATaskState.Working)
        @Expect(parsed.messages.size, 1)
        @Expect(parsed.messages[0].parts.size, 2)
        @Expect(parsed.messages[0].parts[1], "中文")
        @Expect(parsed.artifacts.size, 1)
        @Expect(parsed.artifacts[0].digest, "abc123")
        // 严格解析拒绝
        func expectBad(text: String): Unit {
            var rejected = false
            try {
                let _ = bridge.parseTask(text)
            } catch (e: A2AProtocolException) {
                rejected = true
            } catch (e: JsonFormatException) {
                rejected = true
            }
            @Expect(rejected, true)
        }
        expectBad("{not json")
        expectBad("{\"id\":\"t\",\"contextId\":\"c\",\"status\":{\"state\":\"unknown-state\"}}")
        expectBad("{\"id\":\"t\",\"status\":{\"state\":\"working\"}}")
        expectBad("{\"id\":\"t\",\"contextId\":\"c\",\"status\":{\"state\":\"working\"},\"messages\":[{\"role\":\"u\",\"parts\":[{\"kind\":\"file\"}]}]}")
        expectBad("{\"id\":\"t\",\"contextId\":\"c\",\"status\":{\"state\":\"working\"},\"artifacts\":\"bad\"}")
        // 输入摘要确定性
        @Expect(bridge.inputDigest(task), bridge.inputDigest(parsed))
        @Expect(bridge.inputDigest(task).size, 64)
    }

    @TestCase
    public func mapsRunSpecSnapshotCursorAndCancel(): Unit {
        let bridge = A2ABridge()
        let task = A2ATask("task-42", "ctx-9", A2ATaskState.Submitted, [A2AMessage("user", ["go"])], [])
        let spec = bridge.toRunSpec(task, "tenant-a", 2, totalBudget: 100, deadlineAt: 9_000)
        @Expect(spec.clientRequestId, "task-42")
        @Expect(spec.traceId, "ctx-9")
        @Expect(spec.tenant, "tenant-a")
        @Expect(spec.workflowVersion, 2)
        @Expect(spec.totalBudget, 100)
        // 用纯归约构造运行快照验证每个状态映射
        var snap = RunReducer.reduce(None<RunSnapshot>,
            RunCreated("run-1", "tenant-a", "task-42", "in", 2, "", "ctx-9", 100, 9_000))
        @Expect(bridge.statusOf(snap), A2ATaskState.Submitted)
        @Expect(bridge.streamCursor(snap), 1)
        snap = RunReducer.reduce(Some(snap), RunAdmitted)
        @Expect(bridge.statusOf(snap), A2ATaskState.Working)
        snap = RunReducer.reduce(Some(snap), RunStarted)
        @Expect(bridge.statusOf(snap), A2ATaskState.Working)
        snap = RunReducer.reduce(Some(snap), StepStarted("s1", 1, "in", 1, 10, 0))
        snap = RunReducer.reduce(Some(snap),
            ApprovalRequested("ap", "s1", "scope", "user", "params", 1, 999))
        @Expect(bridge.statusOf(snap), A2ATaskState.InputRequired)
        snap = RunReducer.reduce(Some(snap), ApprovalGranted("ap", "rev", "params"))
        snap = RunReducer.reduce(Some(snap), RunCompleted("result-digest-1"))
        @Expect(bridge.statusOf(snap), A2ATaskState.Completed)
        let updated = bridge.fromSnapshot(task, snap)
        @Expect(updated.state, A2ATaskState.Completed)
        @Expect(updated.artifacts.size, 1)
        @Expect(updated.artifacts[0].artifactId, "run-run-1")
        @Expect(updated.artifacts[0].digest, "result-digest-1")
        // 再次映射不重复添加同一 artifact
        let updated2 = bridge.fromSnapshot(updated, snap)
        @Expect(updated2.artifacts.size, 1)
        @Expect(bridge.streamCursor(snap), snap.revision)
        // 取消请求映射
        match (bridge.cancelCommand("task-42", "user cancel")) {
            case RunCommand.Cancel(reason) => @Expect(reason, "user cancel")
            case _ => @Fail("应映射为 Cancel")
        }
        match (bridge.cancelCommand("task-42", "")) {
            case RunCommand.Cancel(reason) => @Expect(reason, "a2a cancel")
            case _ => @Fail("空原因应有默认值")
        }
        // 失败/取消状态映射（另起一条快照：终态不可复活）
        var failedBase = RunReducer.reduce(None<RunSnapshot>,
            RunCreated("run-2", "tenant-a", "task-43", "in", 2, "", "ctx-9", 100, 9_000))
        failedBase = RunReducer.reduce(Some(failedBase), RunAdmitted)
        failedBase = RunReducer.reduce(Some(failedBase), RunStarted)
        let failed = RunReducer.reduce(Some(failedBase), RunFailed("boom"))
        @Expect(bridge.statusOf(failed), A2ATaskState.Failed)
        var cancelBase = RunReducer.reduce(Some(failedBase), CancelRequested("stop"))
        let cancelled = RunReducer.reduce(Some(cancelBase), RunCancelled("stop"))
        @Expect(bridge.statusOf(cancelled), A2ATaskState.Canceled)
        // 状态解析
        @Expect(A2ATaskState.parse("input-required"), Some(A2ATaskState.InputRequired))
        @Expect(A2ATaskState.parse("bogus").isNone(), true)
    }
}

@Test
public class TenantStreamScopeTest {
    @TestCase
    public func isolatesTenantsAndRejectsEscapes(): Unit {
        let registry = DurableStreamRegistry(MemoryDurableStateStore())
        let a = TenantStreamScope(registry, "tenant-a")
        let b = TenantStreamScope(registry, "tenant-b")
        @Expect(a.pathOf("chat/room-1"), "tenant/tenant-a/chat/room-1")
        @Expect(a.append("chat/room-1", "a-1"), 1)
        @Expect(a.append("chat/room-1", "a-2"), 2)
        @Expect(b.exists("chat/room-1"), false)
        @Expect(b.append("chat/room-1", "b-1"), 1)
        let pageA = a.readPage("chat/room-1", 1, maxRows: 10)
        @Expect(pageA.records.size, 2)
        @Expect(pageA.records[0].payload, "a-1")
        let pageB = b.readPage("chat/room-1", 1, maxRows: 10)
        @Expect(pageB.records.size, 1)
        @Expect(pageB.records[0].payload, "b-1")
        // 跨租户路径读取被拒
        var crossRead = false
        try {
            let _ = a.readByPath("tenant/tenant-b/chat/room-1", 1)
        } catch (e: TenantIsolationException) {
            crossRead = true
        }
        @Expect(crossRead, true)
        // 自己的路径可读
        let own = a.readByPath("tenant/tenant-a/chat/room-1", 1)
        @Expect(own.records.size, 2)
        // 非法 tenant / 流名拒绝
        func rejectTenant(tenant: String): Unit {
            var rejected = false
            try {
                let _ = TenantStreamScope(registry, tenant)
            } catch (e: TenantIsolationException) {
                rejected = true
            }
            @Expect(rejected, true)
        }
        rejectTenant("")
        rejectTenant("a/b")
        rejectTenant("..")
        rejectTenant("a b")
        func rejectName(name: String): Unit {
            var rejected = false
            try {
                let _ = a.pathOf(name)
            } catch (e: TenantIsolationException) {
                rejected = true
            }
            @Expect(rejected, true)
        }
        rejectName("")
        rejectName("/abs")
        rejectName("x/")
        rejectName("x//y")
        rejectName("../tenant-b/x")
        rejectName("a/./b")
        rejectName("a b")
        // 删除只影响本租户
        a.delete("chat/room-1")
        @Expect(a.exists("chat/room-1"), false)
        @Expect(b.exists("chat/room-1"), true)
    }

    @TestCase
    public func cursorPaginationAndResumeAreStable(): Unit {
        let registry = DurableStreamRegistry(MemoryDurableStateStore())
        let scope = TenantStreamScope(registry, "tenant-a")
        for (i in 1..8) {
            @Expect(scope.append("results", "p-${i}"), Int64(i))
        }
        // 分页读：每页 3 条，游标连续、无重复无跳号
        let collected = ArrayList<String>()
        var cursor: Int64 = 0
        var pages: Int64 = 0
        while (true) {
            let page = scope.readPage("results", cursor, maxRows: 3)
            pages++
            for (r in page.records) {
                collected.add(r.payload)
            }
            if (page.records.size == 0) {
                break
            }
            cursor = page.nextOffset
            if (page.records.size < 3) {
                break
            }
        }
        @Expect(pages, 3) // 3 + 3 + 2
        @Expect(collected.size, 7)
        @Expect(collected[0], "p-1")
        @Expect(collected[6], "p-7")
        // 重复读同一游标返回同一批（断线重连幂等读取）
        let again1 = scope.resume("results", 1, maxRows: 3)
        let again2 = scope.resume("results", 1, maxRows: 3)
        @Expect(again1.records.size, 3)
        @Expect(again1.nextOffset, again2.nextOffset)
        @Expect(again1.records[0].payload, again2.records[0].payload)
        // 超过上限的 maxRows 被钳制到 MAX_READ_ROWS 且不报错
        let big = scope.readPage("results", 1, maxRows: 10_000)
        @Expect(big.records.size, 7)
        // 负游标 / 非正行数拒绝
        var badCursor = false
        try {
            let _ = scope.readPage("results", -1)
        } catch (e: TenantIsolationException) {
            badCursor = true
        }
        @Expect(badCursor, true)
        var badRows = false
        try {
            let _ = scope.readPage("results", 1, maxRows: 0)
        } catch (e: TenantIsolationException) {
            badRows = true
        }
        @Expect(badRows, true)
    }
}
