/*
 * P1-27：MCP 超时携带取消令牌
 *
 * 此前超时只让 Promise 失败，底层工具执行继续跑（无取消）。现在 McpCallContext 持有
 * AskCancellationToken，server 在超时兜底时 cancel() 它——工具可在可中断点检查
 * isCancellationRequested() 并尽快退出，避免无效负载。
 */
package cactor_tests.unit.platform.mcp

import std.sync.*
import std.time.*
import std.unittest.*
import std.unittest.testmacro.*
import stdx.encoding.json.*
import cactor_core.typed.{TypedPromise}
import cactor_platform.mcp.*

let CTX_SCHEMA = #"{"type":"object"}"#

func ctxRpcBody(id: Int64, name: String): String {
    let params = JsonObject()
    params.put("name", JsonString(name))
    params.put("arguments", JsonObject())
    let obj = JsonObject()
    obj.put("jsonrpc", JsonString("2.0"))
    obj.put("id", JsonInt(id))
    obj.put("method", JsonString("tools/call"))
    obj.put("params", params)
    obj.toString()
}

/** 只产一个工具，call 时把 ctx 记录到外部，便于断言取消 */
class CtxCaptureProvider <: McpToolProvider {
    private let ctxRef: CtxHolder

    init(ctxRef: CtxHolder) {
        this.ctxRef = ctxRef
    }

    public func list(): Array<ToolDescriptor> {
        [ToolDescriptor("slow", "慢", CTX_SCHEMA)]
    }

    public func call(name: String, argsJson: String, ctx: McpCallContext): TypedPromise<String> {
        ctxRef.set(ctx)
        // 永不完成：由 server 超时兜底
        TypedPromise<String>()
    }
}

/** 线程安全的 McpCallContext 持有者 */
public class CtxHolder {
    private let lock = Mutex()
    private var ctx: Option<McpCallContext> = None<McpCallContext>

    public func set(c: McpCallContext): Unit {
        synchronized(lock) {
            ctx = Some(c)
        }
    }

    public func get(): McpCallContext {
        match (ctx) {
            case Some(c) => c
            case None => throw IllegalStateException("ctx 尚未设置")
        }
    }
}

@Test
public class McpCancellationTest {
    /** 超时后 ctx 的取消令牌被置位，剩余预算为负 */
    @TestCase
    public func timeoutCancelsCallContextToken(): Unit {
        let holder = CtxHolder()
        let provider = CtxCaptureProvider(holder)
        let server = McpServer(defaultTimeout: Duration.millisecond * 120).mount("/mcp", provider)
        // 触发一次超时调用
        let resp = server.handleRequest("/mcp", ctxRpcBody(1, "slow"))
        // 错误码应为 internal_error
        let parsed = JsonValue.fromStr(resp.body).asObject()
        let code = parsed.get("error").getOrThrow().asObject().get("code").getOrThrow().asInt().getValue()
        @Expect(code, MCP_INTERNAL_ERROR)
        // 取消令牌已置位
        let ctx = holder.get()
        @Expect(ctx.isCancellationRequested(), true)
        @Expect(ctx.expired(), true)
    }

    /** 未超时的调用（快速完成）不会误触发取消 */
    @TestCase
    public func successfulCallIsNotCancelled(): Unit {
        let holder = CtxHolder()
        // 用一个会立即完成的 provider
        let fast = FastProvider(holder)
        let server = McpServer(defaultTimeout: Duration.second * 5).mount("/mcp", fast)
        let resp = server.handleRequest("/mcp", ctxRpcBody(2, "fast"))
        let parsed = JsonValue.fromStr(resp.body).asObject()
        @Expect(parsed.get("error").isNone(), true)
        @Expect(holder.get().isCancellationRequested(), false)
    }
}

class FastProvider <: McpToolProvider {
    private let ctxRef: CtxHolder

    init(ctxRef: CtxHolder) {
        this.ctxRef = ctxRef
    }

    public func list(): Array<ToolDescriptor> {
        [ToolDescriptor("fast", "快", CTX_SCHEMA)]
    }

    public func call(name: String, argsJson: String, ctx: McpCallContext): TypedPromise<String> {
        ctxRef.set(ctx)
        let p = TypedPromise<String>()
        p.trySuccess("done")
        p
    }
}
