/*
 * CActor Adapters - ModelPort 端口契约与参考实现（计划 20261213 §5）
 *
 * 只定义 async 契约（complete / stream / cancel）与请求/回复摘要：
 *   - 不实现模型客户端、不解析模型服务协议、不做模型路由/提示词/推理引擎/token 计费；
 *   - 请求与回复只携带摘要（promptDigest / paramsDigest / outputDigest）与必要输出文本引用，
 *     落盘台账默认只记摘要，不记完整提示或密钥；
 *   - 参考实现 MemoryModelAdapter（内存，可注入成功/失败/取消竞态）与 FileModelAdapter（文件台账），
 *     无网络访问，便于在无外部凭据环境下做契约与恢复测试。
 */
package cactor_adapters

import std.collection.*
import std.fs.*
import std.sync.*
import cactor_core.typed.{TypedPromise}
import cactor_core.typed.{AskOutcome}
import cactor_foundation.hashing.{sha256, toHex}

/** 模型请求错误（参数缺失等） */
public class ModelRequestException <: Exception {
    public init(message: String) {
        super(message)
    }
}

/** 模型请求被取消 */
public class ModelCancelledException <: Exception {
    public init(requestId: String) {
        super("模型请求 ${requestId} 已取消")
    }
}

/** 一次模型调用请求（只含摘要与必要元数据，不含密钥） */
public class ModelRequest <: ToString {
    public let requestId: String
    public let tenant: String
    public let model: String
    public let promptDigest: String
    public let paramsDigest: String
    /** 实际输入载荷（参考实现用；生产适配器不应把原文写入台账） */
    public let payload: String
    public let maxTokens: Int64
    public let deadlineAt: Int64

    public init(requestId: String, tenant: String, model: String, promptDigest: String,
        paramsDigest!: String = "", payload!: String = "", maxTokens!: Int64 = 0, deadlineAt!: Int64 = 0) {
        if (requestId.isEmpty()) {
            throw ModelRequestException("requestId 不能为空")
        }
        if (tenant.isEmpty()) {
            throw ModelRequestException("tenant 不能为空")
        }
        if (model.isEmpty()) {
            throw ModelRequestException("model 不能为空")
        }
        if (promptDigest.isEmpty()) {
            throw ModelRequestException("promptDigest 不能为空（请求中不携带提示原文）")
        }
        if (maxTokens < 0) {
            throw ModelRequestException("maxTokens 不能为负: ${maxTokens}")
        }
        this.requestId = requestId
        this.tenant = tenant
        this.model = model
        this.promptDigest = promptDigest
        this.paramsDigest = paramsDigest
        this.payload = payload
        this.maxTokens = maxTokens
        this.deadlineAt = deadlineAt
    }

    public func toString(): String {
        "ModelRequest(${requestId} ${tenant} ${model} prompt=${promptDigest})"
    }
}

/** 回复状态 */
public enum ModelReplyStatus <: ToString & Equatable<ModelReplyStatus> {
    | ModelOk
    | ModelFailed
    | ModelCancelled

    public func toString(): String {
        match (this) {
            case ModelOk => "ok"
            case ModelFailed => "failed"
            case ModelCancelled => "cancelled"
        }
    }

    public operator func ==(other: ModelReplyStatus): Bool {
        toString() == other.toString()
    }

    public operator func !=(other: ModelReplyStatus): Bool {
        !(this == other)
    }
}

/** 一次模型回复（摘要 + 状态） */
public class ModelReply <: ToString {
    public let requestId: String
    public let status: ModelReplyStatus
    public let outputDigest: String
    public let outputText: String
    public let tokensUsed: Int64

    public init(requestId: String, status: ModelReplyStatus, outputDigest: String,
        outputText!: String = "", tokensUsed!: Int64 = 0) {
        this.requestId = requestId
        this.status = status
        this.outputDigest = outputDigest
        this.outputText = outputText
        this.tokensUsed = tokensUsed
    }

    public func toString(): String {
        "ModelReply(${requestId} ${status.toString()} digest=${outputDigest} tokens=${tokensUsed})"
    }
}

/** 流式片段 */
public enum ModelChunk <: ToString {
    | ModelDelta(String)
    | ModelDone(String)
    | ModelError(String)
    | ModelCancelledChunk

    public func toString(): String {
        match (this) {
            case ModelDelta(t) => "delta(${t})"
            case ModelDone(d) => "done(${d})"
            case ModelError(r) => "error(${r})"
            case ModelCancelledChunk => "cancelled"
        }
    }
}

/**
 * 模型端口契约（异步：返回 TypedPromise，调用方不得在 Actor 处理方法里阻塞 get）。
 * 取消只影响本次请求的 Promise；是否真正中止推理由具体适配器负责。
 */
public interface ModelPort {
    func complete(request: ModelRequest): TypedPromise<ModelReply>
    func stream(request: ModelRequest): TypedPromise<Array<ModelChunk>>
    /** 取消一个尚在进行的请求；不存在或已完成返回 false */
    func cancel(requestId: String): Bool
}

/** 参考实现的确定性结果摘要：只依赖请求摘要与模型名，不访问网络 */
func modelOutputDigest(request: ModelRequest): String {
    toHex(sha256("${request.model}|${request.promptDigest}|${request.paramsDigest}".toArray()))
}

/** 参考实现的确定性输出文本（仅用于本地演示与测试） */
func modelReferenceOutput(request: ModelRequest): String {
    "model=${request.model} output=${modelOutputDigest(request)}"
}

/** 内存参考实现：默认立即完成；可切到手动模式制造取消竞态 */
public class MemoryModelAdapter <: ModelPort {
    private let lock = Mutex()
    private let manual: Bool
    private let autoFailWith: Option<String>
    private let pendingComplete = HashMap<String, TypedPromise<ModelReply>>()
    private let pendingStream = HashMap<String, TypedPromise<Array<ModelChunk>>>()
    private let historyLog = ArrayList<ModelLedgerEntry>()

    /** @param manual true 时 complete/stream 返回未完成 Promise，由 succeed/fail/cancel 结束 */
    public init(manual!: Bool = false, autoFailWith!: Option<String> = None<String>) {
        this.manual = manual
        this.autoFailWith = autoFailWith
    }

    public func complete(request: ModelRequest): TypedPromise<ModelReply> {
        let p = TypedPromise<ModelReply>()
        synchronized(lock) {
            if (autoFailWith.isSome()) {
                let reason = autoFailWith.getOrThrow()
                historyLog.add(ModelLedgerEntry(request.requestId, request.tenant, request.model,
                    request.promptDigest, request.paramsDigest, "", 0, ModelReplyStatus.ModelFailed))
                p.tryFailure(ModelRequestException(reason))
                return p
            }
            if (!manual) {
                let digest = modelOutputDigest(request)
                let tokens = if (request.maxTokens > 0) { min(request.maxTokens, 16) } else { 16 }
                historyLog.add(ModelLedgerEntry(request.requestId, request.tenant, request.model,
                    request.promptDigest, request.paramsDigest, digest, tokens, ModelReplyStatus.ModelOk))
                let _ = p.trySuccess(ModelReply(request.requestId, ModelReplyStatus.ModelOk, digest,
                    outputText: modelReferenceOutput(request), tokensUsed: tokens))
                return p
            }
            pendingComplete[request.requestId] = p
        }
        p
    }

    public func stream(request: ModelRequest): TypedPromise<Array<ModelChunk>> {
        let p = TypedPromise<Array<ModelChunk>>()
        synchronized(lock) {
            if (autoFailWith.isSome()) {
                let reason = autoFailWith.getOrThrow()
                p.tryFailure(ModelRequestException(reason))
                return p
            }
            if (!manual) {
                let digest = modelOutputDigest(request)
                let text = modelReferenceOutput(request)
                historyLog.add(ModelLedgerEntry(request.requestId, request.tenant, request.model,
                    request.promptDigest, request.paramsDigest, digest, 16, ModelReplyStatus.ModelOk))
                let _ = p.trySuccess([ModelChunk.ModelDelta(text), ModelChunk.ModelDone(digest)])
                return p
            }
            pendingStream[request.requestId] = p
        }
        p
    }

    public func cancel(requestId: String): Bool {
        synchronized(lock) {
            let c = pendingComplete.remove(requestId)
            let s = pendingStream.remove(requestId)
            if (c.isSome()) {
                let p = c.getOrThrow()
                let _ = p.tryFailure(ModelCancelledException(requestId))
            }
            if (s.isSome()) {
                let p = s.getOrThrow()
                let _ = p.tryFailure(ModelCancelledException(requestId))
            }
            c.isSome() || s.isSome()
        }
    }

    /** 手动模式：完成一个挂起的 complete 请求 */
    public func succeed(requestId: String, outputText: String, tokensUsed!: Int64 = 16): Bool {
        synchronized(lock) {
            let p = match (pendingComplete.remove(requestId)) {
                case Some(p) => p
                case None => return false
            }
            let digest = toHex(sha256(outputText.toArray()))
            historyLog.add(ModelLedgerEntry(requestId, "", "", "", "", digest, tokensUsed,
                ModelReplyStatus.ModelOk))
            let _ = p.trySuccess(ModelReply(requestId, ModelReplyStatus.ModelOk, digest,
                outputText: outputText, tokensUsed: tokensUsed))
            true
        }
    }

    /** 手动模式：让一个挂起的请求失败 */
    public func fail(requestId: String, reason: String): Bool {
        synchronized(lock) {
            let c = pendingComplete.remove(requestId)
            let s = pendingStream.remove(requestId)
            if (c.isSome()) {
                let _ = c.getOrThrow().tryFailure(ModelRequestException(reason))
            }
            if (s.isSome()) {
                let _ = s.getOrThrow().tryFailure(ModelRequestException(reason))
            }
            c.isSome() || s.isSome()
        }
    }

    public func history(): Array<ModelLedgerEntry> {
        synchronized(lock) { historyLog.toArray() }
    }
}

/** 台账条目（只含摘要与状态，不含提示/输出原文） */
public class ModelLedgerEntry <: ToString {
    public let requestId: String
    public let tenant: String
    public let model: String
    public let promptDigest: String
    public let paramsDigest: String
    public let outputDigest: String
    public let tokensUsed: Int64
    public let status: ModelReplyStatus

    public init(requestId: String, tenant: String, model: String, promptDigest: String, paramsDigest: String,
        outputDigest: String, tokensUsed: Int64, status: ModelReplyStatus) {
        this.requestId = requestId
        this.tenant = tenant
        this.model = model
        this.promptDigest = promptDigest
        this.paramsDigest = paramsDigest
        this.outputDigest = outputDigest
        this.tokensUsed = tokensUsed
        this.status = status
    }

    func toJson(): String {
        JsonNode.JObj([
            ("requestId", JsonNode.JStr(requestId)),
            ("tenant", JsonNode.JStr(tenant)),
            ("model", JsonNode.JStr(model)),
            ("promptDigest", JsonNode.JStr(promptDigest)),
            ("paramsDigest", JsonNode.JStr(paramsDigest)),
            ("outputDigest", JsonNode.JStr(outputDigest)),
            ("tokensUsed", JsonNode.JInt(tokensUsed)),
            ("status", JsonNode.JStr(status.toString()))
        ]).encode()
    }

    static func fromJson(node: JsonNode): ModelLedgerEntry {
        func needStr(key: String): String {
            match (node.get(key).getOrThrow().asString()) {
                case Some(s) => s
                case None => throw JsonFormatException("模型台账字段 ${key} 不是字符串")
            }
        }
        let tokens = match (node.get("tokensUsed").getOrThrow().asInt()) {
            case Some(n) => n
            case None => throw JsonFormatException("模型台账字段 tokensUsed 不是整数")
        }
        let status = match (needStr("status")) {
            case "ok" => ModelReplyStatus.ModelOk
            case "failed" => ModelReplyStatus.ModelFailed
            case "cancelled" => ModelReplyStatus.ModelCancelled
            case _ => throw JsonFormatException("模型台账状态非法")
        }
        ModelLedgerEntry(needStr("requestId"), needStr("tenant"), needStr("model"),
            needStr("promptDigest"), needStr("paramsDigest"), needStr("outputDigest"), tokens, status)
    }

    public func toString(): String {
        "ModelLedgerEntry(${requestId} ${tenant} ${model} ${status.toString()} ${outputDigest})"
    }
}

/**
 * 文件参考实现：每次调用把**摘要台账**追加到 `<base>/model-ledger.jsonl`，
 * 重启后可读回（不含输出原文与提示原文）。调用本身同步完成，可 `cancel` 返回 false。
 */
public class FileModelAdapter <: ModelPort {
    private let base: String
    private let lock = Mutex()

    public init(basePath: String) {
        this.base = basePath
        if (!exists(basePath)) {
            Directory.create(basePath, recursive: true)
        }
    }

    private func ledgerPath(): String {
        "${base}/model-ledger.jsonl"
    }

    private func appendEntry(entry: ModelLedgerEntry): Unit {
        let f = File(ledgerPath(), OpenMode.Append)
        try {
            f.write("${entry.toJson()}\n".toArray())
        } finally {
            f.close()
        }
    }

    public func complete(request: ModelRequest): TypedPromise<ModelReply> {
        let p = TypedPromise<ModelReply>()
        synchronized(lock) {
            let digest = modelOutputDigest(request)
            let tokens = if (request.maxTokens > 0) { min(request.maxTokens, 16) } else { 16 }
            appendEntry(ModelLedgerEntry(request.requestId, request.tenant, request.model,
                request.promptDigest, request.paramsDigest, digest, tokens, ModelReplyStatus.ModelOk))
            let _ = p.trySuccess(ModelReply(request.requestId, ModelReplyStatus.ModelOk, digest,
                outputText: modelReferenceOutput(request), tokensUsed: tokens))
        }
        p
    }

    public func stream(request: ModelRequest): TypedPromise<Array<ModelChunk>> {
        let p = TypedPromise<Array<ModelChunk>>()
        synchronized(lock) {
            let digest = modelOutputDigest(request)
            appendEntry(ModelLedgerEntry(request.requestId, request.tenant, request.model,
                request.promptDigest, request.paramsDigest, digest, 16, ModelReplyStatus.ModelOk))
            let _ = p.trySuccess([ModelChunk.ModelDelta(modelReferenceOutput(request)),
                ModelChunk.ModelDone(digest)])
        }
        p
    }

    public func cancel(requestId: String): Bool {
        false
    }

    /** 读回台账（严格解析，损坏行抛 JsonFormatException） */
    public func ledger(): Array<ModelLedgerEntry> {
        synchronized(lock) {
            let out = ArrayList<ModelLedgerEntry>()
            let path = ledgerPath()
            if (!exists(path)) {
                return out.toArray()
            }
            let text = String.fromUtf8(File.readFrom(path))
            for (line in text.split("\n")) {
                if (line.isEmpty()) {
                    continue
                }
                out.add(ModelLedgerEntry.fromJson(JsonNode.parse(line)))
            }
            out.toArray()
        }
    }
}
