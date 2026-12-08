/*
 * CActor Platform.Auth - Scoped JWT（按 actor 授权的令牌，P6 / G1）
 *
 * 远程层解决的是"节点之间能不能连"（secureCookie HMAC 握手、TLS 双向认证）；
 * 这里解决"客户端能碰哪个 actor"：令牌载荷含 `{ subject, actorPath, scopes, exp }`，
 * 只能访问 actorPath（含子路径）且操作在 scopes 内。
 *
 * 不引入新密码学：签名复用 foundation 的 HMAC-SHA256，密钥可用远程的 `secureCookie`，
 * 校验用常数时间比较。格式是紧凑的自定义 HMAC 令牌（不是 RFC 7519 的 alg/kid 头）：
 *   `scim-v1|hex(subject)|hex(actorPath)|hex(scopes)|expiresAtMillis|hex(hmac)`
 * scopes 用逗号分隔（`call,read,write`，`*` 表示全部）。
 *
 * 接入点：Edge 握手（主入口，`EdgeRouter` 可选开启）；其他入口按需调用 `AuthGate`，
 * 默认不开启时既有远程/集群行为不变。
 */
package cactor_platform.auth

import std.collection.*
import std.convert.*
import std.sync.*
import std.time.*
import cactor_foundation.hashing.{constantTimeEquals, fromHex, hmacSha256, toHex}

/** 访问操作；令牌 scopes 里的名字分别是 call / read / write */
public enum AccessOp {
    | Call
    | Read
    | Write
}

public func accessOpName(op: AccessOp): String {
    match (op) {
        case Call => "call"
        case Read => "read"
        case Write => "write"
    }
}

func authNowMillis(): Int64 {
    DateTime.now().toUnixTimeStamp().toMilliseconds()
}

/** 令牌允许的公共场所（令牌一旦签发不可修改） */
public class ScopedToken {
    public let subject: String
    public let actorPath: String
    public let scopes: Array<String>
    public let expiresAtMillis: Int64
    /**
     * 租户维度（P1-26）：空串表示未绑定租户（旧 v1 令牌）。
     * 配了租户的 `AuthGate` 只接受同一租户的令牌，让多租户隔离不再只靠 actorPath 前缀。
     */
    public let tenantId: String
    /**
     * 令牌标识：校验通过后填入签名（hex）。用于可选撤销（`TokenRevocation`），
     * 手工构造的令牌为空字符串。
     */
    public let tokenId: String

    public init(subject: String, actorPath: String, scopes: Array<String>, expiresAtMillis: Int64,
        tokenId!: String = "", tenantId!: String = "") {
        this.subject = subject
        this.actorPath = actorPath
        this.scopes = scopes
        this.expiresAtMillis = expiresAtMillis
        this.tokenId = tokenId
        this.tenantId = tenantId
    }

    /** 是否属于指定租户；`expected` 为空表示不做租户约束（接受任意令牌） */
    public func inTenant(expected: String): Bool {
        expected.isEmpty() || tenantId == expected
    }

    /** 是否允许该操作；`*` 表示全部 */
    public func allows(op: AccessOp): Bool {
        let name = accessOpName(op)
        for (s in scopes) {
            if (s == "*" || s == name) {
                return true
            }
        }
        false
    }

    /** 路径覆盖：精确匹配或位于该路径之下（带边界，`/user/a` 不覆盖 `/user/ab`） */
    public func covers(targetPath: String): Bool {
        if (targetPath == actorPath) {
            return true
        }
        targetPath.startsWith(actorPath + "/")
    }

    /**
     * 是否过期。`toleranceMillis` 是允许的时钟偏差（默认 0 = 现状，严格 now > expires 才过期）；
     * 分布式部署下各节点时钟可能略快于签发方，配一个小的容差可避免"刚签发就被判过期"。
     */
    public func expired(nowMillis: Int64, toleranceMillis!: Int64 = 0): Bool {
        nowMillis > expiresAtMillis + toleranceMillis
    }
}

/**
 * 可选的令牌撤销检查（默认不启用）。
 *
 * 本实现按令牌标识（签名 hex）撤销：令牌自包含，服务端无需存储全部令牌，
 * 只保存被主动撤销的少量 id 即可。启用时 `AuthGate` 在校验通过后再查一次。
 */
public interface TokenRevocation {
    func revoke(tokenId: String): Unit
    func isRevoked(tokenId: String): Bool
}

/** 内存撤销表（进程内、线程安全）；多节点部署时应换成共享存储实现 */
public class InMemoryTokenRevocation <: TokenRevocation {
    private let lock = Mutex()
    private let revoked = HashSet<String>()

    public init() {}

    public func revoke(tokenId: String): Unit {
        if (tokenId.isEmpty()) {
            return
        }
        synchronized(lock) {
            revoked.add(tokenId)
        }
    }

    public func isRevoked(tokenId: String): Bool {
        if (tokenId.isEmpty()) {
            return false
        }
        synchronized(lock) {
            revoked.contains(tokenId)
        }
    }

    /** 当前撤销的令牌数（诊断） */
    public func size(): Int64 {
        synchronized(lock) {
            Int64(revoked.size)
        }
    }
}

/** 校验结果：过期与非法要可区分（客户端对过期可以重新鉴权，篡改只能拒绝） */
public enum ScopedTokenResult {
    | Valid(ScopedToken)
    | Expired(ScopedToken)
    | Invalid(String)
}

/** 授权判定（可插拔）：默认实现 = 路径覆盖 + scope 匹配 */
public interface TokenAuthorizer {
    func authorize(token: ScopedToken, targetPath: String, op: AccessOp): Bool
}

public class ScopedTokenAuthorizer <: TokenAuthorizer {
    public init() {}

    public func authorize(token: ScopedToken, targetPath: String, op: AccessOp): Bool {
        token.covers(targetPath) && token.allows(op)
    }
}

/** 鉴权/授权结果：拒绝必须带状态码（401 身份问题、403 权限问题），不能是 500 */
public enum AuthDecision {
    | Allowed(ScopedToken)
    | Rejected(Int64, String)
}

const SCOPED_TOKEN_VERSION = "scim-v1"
// v2 在 v1 基础上多一个租户字段（P1-26）；verify 同时接受两种，旧令牌按无租户解析
const SCOPED_TOKEN_VERSION_V2 = "scim-v2"

func signScoped(secret: String, payload: String): String {
    toHex(hmacSha256(secret.toArray(), payload.toArray()))
}

func decodeHexText(text: String): Option<String> {
    match (fromHex(text)) {
        case Some(bytes) =>
            try {
                Some<String>(String.fromUtf8(bytes))
            } catch (e: Exception) {
                None<String>
            }
        case None => None<String>
    }
}

func joinScopes(scopes: Array<String>): String {
    let sb = StringBuilder()
    for (i in 0..scopes.size) {
        if (i > 0) {
            sb.append(",")
        }
        sb.append(scopes[i])
    }
    sb.toString()
}

/**
 * Scoped 令牌的签发与校验。
 *
 * 令牌自包含，服务端无需存储；`verify` 只做签名与过期，授权由 `TokenAuthorizer` 决定。
 */
public struct ScopedTokenCodec {
    /** 签发（无租户，v1 格式）；ttlMillis <= 0 表示立即过期（主动失效/测试） */
    public static func issue(secret: String, subject: String, actorPath: String, scopes: Array<String>,
        ttlMillis!: Int64, nowMillis!: Int64): String {
        validateScoped(secret, subject, actorPath, scopes)
        let payload = "${SCOPED_TOKEN_VERSION}|${toHex(subject.toArray())}|${toHex(actorPath.toArray())}|" +
            "${toHex(joinScopes(scopes).toArray())}|${nowMillis + ttlMillis}"
        "${payload}|${signScoped(secret, payload)}"
    }

    /**
     * 签发带租户的令牌（P1-26，v2 格式）。tenantId 为空时退回 v1（无租户），保持兼容。
     * 配了租户的 `AuthGate` 只接受同租户令牌，避免仅靠 actorPath 前缀做隔离。
     */
    public static func issueWithTenant(secret: String, tenantId: String, subject: String, actorPath: String,
        scopes: Array<String>, ttlMillis!: Int64, nowMillis!: Int64): String {
        if (tenantId.contains("|")) {
            throw IllegalArgumentException("租户 id 不能包含 '|': ${tenantId}")
        }
        if (tenantId.isEmpty()) {
            return issue(secret, subject, actorPath, scopes, ttlMillis: ttlMillis, nowMillis: nowMillis)
        }
        validateScoped(secret, subject, actorPath, scopes)
        let payload = "${SCOPED_TOKEN_VERSION_V2}|${toHex(subject.toArray())}|${toHex(actorPath.toArray())}|" +
            "${toHex(joinScopes(scopes).toArray())}|${toHex(tenantId.toArray())}|${nowMillis + ttlMillis}"
        "${payload}|${signScoped(secret, payload)}"
    }

    /**
     * 校验：先验签再判过期，篡改的令牌不会因为"恰好过期"被误判。
     * 同时接受 v1（无租户）与 v2（带租户）。
     * `clockSkewToleranceMillis` 是允许的时钟偏差（默认 0 保持现状）。
     */
    public static func verify(secret: String, token: String, nowMillis!: Int64,
        clockSkewToleranceMillis!: Int64 = 0): ScopedTokenResult {
        if (secret.isEmpty()) {
            return Invalid("Scoped 令牌密钥不能为空")
        }
        let parts = token.split("|")
        let isV2 = parts.size == 7 && parts[0] == SCOPED_TOKEN_VERSION_V2
        let isV1 = parts.size == 6 && parts[0] == SCOPED_TOKEN_VERSION
        if (!isV1 && !isV2) {
            return Invalid("令牌格式不正确")
        }
        // v1：exp 在 [4]、签名在 [5]；v2：tenant 在 [4]、exp 在 [5]、签名在 [6]
        let expiresIndex = if (isV2) { 5 } else { 4 }
        let sigIndex = if (isV2) { 6 } else { 5 }
        let subject = match (decodeHexText(parts[1])) {
            case Some(v) => v
            case None => return Invalid("令牌 subject 编码无效")
        }
        let actorPath = match (decodeHexText(parts[2])) {
            case Some(v) => v
            case None => return Invalid("令牌 actorPath 编码无效")
        }
        let scopesText = match (decodeHexText(parts[3])) {
            case Some(v) => v
            case None => return Invalid("令牌 scopes 编码无效")
        }
        var tenantId = ""
        if (isV2) {
            tenantId = match (decodeHexText(parts[4])) {
                case Some(v) => v
                case None => return Invalid("令牌租户编码无效")
            }
        }
        let expires = match (Int64.tryParse(parts[expiresIndex])) {
            case Some(v) => v
            case None => return Invalid("令牌过期时间无效")
        }
        // 签名覆盖签名位之前的全部字段
        let signedFields = ArrayList<String>()
        for (i in 0..sigIndex) {
            signedFields.add(parts[i])
        }
        let expected = signScoped(secret, String.join(signedFields.toArray(), delimiter: "|"))
        let expectedBytes = match (fromHex(expected)) {
            case Some(b) => b
            case None => return Invalid("令牌签名无效")
        }
        let actualBytes = match (fromHex(parts[sigIndex])) {
            case Some(b) => b
            case None => return Invalid("令牌签名无效")
        }
        if (!constantTimeEquals(expectedBytes, actualBytes)) {
            return Invalid("令牌签名不匹配")
        }
        let scopes = if (scopesText.isEmpty()) { Array<String>() } else { scopesText.split(",") }
        // tokenId 用签名本身：同一令牌内容确定性同 id，撤销只需记这个值，不必存全量令牌
        let tokenValue = ScopedToken(subject, actorPath, scopes, expires, tokenId: parts[sigIndex], tenantId: tenantId)
        if (tokenValue.expired(nowMillis, toleranceMillis: clockSkewToleranceMillis)) {
            return Expired(tokenValue)
        }
        Valid(tokenValue)
    }
}

/** 签发前的公共校验 */
func validateScoped(secret: String, subject: String, actorPath: String, scopes: Array<String>): Unit {
    if (secret.isEmpty()) {
        throw IllegalArgumentException("Scoped 令牌密钥不能为空")
    }
    if (subject.isEmpty()) {
        throw IllegalArgumentException("Scoped 令牌 subject 不能为空")
    }
    if (actorPath.isEmpty()) {
        throw IllegalArgumentException("Scoped 令牌 actorPath 不能为空")
    }
    for (s in scopes) {
        if (s.isEmpty() || s.contains(",") || s.contains("|")) {
            throw IllegalArgumentException("scope 不能为空，也不能包含 ',' 或 '|': ${s}")
        }
    }
}

/**
 * 鉴权与授权的组合门面：先校验令牌（401），再判断路径与 scopes（403）。
 *
 * 默认实现不开启时完全不参与任何路径；Edge 等入口按需持有 `AuthGate`。
 */
public class AuthGate {
    private let secret: String
    private let authorizer: TokenAuthorizer
    private let revocation: Option<TokenRevocation>
    private let clockSkewToleranceMillis: Int64
    // 本网关服务的租户（P1-26）：非空时只接受同一租户的令牌；空串表示不做租户约束
    private let tenantId: String

    /**
     * @param revocation 可选撤销检查；None（默认）不启用
     * @param clockSkewToleranceMillis 允许的时钟偏差（默认 0 保持现状）
     * @param tenantId 本网关服务的租户；非空时只接受同租户令牌（P1-26），空串（默认）不做约束
     */
    public init(secret: String, authorizer!: TokenAuthorizer = ScopedTokenAuthorizer(),
        revocation!: Option<TokenRevocation> = None, clockSkewToleranceMillis!: Int64 = 0,
        tenantId!: String = "") {
        if (secret.isEmpty()) {
            throw IllegalArgumentException("AuthGate 密钥不能为空")
        }
        this.secret = secret
        this.authorizer = authorizer
        this.revocation = revocation
        this.clockSkewToleranceMillis = clockSkewToleranceMillis
        this.tenantId = tenantId
    }

    /** 身份校验：缺失/非法/过期/已撤销 → 401 */
    public func authenticate(tokenText: Option<String>): AuthDecision {
        match (tokenText) {
            case None => Rejected(401, "缺少访问令牌")
            case Some(text) =>
                match (ScopedTokenCodec.verify(secret, text, nowMillis: authNowMillis(),
                    clockSkewToleranceMillis: clockSkewToleranceMillis)) {
                    case Valid(t) =>
                        // 租户隔离（P1-26）：网关绑定租户时，别的租户的令牌即使签名合法也拒绝（403，非 401）
                        if (!t.inTenant(tenantId)) {
                            return Rejected(403, "访问令牌不属于本服务租户 ${tenantId}")
                        }
                        // 启用了撤销表时，签名合法但已被主动撤销的令牌仍拒绝（401，客户端需重新鉴权）
                        match (revocation) {
                            case Some(r) => if (r.isRevoked(t.tokenId)) {
                                Rejected(401, "访问令牌已撤销")
                            } else {
                                Allowed(t)
                            }
                            case None => Allowed(t)
                        }
                    case Expired(_) => Rejected(401, "访问令牌已过期")
                    case Invalid(reason) => Rejected(401, "访问令牌无效: ${reason}")
                }
        }
    }

    /** 授权：路径前缀 + scope */
    public func authorizeToken(token: ScopedToken, targetPath: String, op: AccessOp): Bool {
        authorizer.authorize(token, targetPath, op)
    }

    /** 校验 + 授权一步完成 */
    public func check(tokenText: Option<String>, targetPath: String, op: AccessOp): AuthDecision {
        match (authenticate(tokenText)) {
            case Allowed(t) =>
                if (authorizer.authorize(t, targetPath, op)) {
                    Allowed(t)
                } else {
                    Rejected(403, "访问令牌无权访问 ${targetPath}")
                }
            case Rejected(status, reason) => Rejected(status, reason)
        }
    }
}
