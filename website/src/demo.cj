/*
 * CActor Website - 在线演示与 JSON API
 *
 * 演示刻意复刻 Actor 的「串行邮箱」语义：HTTP 处理是并发的，但所有请求
 * 都进入同一个 EchoActor，由一把锁保护单一状态，一次只处理一条消息。
 * 回复里的 seq 因此严格递增，用来直观说明「外部并发、内部串行」。
 *
 * 这不是 CActor 本身的调度器（本站不依赖 cactor 库），但语义与邮箱一致；
 * 真正的 Actor 见 /docs/typed-actors。
 */
package cactor_website

import std.sync.Mutex
import lou.LouHttpContext

/// 一次投递的结果
class EchoResult {
    let seq: Int64
    let processed: Int64
    let reply: String
    let lastReply: String

    init(seq: Int64, processed: Int64, reply: String, lastReply: String) {
        this.seq = seq
        this.processed = processed
        this.reply = reply
        this.lastReply = lastReply
    }
}

/// 串行 Actor：锁内改状态，形状等价于「一次消费一条邮箱消息」
class EchoActor {
    private let lock = Mutex()
    private var seq: Int64 = 0
    private var processed: Int64 = 0
    private var lastReply: String = ""

    func offer(text: String): EchoResult {
        synchronized(this.lock) {
            this.seq = this.seq + 1
            this.processed = this.processed + 1
            let reply = "Actor[#${this.seq}] 收到：${text}"
            this.lastReply = reply
            EchoResult(this.seq, this.processed, reply, this.lastReply)
        }
    }

    func stats(): EchoResult {
        synchronized(this.lock) {
            EchoResult(this.seq, this.processed, this.lastReply, this.lastReply)
        }
    }
}

let echoActor = EchoActor()

// ======================= 处理函数 =======================

/// POST /api/echo（表单字段 text）或 GET /api/echo?text=...
func handleEcho(ctx: LouHttpContext): Unit {
    var text = ""
    match (ctx.query("text")) {
        case Some(v) => text = v
        case None => ()
    }
    if (text.size == 0) {
        match (ctx.fromValue("text")) {
            case Some(v) => text = v
            case None => ()
        }
    }
    if (text.size == 0) {
        text = "(空消息)"
    }
    let r = echoActor.offer(text)
    let body = """
{"ok":true,"actor":"demo-echo-actor","seq":${r.seq},"processed":${r.processed},"reply":"${jsonEscape(r.reply)}"}
"""
    ctx.contentType("application/json; charset=utf-8").writeString(body)
}

/// GET /api/health
func handleHealth(ctx: LouHttpContext): Unit {
    let body = """
{"status":"ok","service":"cactor-website","version":"${SITE_VERSION}"}
"""
    ctx.contentType("application/json; charset=utf-8").writeString(body)
}

/// GET /api/stats
func handleStats(ctx: LouHttpContext): Unit {
    let s = echoActor.stats()
    let body = """
{"version":"${SITE_VERSION}","tagline":"${jsonEscape(SITE_TAGLINE)}","modules":12,"echo":{"seq":${s.seq},"processed":${s.processed},"lastReply":"${jsonEscape(s.lastReply)}"}}
"""
    ctx.contentType("application/json; charset=utf-8").writeString(body)
}

// ======================= JSON 转义 =======================

/// 把字符串转成纯 ASCII 的 JSON 字面量内容（非 ASCII 走 \\uXXXX）。
func jsonEscape(s: String): String {
    let sb = StringBuilder()
    for (r in s.runes()) {
        let cp = UInt32(r)
        if (cp == UInt32(r'"')) {
            sb.append("\\\"")
        } else if (cp == UInt32(r'\\')) {
            sb.append("\\\\")
        } else if (cp == 10u32) {
            sb.append("\\n")
        } else if (cp == 13u32) {
            sb.append("\\r")
        } else if (cp == 9u32) {
            sb.append("\\t")
        } else if (cp < 0x20u32) {
            sb.append("\\u${hex4(cp)}")
        } else if (cp <= 0x7Eu32) {
            sb.append(String([r]))
        } else if (cp <= 0xFFFFu32) {
            sb.append("\\u${hex4(cp)}")
        } else {
            let v = cp - 0x10000u32
            let hi = 0xD800u32 + (v >> 10)
            let lo = 0xDC00u32 + (v & 0x3FFu32)
            sb.append("\\u${hex4(hi)}\\u${hex4(lo)}")
        }
    }
    sb.toString()
}

func hex4(v: UInt32): String {
    let digits = "0123456789abcdef"
    let b = digits.toArray()
    let out = Array<UInt8>(4, repeat: UInt8(UInt32(r'0')))
    var n = v
    var i = 3
    while (i >= 0) {
        out[i] = b[Int64(n & 0xFu32)]
        n = n >> 4
        i--
    }
    String.fromUtf8(out)
}
