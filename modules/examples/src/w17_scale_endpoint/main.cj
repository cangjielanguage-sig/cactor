/*
 * CActor - W17 规模验收：在线端点（E）示例
 *
 *   cactor_examples.w17_scale_endpoint <端口> <目录主机> <目录端口> <共享密钥> <端点标识>
 *
 * 一个**独立进程**的在线端点，按 20261212 §1.1 的口径具备三件事：
 *   1. 持有有效租期：在注册目录（`DirectoryService`）上以自己的标识 acquire 一份带 TTL 的租约，
 *      期间持续续租；租约过期即不再算在线端点；
 *   2. 完成认证：目录的共享密钥校验通过（未通过会被 `ERR UNAUTHORIZED` 拒绝）；
 *   3. 能响应挑战：本端点起一个 TCP 端口，对 `CHALLENGE <nonce>` 回 `CHALLENGE-OK <hmac>`，
 *      HMAC 用共享密钥派生——只有持有密钥的端点才能正确应答。
 *
 * 打印到 stderr（stdout 重定向到管道时会缓冲；采集端逐行读）：
 *   ENDPOINT <peerId> <host:port> <leaseEpoch>
 *
 * 诚实说明：注册目录与端点进程都在本机；跨主机部署时目录须为共享服务，
 * 端点身份须为全局唯一的 PeerId（本机用端口+pid+启动时刻派生）。
 */
package cactor_examples.w17_scale_endpoint

import std.collection.*
import std.convert.*
import std.net.*
import std.sync.*
import std.time.*
import cactor_foundation.hashing.{hmacSha256, toHex}
import cactor_cluster.ownership.{DirectoryService, DirectoryServiceConfig, TcpOwnershipDirectory}

class ChallengeResponder {
    private let secret: Array<UInt8>
    private let server: TcpServerSocket
    private let running = AtomicBool(false)

    init(secret: Array<UInt8>, port: UInt16) {
        this.secret = secret
        this.server = TcpServerSocket(bindAt: IPSocketAddress("127.0.0.1", port))
    }

    func start(): UInt16 {
        server.reuseAddress = true
        server.bind()
        let bound = match (server.localAddress as IPSocketAddress) {
            case Some(a) => a
            case None => return 0u16
        }
        running.store(true)
        spawn {
            while (running.load()) {
                let client = try {
                    server.accept()
                } catch (_: Exception) {
                    break
                }
                spawn {
                    handle(client)
                }
            }
        }
        bound.port
    }

    private func handle(client: TcpSocket): Unit {
        try {
            client.readTimeout = Duration.second * 5
            client.writeTimeout = Duration.second * 5
            // 读满一整行：一次 read 可能只拿到半行（挑战行被拆包）
            let buf = Array<UInt8>(1024, repeat: 0u8)
            let acc = ArrayList<UInt8>()
            var done = false
            while (!done) {
                let n = client.read(buf)
                if (n <= 0) {
                    done = true
                } else {
                    for (i in 0..n) {
                        let b = buf[i]
                        if (b == 10u8) {
                            done = true
                        } else {
                            acc.add(b)
                        }
                    }
                    if (acc.size > 8192) {
                        done = true
                    }
                }
            }
            if (!acc.isEmpty()) {
                let line = String.fromUtf8(acc.toArray()).trimAscii()
                client.write("${answer(line)}\n".toArray())
            }
        } catch (_: Exception) {
            // 对端断开或超时
        } finally {
            try { client.close() } catch (_: Exception) {}
        }
    }

    /** 应答挑战：HMAC-SHA256(secret, nonce) 的十六进制前 16 位 */
    private func answer(line: String): String {
        let parts = line.split(" ")
        if (parts.size < 2 || parts[0] != "CHALLENGE") {
            return "ERR unknown-command"
        }
        let mac = hmacSha256(secret, parts[1].toArray())
        "CHALLENGE-OK ${toHex(mac)[0..16]}"
    }

    func stop(): Unit {
        running.store(false)
        try { server.close() } catch (_: Exception) {}
    }
}

main(args: Array<String>): Int64 {
    if (args.size < 5) {
        eprintln("用法: w17_scale_endpoint <端口> <目录主机> <目录端口> <共享密钥> <端点标识> " +
            "[租期毫秒=60000] [续租间隔毫秒=20000；<=0 表示不续租]")
        return 2
    }
    let port = UInt16.parse(args[0])
    let dirHost = args[1]
    let dirPort = Int32.parse(args[2])
    let token = args[3]
    let peerId = args[4]
    // 可选：租期与续租间隔。短租期 + 不续租用于验证"过期租期不计入在线端点"（真实到期剔除）。
    let ttlMs = if (args.size >= 6) { Int64.parse(args[5]) } else { 60000 }
    let renewMs = if (args.size >= 7) { Int64.parse(args[6]) } else { 20000 }
    if (ttlMs <= 0) {
        eprintln("ENDPOINT-ERROR 租期必须为正")
        return 2
    }

    // 端点自己的挑战应答端口（0 = 系统分配）
    let responder = ChallengeResponder(token.toArray(), port)
    let challengePort = responder.start()
    if (challengePort == 0u16) {
        eprintln("ENDPOINT-ERROR 挑战端口绑定失败")
        return 1
    }

    // 在注册目录上取得带 TTL 的租约（默认租期 60 秒，之后靠续租维持）
    let directory = TcpOwnershipDirectory(dirHost, dirPort, token)
    let resource = "endpoint/${peerId}"
    let grant = directory.acquire(resource, peerId, Duration.millisecond * ttlMs)
    match (grant) {
        case None =>
            eprintln("ENDPOINT-ERROR 租约获取失败（目录不可达或未授权）")
            responder.stop()
            return 1
        case Some(_) => ()
    }
    // stderr 不缓冲：stdout 被管道重定向时会缓冲到进程退出，采集端读不到就绪行
    eprintln("ENDPOINT ${peerId} 127.0.0.1:${challengePort} ${grant.getOrThrow().epoch}")

    // 持续续租：租约失效就退出（端点不再算在线）。
    // 目录不可达时 acquire 抛异常——那意味着租约可能已过期，端点不再算在线，直接退出。
    // 续租间隔 <= 0 表示不续租：用于验证租期到期后目录 VAL 判 INVALID，采集端据此剔除。
    while (true) {
        if (renewMs <= 0) {
            sleep(Duration.second)
            continue
        }
        sleep(Duration.millisecond * renewMs)
        try {
            let renewed = directory.acquire(resource, peerId, Duration.millisecond * ttlMs)
            match (renewed) {
                case Some(_) => ()
                case None =>
                    eprintln("ENDPOINT-ERROR 租约续期失败（被他人持有）")
                    return 1
            }
        } catch (e: Exception) {
            eprintln("ENDPOINT-ERROR 租约续期异常：${e.message}")
            return 1
        }
    }
    0
}
