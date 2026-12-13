/*
 * CActor Cluster.Ownership - 目录客户端（TCP）（计划 §13 W06：接入真实外部目录）
 *
 * TcpOwnershipDirectory 通过线协议与 DirectoryService（或任何兼容的外部目录）交互。
 * 每次请求一次连接、一次应答：连接短、状态在服务端，避免客户端持有陈旧视图。
 *
 * 多数派语义由 QuorumOwnershipDirectory 组合多个本类实例实现：
 *   - acquire：先问多数派是否可达，可达才向 primary 请求签发（计划 §5 managed：
 *     "目录失去多数时禁止新授权"）；
 *   - validate：只问 primary（已发出的有效授权不因证人断连被没收，等它过期后自然终止）；
 *   - release：只问 primary。
 *
 * 客户端自身不做 epoch 决策——epoch 由目录签发，这是单写协议里唯一权威的代数来源。
 */
package cactor_cluster.ownership

import std.net.{TcpSocket}
import std.convert.*
import std.time.*
import std.collection.*
import cactor_foundation.hashing.{toHex}
import cactor_persistence.{OwnershipGrant}

/** 目录客户端：一次请求一次应答 */
public class TcpOwnershipDirectory <: OwnershipDirectory {
    private let host: String
    private let port: Int32
    private let token: String
    private let timeout: Duration

    public init(host: String, port: Int32, token: String, timeout!: Duration = Duration.second * 5) {
        this.host = host
        this.port = port
        this.token = token
        this.timeout = timeout
    }

    /** 一次往返：连目录、发一行、读一行应答；不可达抛 DirectoryUnavailableException */
    private func request(line: String): String {
        let socket = TcpSocket(host, UInt16(port))
        try {
            socket.connect(timeout: timeout)
            socket.readTimeout = timeout
            socket.writeTimeout = timeout
            socket.write("${line}\n".toArray())
            match (readLine(socket)) {
                case Some(reply) => reply
                case None => throw DirectoryUnavailableException("目录 ${host}:${port} 未返回应答")
            }
        } catch (e: DirectoryUnavailableException) {
            throw e
        } catch (e: Exception) {
            throw DirectoryUnavailableException("目录 ${host}:${port} 不可达：${e.message}")
        } finally {
            try { socket.close() } catch (_: Exception) {}
        }
    }

    private func readLine(socket: TcpSocket): Option<String> {
        let buf = Array<UInt8>(1024, repeat: 0)
        let acc = ArrayList<UInt8>()
        var done = false
        var result: Option<String> = None<String>
        while (!done) {
            let n = socket.read(buf)
            if (n <= 0) {
                done = true
            } else {
                for (i in 0..n) {
                    let b = buf[i]
                    if (b == 10u8) {
                        result = Some(String.fromUtf8(acc.toArray()))
                        done = true
                    } else {
                        acc.add(b)
                    }
                }
                if (acc.size > 8192) {
                    done = true
                    result = None<String>
                }
            }
        }
        result
    }

    public func acquire(resource: String, holder: String, ttl: Duration): Option<OwnershipGrant> {
        let line = "ACQ ${toHex(resource.toArray())} ${toHex(holder.toArray())} ${ttl.toMilliseconds()} ${token}"
        let reply = request(line)
        let parts = reply.split(" ")
        if (parts.size < 2) {
            throw DirectoryUnavailableException("目录应答无法解析：${reply}")
        }
        match (parts[0]) {
            case "OK" =>
                let epoch = match (Int64.tryParse(parts[1])) {
                    case Some(e) => e
                    case None => throw DirectoryUnavailableException("目录应答的 epoch 非法：${reply}")
                }
                Some(OwnershipGrant(resource, epoch, holder, ttl.toMilliseconds()))
            case "HELD" => None<OwnershipGrant>
            case _ => throw DirectoryUnavailableException("目录拒绝签发授权：${reply}")
        }
    }

    public func validate(grant: OwnershipGrant): Bool {
        let line = "VAL ${toHex(grant.resource.toArray())} ${grant.epoch} ${toHex(grant.holder.toArray())} ${token}"
        let reply = request(line)
        let parts = reply.split(" ")
        match (parts[0]) {
            case "VALID" => true
            case "INVALID" => false
            case _ => throw DirectoryUnavailableException("目录校验失败：${reply}")
        }
    }

    public func release(grant: OwnershipGrant): Unit {
        let line = "REL ${toHex(grant.resource.toArray())} ${grant.epoch} ${toHex(grant.holder.toArray())} ${token}"
        let reply = request(line)
        let parts = reply.split(" ")
        match (parts[0]) {
            case "RELEASED" => ()
            case "INVALID" => ()
            case _ => throw DirectoryUnavailableException("目录释放失败：${reply}")
        }
    }

    /** 健康探测（PING）：副本是否可用 */
    public func ping(): DirectoryHealth {
        try {
            let reply = request("PING ${token}")
            if (reply.trimAscii() == "PONG") {
                return DirectoryHealth(true, "ok")
            }
            DirectoryHealth(false, reply)
        } catch (e: Exception) {
            DirectoryHealth(false, e.message)
        }
    }
}
