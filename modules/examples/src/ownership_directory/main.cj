/*
 * CActor - 独立进程所有权目录服务（W06 证据：真实外部目录）
 *
 *   cactor_examples.ownership_directory <host> <port> <stateDir> <token>
 *
 * 监听 TCP，按行协议签发 epoch（见 cactor_cluster.ownership.DirectoryService）。
 * 启动成功后向 stderr 打印 `LISTENING <实际端口>`（port=0 时是系统分配的端口；stdout 会被缓冲，
 * 脚本无法及时读到），然后睡眠循环直到被 kill。参数不足或端口非法退出码 2。
 * tools/w06_ownership_e2e.py 用它做跨进程证据。
 */
package cactor_examples.ownership_directory

import std.time.*
import std.convert.*
import cactor_cluster.ownership.*

main(args: Array<String>): Int64 {
    if (args.size < 4) {
        eprintln("用法: ownership_directory <host> <port> <stateDir> <token>")
        return 2
    }
    let host = args[0]
    let port = try {
        Int32.parse(args[1])
    } catch (_: Exception) {
        eprintln("端口非法: ${args[1]}")
        return 2
    }
    let stateDir = args[2]
    let token = args[3]
    let svc = DirectoryService(DirectoryServiceConfig(host, port, stateDir, token))
    try {
        svc.start()
    } catch (e: Exception) {
        eprintln("启动失败: ${e.message}")
        return 1
    }
    // 供父进程解析实际监听端口（port=0 时尤其需要）。
    // 用 stderr：仓颉 stdout 重定向到管道/文件时会缓冲到进程退出，父进程读不到启动行；
    // stderr 不缓冲（与 journal_crash / cluster_crash_node 的做法一致）。
    eprintln("LISTENING ${svc.port()}")
    while (svc.isRunning()) {
        sleep(Duration.second)
    }
    0
}
