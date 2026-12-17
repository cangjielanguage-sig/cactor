/*
 * CActor - W17 规模验收：注册目录进程
 *
 *   cactor_examples.w17_scale_dir <端口> <状态目录> <共享密钥>
 *
 * 起一个**真实的** `cactor_cluster.ownership.DirectoryService`（TCP + 持久化租约），
 * 供在线端点在其上持有带 TTL 的租约。这是仓库自带的目录原语，不是为基准另写一份。
 *
 * 打印到 stderr（stdout 重定向到管道时会缓冲）：`DIRECTORY <mode> 127.0.0.1:<port>`
 */
package cactor_examples.w17_scale_dir

import std.convert.*
import std.fs.*
import std.time.*
import cactor_cluster.ownership.{DirectoryService, DirectoryServiceConfig}

main(args: Array<String>): Int64 {
    if (args.size < 3) {
        eprintln("用法: w17_scale_dir <端口> <状态目录> <共享密钥>")
        return 2
    }
    let port = Int32.parse(args[0])
    let stateDir = args[1]
    let token = args[2]
    // Directory.create 在目录已存在时会抛；采集端可能已建好状态目录
    if (!exists(stateDir)) {
        Directory.create(stateDir, recursive: true)
    }

    let config = DirectoryServiceConfig("127.0.0.1", port, stateDir, token,
        requestTimeout: Duration.second * 5)
    let service = DirectoryService(config)
    service.start()
    // stderr 不缓冲：stdout 被管道重定向时会缓冲到进程退出，采集端读不到就绪行
    eprintln("DIRECTORY managed 127.0.0.1:${service.port()}")
    // 定期把租约落盘（目录自身负责过期回收）
    while (true) {
        sleep(Duration.second)
    }
    0
}
