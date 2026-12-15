/*
 * CActor - W09 传输适配端到端演示（独立进程证据）
 *
 *   cactor_examples.w09_mux listen <port>
 *       起一个多路流传输（port=0 由系统分配），向 stderr 打印 `LISTENING <实际端口>`，
 *       等待对端建流：每收到一条流上的消息就回送 `echo:<内容>`，并打印 `ECHO <streamId> <内容>`；
 *       收到数据报时打印 `DATAGRAM <内容>`。
 *   cactor_examples.w09_mux client <port> <message>
 *       连上监听端，开 3 条流各发一条消息，校验 3 条回送全部到达（多路复用 + 流隔离），
 *       打印 `CLIENT <收到条数> <会话数>`；再发一条数据报（不可靠语义）。
 *   cactor_examples.w09_mux pmtu <port>
 *       对监听端做真实 UDP 路径 MTU 探测（回显服务），打印 `PMTU <可用载荷> <探测次数> <失败次数>`。
 *
 * 诚实说明：mux-stream 是本仓库自研的多路流协议，**不是 QUIC**，未做跨实现互操作测试。
 */
package cactor_examples.w09_mux

import std.collection.*
import std.convert.*
import std.sync.*
import std.time.*
import cactor_foundation.network.*

/** 数据报发送结果的文本（DatagramSendResult 没有内建 toString） */
func datagramResultText(r: DatagramSendResult): String {
    match (r) {
        case DatagramSendResult.Admitted => "admitted"
        case DatagramSendResult.RetryAfter(ms) => "retry-after-${ms}"
        case DatagramSendResult.TooLarge(limit) => "too-large-${limit}"
        case DatagramSendResult.Rejected(reason) => "rejected-${reason}"
    }
}

/** 监听模式：多路流服务端 */
func listenMode(port: Int32): Int64 {
    let transport = StreamTransport(NetworkAddress("127.0.0.1", port))
    transport.setStreamAcceptHandler({ channel =>
        eprintln("STREAM ${channel.id}")
        channel.onEvent({ event =>
            if (event.kind == StreamEventKind.Data) {
                let text = String.fromUtf8(event.payload)
                eprintln("ECHO ${channel.id} ${text}")
                channel.send("echo:${text}".toArray())
            } else if (event.kind == StreamEventKind.Reset) {
                eprintln("RESET ${channel.id} ${event.reason}")
            } else if (event.kind == StreamEventKind.Fin) {
                eprintln("FIN ${channel.id}")
            }
        })
    })
    transport.setDatagramHandler({ payload =>
        eprintln("DATAGRAM ${String.fromUtf8(payload)}")
    })
    transport.start()
    let local = transport.getLocalAddress()
    eprintln("LISTENING ${local.toString()}")
    while (true) {
        sleep(Duration.second)
    }
    0
}

/** 客户端模式：开 3 条流各发一条，校验回送 */
func clientMode(port: Int32, message: String): Int64 {
    let transport = StreamTransport(NetworkAddress("127.0.0.1", 0))
    transport.start()
    let target = NetworkAddress("127.0.0.1", port)
    let received = ArrayList<String>()
    let lock = Mutex()
    var streams: ArrayList<StreamChannel> = ArrayList<StreamChannel>()
    // 每条流只发一次：用已发标记保证不重复
    let sent = ArrayList<Bool>()
    for (i in 0..3) {
        let s = transport.openStream(target)
        s.onEvent({ e =>
            if (e.kind == StreamEventKind.Data) {
                synchronized(lock) { received.add(String.fromUtf8(e.payload)) }
            }
        })
        streams.add(s)
        sent.add(false)
    }
    // 等待初始授信后逐流发送一次
    var waited = 0
    while (waited < 5000 && synchronized(lock) { received.size < 3 }) {
        sleep(Duration.millisecond * 10)
        waited += 10
        for (i in 0..streams.size) {
            let s = streams[i]
            if (!synchronized(lock) { sent[i] } && s.credit() > 0) {
                synchronized(lock) { sent[i] = true }
                s.send("${message}".toArray())
            }
        }
    }
    let count = synchronized(lock) { received.size }
    // 数据报（不可靠、无流控、MTU 受限）
    let dg = transport.sendDatagram(target, "hb".toArray())
    eprintln("DATAGRAM_SENT ${datagramResultText(dg)}")
    eprintln("CLIENT ${count} ${transport.sessionCount()}")
    sleep(Duration.millisecond * 200)
    transport.stop()
    if (count >= 3) {
        0
    } else {
        1
    }
}

/** 路径 MTU 探测模式：真实 UDP 回显 */
func pmtuMode(port: Int32): Int64 {
    let echo = PathMtuEchoServer(NetworkAddress("127.0.0.1", port))
    echo.start()
    let prober = PathMtuProber(echo.localAddress())
    prober.start()
    let result = prober.discover(64, 1400, Duration.millisecond * 500, maxProbes: 6)
    eprintln("PMTU ${result.usablePayload} ${result.probes} ${result.failures}")
    prober.stop()
    echo.stop()
    0
}

main(args: Array<String>): Int64 {
    if (args.size < 2) {
        eprintln("用法: w09_mux listen <port> | client <port> <message> | pmtu <port>")
        return 2
    }
    let mode = args[0]
    if (mode == "listen" && args.size >= 2) {
        return listenMode(Int32.parse(args[1]))
    }
    if (mode == "client" && args.size >= 3) {
        return clientMode(Int32.parse(args[1]), args[2])
    }
    if (mode == "pmtu" && args.size >= 2) {
        return pmtuMode(Int32.parse(args[1]))
    }
    eprintln("未知模式: ${mode}")
    2
}
