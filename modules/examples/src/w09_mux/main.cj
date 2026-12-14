/*
 * W09 多路流调试示例
 */
package cactor_examples.w09_mux

import std.collection.*
import std.sync.*
import std.time.*
import cactor_foundation.network.*

main(args: Array<String>): Int64 {
    let server = StreamTransport(NetworkAddress("127.0.0.1", 0))
    server.setStreamAcceptHandler({ channel =>
        println("[server] accept stream ${channel.id}")
        channel.onEvent({ e =>
            println("[server] stream ${channel.id} event ${e.kind.toString()} len=${e.payload.size}")
            if (e.kind == StreamEventKind.Data) {
                let r = channel.send(e.payload)
                println("[server] echo send result=${r.toString()}")
            }
        })
    })
    server.start()
    let target = server.getLocalAddress()
    println("[server] listening ${target.toString()}")

    let client = StreamTransport(NetworkAddress("127.0.0.1", 0))
    client.start()
    let s1 = client.openStream(target)
    println("[client] opened stream ${s1.id} credit=${s1.credit()}")
    s1.onEvent({ e =>
        println("[client] stream ${e.streamId} event ${e.kind.toString()} len=${e.payload.size}")
    })
    sleep(Duration.millisecond * 200)
    println("[client] credit now=${s1.credit()}")
    let r = s1.send("hello".toArray())
    println("[client] send result=${r.toString()}")
    sleep(Duration.second * 2)
    client.stop()
    server.stop()
    return 0
}
