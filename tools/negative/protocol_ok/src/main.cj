/*
 * 正例对照：@Protocol 的显式编号、全字段类型与生成 codec 一致 —— 必须编译通过。
 */
package neg_protocol_ok

import std.collection.*
import cactor_core.protocol.*
import cactor_core.message.*
import cactor_macros.*

@Protocol[id = "orders", version = 1, typeIds = [SubmitA = 1, CancelA = 2]]
enum OrderCmdA {
    | SubmitA(String, Int64)
    | CancelA(String)
}

@Protocol[id = "orders.ping", version = 1, typeIds = [Ping = 1]]
enum PingCmd {
    | Ping(String)
}

main(): Int64 {
    let codec = OrderCmdAProtocolCodec()
    let bytes = codec.encode(SubmitA("id", 1))
    let decoded = codec.decode(bytes)
    match (decoded as OrderCmdA) {
        case Some(SubmitA(id, n)) => if (id == "id" && n == 1) { 0 } else { 1 }
        case _ => 2
    }
}
