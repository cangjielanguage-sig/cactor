/*
 * 负例：@Protocol 宏会生成 messageType，枚举不能手写。
 * 期望错误包含："不能手写 messageType"
 */
package neg_protocol_handwritten_message_type

import cactor_core.protocol.*
import cactor_core.message.*
import cactor_macros.*

@Protocol[id = "orders", version = 1, typeIds = [Submit = 1]]
enum OrderCmd {
    | Submit(String)

    public func messageType(): String {
        "custom"
    }
}

main(): Int64 {
    println("不应编译通过")
    return 0
}
