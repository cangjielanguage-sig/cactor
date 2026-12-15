/*
 * 负例：@Protocol 只能用于 enum（类型协议就是一个 enum）。
 * 期望错误包含："只能用于 enum"
 */
package neg_protocol_not_enum

import cactor_core.protocol.*
import cactor_core.message.*
import cactor_macros.*

@Protocol[id = "orders", version = 1, typeIds = [Submit = 1]]
class OrderCmd {
    var n: Int64 = 0
}

main(): Int64 {
    println("不应编译通过")
    return 0
}
