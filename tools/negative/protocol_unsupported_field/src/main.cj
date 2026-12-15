/*
 * 负例：@Protocol 字段类型不受支持（Int32）—— 必须在编译期报错并定位到参数。
 * 期望错误包含："不支持"
 */
package neg_protocol_unsupported_field

import cactor_core.protocol.*
import cactor_core.message.*
import cactor_macros.*

@Protocol[id = "orders", version = 1, typeIds = [Submit = 1]]
enum OrderCmd {
    | Submit(Int32)
}

main(): Int64 {
    println("不应编译通过")
    return 0
}
