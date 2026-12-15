/*
 * 负例：@Protocol 的 typeIds 列出了不存在的构造器 —— 必须在编译期报错。
 * 期望错误包含："不存在的构造器"
 */
package neg_protocol_extra_ctor_id

import cactor_core.protocol.*
import cactor_core.message.*
import cactor_macros.*

@Protocol[id = "orders", version = 1, typeIds = [Submit = 1, Ghost = 2]]
enum OrderCmd {
    | Submit(String)
}

main(): Int64 {
    println("不应编译通过")
    return 0
}
