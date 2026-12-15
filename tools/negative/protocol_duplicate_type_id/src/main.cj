/*
 * 负例：@Protocol 的两个构造器用了同一个类型编号 —— 必须在编译期报错。
 * 期望错误包含："重复使用"
 */
package neg_protocol_duplicate_type_id

import cactor_core.protocol.*
import cactor_core.message.*
import cactor_macros.*

@Protocol[id = "orders", version = 1, typeIds = [Submit = 1, Cancel = 1]]
enum OrderCmd {
    | Submit(String)
    | Cancel(String)
}

main(): Int64 {
    println("不应编译通过")
    return 0
}
