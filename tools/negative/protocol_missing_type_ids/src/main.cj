/*
 * 负例：@Protocol 必须显式给每个构造器分配稳定类型编号。
 * 期望错误包含："没有显式类型编号"
 */
package neg_protocol_missing_type_ids

import cactor_core.protocol.*
import cactor_core.message.*
import cactor_macros.*

@Protocol[id = "orders", version = 1, typeIds = [Submit = 1]]
enum OrderCmd {
    | Submit(String)
    | Cancel(String)
}

main(): Int64 {
    println("不应编译通过")
    return 0
}
