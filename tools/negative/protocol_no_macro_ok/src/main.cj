/*
 * 正例（W13）：无宏项目也能构建 —— 只依赖 core/foundation，手写 ProtocolManifest 与编解码器，
 * 不引入 cactor_macros。
 */
package neg_protocol_no_macro_ok

import cactor_core.protocol.*
import cactor_core.message.*
import cactor_foundation.hashing.{toHex}

main(): Int64 {
    let manifest = ProtocolManifest("manual.orders", 1, [
        ProtocolTypeSpec(1, "Submit", [
            ProtocolFieldSpec(1, "orderId", ProtocolFieldType.StringType),
            ProtocolFieldSpec(2, "amount", ProtocolFieldType.Int64Type)
        ])
    ])
    // 手写编解码：使用公开的 ProtocolFieldWriter / ProtocolDecoder
    let w = ProtocolFieldWriter(manifest, 1)
    w.writeString(1, "order-1")
    w.writeInt64(2, 42)
    let frame = w.finish()
    let d = ProtocolDecoder(frame, manifest)
    let f = d.fields()
    if (f.readString(1) == "order-1" && f.readInt64(2) == 42 && manifest.digest().size == 64) {
        0
    } else {
        1
    }
}
