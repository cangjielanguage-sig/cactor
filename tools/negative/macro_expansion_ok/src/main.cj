/*
 * 展开快照夹具（W13）：覆盖 @Protocol / @Message / @actor / @StateMachine 四种公开宏。
 * tools/check_macro_snapshots.py 用 cjc --debug-macro 重新展开并与快照比对。
 */
package neg_macro_expansion_ok

import cactor_core.actor.{Actor, ActorContext}
import cactor_core.message.*
import cactor_core.protocol.*
import cactor_macros.*

@Protocol[id = "snapshot.orders", version = 1, typeIds = [Submit = 1, Cancel = 2]]
public enum OrderCmd {
    | Submit(String, Int64)
    | Cancel(String)
}

@Message
public class Ping <: Message {
    var n: Int64 = 0

    init(n: Int64) {
        this.n = n
    }
}

@actor[cases = [Ping]]
public class PingActor <: Actor {
    func onPing(m: Ping, ctx: ActorContext): MessageResult {
        MessageResult.Handled
    }
}

public enum ToggleState {
    | Off
    | On
}

@StateMachine[
    stateType = ToggleState,
    states = [Off, On],
    initial = Off,
    transitions = [(Off, On), (On, Off)]
]
public class ToggleMachine {
    var toggles: Int64 = 0
}

main(): Int64 {
    let codec = OrderCmdProtocolCodec()
    let bytes = codec.encode(Submit("s", 1))
    let decoded = codec.decode(bytes)
    match (decoded as OrderCmd) {
        case Some(Submit(id, n)) => if (id == "s" && n == 1) { 0 } else { 1 }
        case _ => 2
    }
}
